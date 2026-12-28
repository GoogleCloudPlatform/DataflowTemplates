/*
 * Copyright (C) 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.google.cloud.teleport.v2.templates.source.neptune;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.spanner.source.SourceConstants;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.ElementSnapshot;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamRecord;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Buffers fine-grained Amazon Neptune Streams {@code PG_JSON} records ({@code vl}, {@code vp},
 * {@code e}, {@code ep}) by {@code commitNum} until {@code isLastOp=true} and aggregates them into
 * normalized Datastream-to-Spanner JSON change events.
 */
public class NeptuneStreamEventAggregator {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneStreamEventAggregator.class);

  public static final String NEPTUNE_ID_COLUMN = "neptune_id";
  public static final String FROM_ID_COLUMN = "from_id";
  public static final String TO_ID_COLUMN = "to_id";

  private static final String RECORD_TYPE_VERTEX_LABEL = "vl";
  private static final String RECORD_TYPE_VERTEX_PROP = "vp";
  private static final String RECORD_TYPE_EDGE = "e";
  private static final String RECORD_TYPE_EDGE_PROP = "ep";

  private static final String OP_ADD = "ADD";
  private static final String OP_REMOVE = "REMOVE";

  private static final String METADATA_READ_TIMESTAMP_KEY = "_metadata_read_timestamp";
  private static final String METADATA_DATAFLOW_TIMESTAMP_KEY = "_metadata_dataflow_timestamp";

  private final NeptuneStreamsClient client;
  private final String streamName;
  private final ObjectMapper mapper;
  private final Map<Long, List<NeptuneStreamRecord>> commitBuffer = new LinkedHashMap<>();
  private final Map<String, ElementMeta> elementMetaCache = new HashMap<>();

  public NeptuneStreamEventAggregator(NeptuneStreamsClient client, String streamName) {
    this.client = client;
    this.streamName = streamName == null ? "neptune" : streamName;
    this.mapper = new ObjectMapper();
  }

  /** Normalized event ready for emission into the Beam pipeline. */
  public static final class EmittedChangeEvent {
    private final String jsonPayload;
    private final long commitNum;
    private final long opNum;
    private final long commitTimestampMillis;

    public EmittedChangeEvent(
        String jsonPayload, long commitNum, long opNum, long commitTimestampMillis) {
      this.jsonPayload = jsonPayload;
      this.commitNum = commitNum;
      this.opNum = opNum;
      this.commitTimestampMillis = commitTimestampMillis;
    }

    public String getJsonPayload() {
      return jsonPayload;
    }

    public long getCommitNum() {
      return commitNum;
    }

    public long getOpNum() {
      return opNum;
    }

    public long getCommitTimestampMillis() {
      return commitTimestampMillis;
    }
  }

  /**
   * Adds a raw Neptune stream record and returns any fully assembled change events once a commit
   * completes ({@code isLastOp == true} or a newer {@code commitNum} starts).
   */
  public List<EmittedChangeEvent> addRecord(NeptuneStreamRecord record) throws IOException {
    List<EmittedChangeEvent> emitted = new ArrayList<>();
    long commitNum = record.getCommitNum();

    // Flush any older commits that did not explicitly carry isLastOp (defensive safeguard).
    if (!commitBuffer.isEmpty()) {
      List<Long> olderCommits = new ArrayList<>();
      for (Long bufferedCommit : commitBuffer.keySet()) {
        if (bufferedCommit < commitNum) {
          olderCommits.add(bufferedCommit);
        }
      }
      for (Long oldCommit : olderCommits) {
        emitted.addAll(flushCommit(oldCommit, commitBuffer.remove(oldCommit)));
      }
    }

    commitBuffer.computeIfAbsent(commitNum, k -> new ArrayList<>()).add(record);
    if (record.isLastOp()) {
      List<NeptuneStreamRecord> completed = commitBuffer.remove(commitNum);
      emitted.addAll(flushCommit(commitNum, completed));
    }
    return emitted;
  }

  /** Returns true if there are buffered records awaiting {@code isLastOp=true}. */
  public boolean hasBufferedRecords() {
    return !commitBuffer.isEmpty();
  }

  private List<EmittedChangeEvent> flushCommit(long commitNum, List<NeptuneStreamRecord> records)
      throws IOException {
    if (records == null || records.isEmpty()) {
      return Collections.emptyList();
    }

    Map<String, EntityAccumulator> entities = new LinkedHashMap<>();
    for (NeptuneStreamRecord rec : records) {
      EntityAccumulator acc =
          entities.computeIfAbsent(
              rec.getElementId(),
              id -> new EntityAccumulator(id, commitNum, rec.getCommitTimestamp()));
      acc.add(rec);
    }

    long nowSec = Instant.now().getEpochSecond();
    List<EmittedChangeEvent> edgeDeletes = new ArrayList<>();
    List<EmittedChangeEvent> vertexDeletes = new ArrayList<>();
    List<EmittedChangeEvent> vertexUpserts = new ArrayList<>();
    List<EmittedChangeEvent> edgeUpserts = new ArrayList<>();

    for (EntityAccumulator acc : entities.values()) {
      if (acc.removedEdgeLabel != null && acc.addedEdgeLabel == null) {
        elementMetaCache.remove(acc.elementId);
        edgeDeletes.add(buildDeleteEvent(acc, acc.removedEdgeLabel, nowSec));
      } else if (!acc.removedVertexLabels.isEmpty() && acc.addedVertexLabels.isEmpty()) {
        elementMetaCache.remove(acc.elementId);
        for (String label : acc.removedVertexLabels) {
          vertexDeletes.add(buildDeleteEvent(acc, label, nowSec));
        }
      } else if (acc.addedEdgeLabel != null) {
        elementMetaCache.put(
            acc.elementId,
            new ElementMeta(
                Collections.singletonList(acc.addedEdgeLabel), true, acc.fromId, acc.toId));
        edgeUpserts.add(
            buildEdgeUpsertEvent(
                acc,
                acc.addedEdgeLabel,
                acc.fromId,
                acc.toId,
                null,
                Constants.INSERT_EVENT,
                nowSec));
      } else if (!acc.addedVertexLabels.isEmpty()) {
        List<String> labels = new ArrayList<>(acc.addedVertexLabels);
        elementMetaCache.put(acc.elementId, new ElementMeta(labels, false, null, null));
        for (String label : labels) {
          vertexUpserts.add(
              buildVertexUpsertEvent(acc, label, null, Constants.INSERT_EVENT, nowSec));
        }
      } else if (!acc.addedProps.isEmpty() || !acc.removedPropKeys.isEmpty()) {
        // Property-only UPDATE commit (no vl / e record in stream). Resolve label & current state.
        Optional<ElementSnapshot> snapshot = Optional.empty();
        if (client != null) {
          try {
            snapshot = client.lookupElement(acc.elementId, acc.isEdge);
          } catch (IOException e) {
            LOG.warn(
                "Failed to lookup Neptune element {} (isEdge={}) for partial update: {}",
                acc.elementId,
                acc.isEdge,
                e.getMessage());
          }
        }

        ElementMeta meta = null;
        Map<String, JsonNode> hydratedProps = null;
        if (snapshot.isPresent() && !snapshot.get().getLabels().isEmpty()) {
          ElementSnapshot snap = snapshot.get();
          meta = new ElementMeta(snap.getLabels(), snap.isEdge(), snap.getFromId(), snap.getToId());
          elementMetaCache.put(acc.elementId, meta);
          hydratedProps = snap.getProperties();
        } else {
          meta = elementMetaCache.get(acc.elementId);
        }

        if (meta == null || meta.labels.isEmpty()) {
          LOG.warn(
              "Skipping property-only update for elementId={} in commitNum={}: unable to resolve"
                  + " element label (element may have been deleted).",
              acc.elementId,
              commitNum);
          continue;
        }

        if (meta.isEdge) {
          String edgeLabel = meta.labels.get(0);
          edgeUpserts.add(
              buildEdgeUpsertEvent(
                  acc,
                  edgeLabel,
                  meta.fromId,
                  meta.toId,
                  hydratedProps,
                  Constants.UPDATE_EVENT,
                  nowSec));
        } else {
          for (String label : meta.labels) {
            vertexUpserts.add(
                buildVertexUpsertEvent(acc, label, hydratedProps, Constants.UPDATE_EVENT, nowSec));
          }
        }
      }
    }

    // Emit deletes (edges before vertices) and upserts (vertices before edges) for FK friendliness.
    List<EmittedChangeEvent> ordered = new ArrayList<>();
    ordered.addAll(edgeDeletes);
    ordered.addAll(vertexDeletes);
    ordered.addAll(vertexUpserts);
    ordered.addAll(edgeUpserts);
    return ordered;
  }

  private EmittedChangeEvent buildDeleteEvent(
      EntityAccumulator acc, String tableName, long nowSec) {
    ObjectNode event = createBaseEvent(acc, tableName, Constants.DELETE_EVENT, nowSec);
    event.put(NEPTUNE_ID_COLUMN, acc.elementId);
    return new EmittedChangeEvent(
        event.toString(), acc.commitNum, acc.maxOpNum, acc.commitTimestamp);
  }

  private EmittedChangeEvent buildVertexUpsertEvent(
      EntityAccumulator acc,
      String tableName,
      Map<String, JsonNode> hydratedProps,
      String changeType,
      long nowSec)
      throws IOException {
    ObjectNode event = createBaseEvent(acc, tableName, changeType, nowSec);
    event.put(NEPTUNE_ID_COLUMN, acc.elementId);
    applyProperties(event, acc, hydratedProps);
    return new EmittedChangeEvent(
        event.toString(), acc.commitNum, acc.maxOpNum, acc.commitTimestamp);
  }

  private EmittedChangeEvent buildEdgeUpsertEvent(
      EntityAccumulator acc,
      String tableName,
      String fromId,
      String toId,
      Map<String, JsonNode> hydratedProps,
      String changeType,
      long nowSec)
      throws IOException {
    ObjectNode event = createBaseEvent(acc, tableName, changeType, nowSec);
    event.put(NEPTUNE_ID_COLUMN, acc.elementId);
    if (fromId != null) {
      event.put(FROM_ID_COLUMN, fromId);
    }
    if (toId != null) {
      event.put(TO_ID_COLUMN, toId);
    }
    applyProperties(event, acc, hydratedProps);
    return new EmittedChangeEvent(
        event.toString(), acc.commitNum, acc.maxOpNum, acc.commitTimestamp);
  }

  private void applyProperties(
      ObjectNode event, EntityAccumulator acc, Map<String, JsonNode> hydratedProps)
      throws IOException {
    if (hydratedProps != null) {
      for (Map.Entry<String, JsonNode> entry : hydratedProps.entrySet()) {
        JsonNode val = entry.getValue();
        if (val != null && val.isArray()) {
          event.put(entry.getKey(), mapper.writeValueAsString(val));
        } else {
          event.set(entry.getKey(), val);
        }
      }
    }

    for (Map.Entry<String, List<TypedValue>> entry : acc.addedProps.entrySet()) {
      String propName = entry.getKey();
      List<TypedValue> values = entry.getValue();
      if (values.size() == 1) {
        event.set(propName, normalizeValue(values.get(0)));
      } else {
        ArrayNode arr = mapper.createArrayNode();
        for (TypedValue tv : values) {
          arr.add(normalizeValue(tv));
        }
        event.put(propName, mapper.writeValueAsString(arr));
      }
    }

    for (String removedKey : acc.removedPropKeys) {
      if (!acc.addedProps.containsKey(removedKey)
          && (hydratedProps == null || !hydratedProps.containsKey(removedKey))) {
        event.putNull(removedKey);
      }
    }
  }

  JsonNode normalizeValue(TypedValue tv) {
    if (tv == null || tv.value == null || tv.value.isNull()) {
      return mapper.nullNode();
    }
    String dt = tv.dataType == null ? "" : tv.dataType.trim().toLowerCase(Locale.ROOT);
    switch (dt) {
      case "boolean":
      case "bool":
        if (tv.value.isBoolean()) {
          return tv.value;
        }
        return BooleanNode.valueOf(Boolean.parseBoolean(tv.value.asText()));
      case "byte":
      case "short":
      case "int":
      case "integer":
      case "long":
        if (tv.value.isIntegralNumber()) {
          return LongNode.valueOf(tv.value.asLong());
        }
        return LongNode.valueOf(Long.parseLong(tv.value.asText()));
      case "float":
      case "double":
        return tv.value;
      case "date":
      case "datetime":
        if (tv.value.isIntegralNumber()) {
          return TextNode.valueOf(Instant.ofEpochMilli(tv.value.asLong()).toString());
        }
        return TextNode.valueOf(tv.value.asText());
      case "string":
      default:
        return tv.value.isTextual() ? tv.value : TextNode.valueOf(tv.value.asText());
    }
  }

  private ObjectNode createBaseEvent(
      EntityAccumulator acc, String tableName, String changeType, long nowSec) {
    ObjectNode event = mapper.createObjectNode();
    long commitTimestampSec = acc.commitTimestamp / 1000L;
    event.put(Constants.EVENT_SOURCE_TYPE_KEY, SourceConstants.NEPTUNE_SOURCE_TYPE);
    event.put(Constants.EVENT_TABLE_NAME_KEY, tableName);
    event.put(Constants.EVENT_CHANGE_TYPE_KEY, changeType);
    event.put(Constants.EVENT_SCHEMA_KEY, SourceConstants.NEPTUNE_SOURCE_TYPE);
    event.put(Constants.EVENT_STREAM_NAME, streamName);
    event.put(
        Constants.EVENT_UUID_KEY,
        "neptune-" + acc.commitNum + "-" + acc.maxOpNum + "-" + acc.elementId + "-" + tableName);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY, commitTimestampSec);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY, acc.commitNum);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY, acc.maxOpNum);
    event.put(METADATA_READ_TIMESTAMP_KEY, nowSec);
    event.put(METADATA_DATAFLOW_TIMESTAMP_KEY, nowSec);
    return event;
  }

  private static final class TypedValue {
    final JsonNode value;
    final String dataType;

    TypedValue(JsonNode value, String dataType) {
      this.value = value;
      this.dataType = dataType;
    }
  }

  private static final class ElementMeta {
    final List<String> labels;
    final boolean isEdge;
    final String fromId;
    final String toId;

    ElementMeta(List<String> labels, boolean isEdge, String fromId, String toId) {
      this.labels = labels;
      this.isEdge = isEdge;
      this.fromId = fromId;
      this.toId = toId;
    }
  }

  private static final class EntityAccumulator {
    final String elementId;
    final long commitNum;
    long commitTimestamp;
    long maxOpNum;
    boolean isEdge;
    final Set<String> addedVertexLabels = new LinkedHashSet<>();
    final Set<String> removedVertexLabels = new LinkedHashSet<>();
    String addedEdgeLabel;
    String removedEdgeLabel;
    String fromId;
    String toId;
    final Map<String, List<TypedValue>> addedProps = new LinkedHashMap<>();
    final Set<String> removedPropKeys = new LinkedHashSet<>();

    EntityAccumulator(String elementId, long commitNum, long commitTimestamp) {
      this.elementId = elementId;
      this.commitNum = commitNum;
      this.commitTimestamp = commitTimestamp;
      this.maxOpNum = 0L;
    }

    void add(NeptuneStreamRecord rec) {
      if (rec.getOpNum() > this.maxOpNum) {
        this.maxOpNum = rec.getOpNum();
      }
      if (rec.getCommitTimestamp() > this.commitTimestamp) {
        this.commitTimestamp = rec.getCommitTimestamp();
      }
      String recType = rec.getType();
      String op = rec.getOp();
      if (RECORD_TYPE_VERTEX_LABEL.equals(recType)) {
        String label = rec.getValue() != null ? rec.getValue().asText() : "";
        if (!label.isEmpty()) {
          if (OP_ADD.equalsIgnoreCase(op)) {
            addedVertexLabels.add(label);
          } else if (OP_REMOVE.equalsIgnoreCase(op)) {
            removedVertexLabels.add(label);
          }
        }
      } else if (RECORD_TYPE_EDGE.equals(recType)) {
        isEdge = true;
        String label = rec.getValue() != null ? rec.getValue().asText() : "";
        if (rec.getFromId() != null) {
          this.fromId = rec.getFromId();
        }
        if (rec.getToId() != null) {
          this.toId = rec.getToId();
        }
        if (!label.isEmpty()) {
          if (OP_ADD.equalsIgnoreCase(op)) {
            addedEdgeLabel = label;
          } else if (OP_REMOVE.equalsIgnoreCase(op)) {
            removedEdgeLabel = label;
          }
        }
      } else if (RECORD_TYPE_VERTEX_PROP.equals(recType) || RECORD_TYPE_EDGE_PROP.equals(recType)) {
        if (RECORD_TYPE_EDGE_PROP.equals(recType)) {
          isEdge = true;
        }
        String propKey = rec.getKey();
        if (propKey != null && !propKey.isEmpty()) {
          if (OP_ADD.equalsIgnoreCase(op)) {
            addedProps
                .computeIfAbsent(propKey, k -> new ArrayList<>())
                .add(new TypedValue(rec.getValue(), rec.getDataType()));
          } else if (OP_REMOVE.equalsIgnoreCase(op)) {
            removedPropKeys.add(propKey);
          }
        }
      }
    }
  }
}
