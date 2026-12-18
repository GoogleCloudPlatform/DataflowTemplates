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
import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Client interface for reading Amazon Neptune Property Graph Streams and element metadata. */
public interface NeptuneStreamsClient extends Serializable {

  /**
   * Fetches a batch of property graph records from {@code GET /propertygraph/stream}.
   *
   * @param iteratorType Neptune iterator type ({@code TRIM_HORIZON}, {@code LATEST}, {@code
   *     AT_SEQUENCE_NUMBER}, or {@code AFTER_SEQUENCE_NUMBER})
   * @param commitNum commit sequence number (required for sequence-based iterators)
   * @param opNum operation sequence number within commit (required for sequence-based iterators)
   * @param limit maximum number of stream records to return
   * @return batch of records (empty batch if end of stream is reached)
   */
  NeptuneStreamBatch getPropertyGraphStream(
      String iteratorType, Long commitNum, Long opNum, int limit) throws IOException;

  /**
   * Looks up the current labels, endpoints (for edges), and properties of an element in Neptune.
   * Used to resolve label/table name and full row state for partial property-only stream commits.
   *
   * @param elementId Neptune vertex or edge ID
   * @param isEdge true if looking up an edge, false for a vertex
   * @return current snapshot of the element, or empty if it no longer exists
   */
  Optional<ElementSnapshot> lookupElement(String elementId, boolean isEdge) throws IOException;

  /** A single raw {@code PG_JSON} record from Amazon Neptune Streams. */
  final class NeptuneStreamRecord {
    private final long commitNum;
    private final long opNum;
    private final long commitTimestamp;
    private final String op;
    private final String elementId;
    private final String type;
    private final String key;
    private final JsonNode value;
    private final String dataType;
    private final String fromId;
    private final String toId;
    private final boolean lastOp;

    public NeptuneStreamRecord(
        long commitNum,
        long opNum,
        long commitTimestamp,
        String op,
        String elementId,
        String type,
        String key,
        JsonNode value,
        String dataType,
        String fromId,
        String toId,
        boolean lastOp) {
      this.commitNum = commitNum;
      this.opNum = opNum;
      this.commitTimestamp = commitTimestamp;
      this.op = op;
      this.elementId = elementId;
      this.type = type;
      this.key = key;
      this.value = value;
      this.dataType = dataType;
      this.fromId = fromId;
      this.toId = toId;
      this.lastOp = lastOp;
    }

    public long getCommitNum() {
      return commitNum;
    }

    public long getOpNum() {
      return opNum;
    }

    public long getCommitTimestamp() {
      return commitTimestamp;
    }

    public String getOp() {
      return op;
    }

    public String getElementId() {
      return elementId;
    }

    public String getType() {
      return type;
    }

    public String getKey() {
      return key;
    }

    public JsonNode getValue() {
      return value;
    }

    public String getDataType() {
      return dataType;
    }

    public String getFromId() {
      return fromId;
    }

    public String getToId() {
      return toId;
    }

    public boolean isLastOp() {
      return lastOp;
    }
  }

  /** Response batch from {@code GET /propertygraph/stream}. */
  final class NeptuneStreamBatch {
    private final Long lastCommitNum;
    private final Long lastOpNum;
    private final long lastTrxTimestamp;
    private final List<NeptuneStreamRecord> records;

    public NeptuneStreamBatch(
        Long lastCommitNum,
        Long lastOpNum,
        long lastTrxTimestamp,
        List<NeptuneStreamRecord> records) {
      this.lastCommitNum = lastCommitNum;
      this.lastOpNum = lastOpNum;
      this.lastTrxTimestamp = lastTrxTimestamp;
      this.records = records == null ? Collections.emptyList() : records;
    }

    public static NeptuneStreamBatch empty() {
      return new NeptuneStreamBatch(null, null, 0L, Collections.emptyList());
    }

    public Long getLastCommitNum() {
      return lastCommitNum;
    }

    public Long getLastOpNum() {
      return lastOpNum;
    }

    public long getLastTrxTimestamp() {
      return lastTrxTimestamp;
    }

    public List<NeptuneStreamRecord> getRecords() {
      return records;
    }

    public boolean isEmpty() {
      return records.isEmpty();
    }
  }

  /** Current snapshot of a vertex or edge fetched from Neptune. */
  final class ElementSnapshot {
    private final List<String> labels;
    private final boolean edge;
    private final String fromId;
    private final String toId;
    private final Map<String, JsonNode> properties;

    public ElementSnapshot(
        List<String> labels,
        boolean edge,
        String fromId,
        String toId,
        Map<String, JsonNode> properties) {
      this.labels = labels == null ? Collections.emptyList() : labels;
      this.edge = edge;
      this.fromId = fromId;
      this.toId = toId;
      this.properties = properties == null ? Collections.emptyMap() : properties;
    }

    public List<String> getLabels() {
      return labels;
    }

    public boolean isEdge() {
      return edge;
    }

    public String getFromId() {
      return fromId;
    }

    public String getToId() {
      return toId;
    }

    public Map<String, JsonNode> getProperties() {
      return properties;
    }
  }
}
