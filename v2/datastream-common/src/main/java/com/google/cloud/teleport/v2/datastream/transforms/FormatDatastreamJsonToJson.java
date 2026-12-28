/*
 * Copyright (C) 2018 Google LLC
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
package com.google.cloud.teleport.v2.datastream.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Formats a plain datastream-json record coming from Datastream into the full JSON record that we
 * will use downstream.
 */
public final class FormatDatastreamJsonToJson
    extends FormatDatastreamRecord<String, FailsafeElement<String, String>> {

  static final Logger LOG = LoggerFactory.getLogger(FormatDatastreamJsonToJson.class);
  static final DateTimeFormatter DEFAULT_TIMESTAMP_WITH_TZ_FORMATTER =
      DateTimeFormatter.ISO_OFFSET_DATE_TIME;

  private FormatDatastreamJsonToJson() {}

  public static FormatDatastreamJsonToJson create() {
    return new FormatDatastreamJsonToJson();
  }

  @ProcessElement
  public void processElement(ProcessContext c) {

    JsonNode record = null;

    try {
      record = new ObjectMapper().readTree(c.element());

      // check if payload is null/empty
      // re: b/183584054
      if (record.get("payload") == null) {
        String changeType = getSourceMetadata(record, "change_type");
        if (changeType == null || changeType.toLowerCase() != "delete") {
          LOG.warn("Empty payload in datastream record. and change type is not delete. ignoring.");
          return;
        }
      }
    } catch (IOException e) {
      LOG.error("Skipping Malformed JSON record: {} -> {}", c.element(), e.getMessage());
      return;
    }

    ObjectMapper mapper = new ObjectMapper();
    ObjectNode outputObject = mapper.createObjectNode();

    // General DataStream Metadata
    String sourceType = getSourceType(record);

    outputObject.put("_metadata_stream", getStreamName(record));
    outputObject.put("_metadata_timestamp", getSourceTimestamp(record));
    outputObject.put("_metadata_read_timestamp", getMetadataTimestamp(record));
    outputObject.put("_metadata_dataflow_timestamp", getCurrentTimestamp());
    outputObject.put("_metadata_read_method", record.get("read_method").textValue());
    outputObject.put("_metadata_source_type", sourceType);

    outputObject.put("_metadata_deleted", getMetadataIsDeleted(record));
    outputObject.put("_metadata_database", getSourceMetadata(record, "database"));
    outputObject.put("_metadata_schema", getSourceMetadata(record, "schema"));
    outputObject.put("_metadata_table", getSourceMetadata(record, "table"));

    outputObject.put("_metadata_change_type", getSourceMetadata(record, "change_type"));
    outputObject.put("_metadata_primary_keys", getPrimaryKeys(record));
    outputObject.put("_metadata_uuid", record.get("uuid").textValue());

    // Source Specific Metadata
    if (sourceType.equals("mysql")) {
      // MySQL Specific Metadata
      outputObject.put("_metadata_schema", getSourceMetadata(record, "database"));
      outputObject.put("_metadata_log_file", getSourceMetadata(record, "log_file"));
      outputObject.put("_metadata_log_position", getSourceMetadataAsLong(record, "log_position"));
    } else if (sourceType.equals("postgresql")) {
      // PostgreSQL Specific Metadata
      outputObject.put("_metadata_lsn", getSourceMetadata(record, "lsn"));
      outputObject.put("_metadata_tx_id", getSourceMetadata(record, "tx_id"));
    } else if (sourceType.equals("sqlserver")) {
      // SQL Server Specific Metadata
      outputObject.put("_metadata_lsn", getSourceMetadata(record, "lsn"));
      outputObject.put("_metadata_tx_id", getSourceMetadata(record, "tx_id"));
    } else if (sourceType.equals("backfill") || sourceType.equals("cdc")) {
      // MongoDB Specific Metadata, MongoDB has different structure for sourceType.
      outputObject.put("_metadata_timestamp_seconds", getSecondsFromMongoSortKeys(record));
      outputObject.put("_metadata_timestamp_nanos", getNanosFromMongoSortKeys(record));
    } else {
      // Oracle Specific Metadata
      setOracleRowIdValue(outputObject, getSourceMetadata(record, "row_id"));
      outputObject.put("_metadata_scn", getSourceMetadataAsLong(record, "scn"));
      outputObject.put("_metadata_ssn", getSourceMetadataAsLong(record, "ssn"));
      outputObject.put("_metadata_rs_id", getSourceMetadata(record, "rs_id"));
      outputObject.put("_metadata_tx_id", getSourceMetadata(record, "tx_id"));
    }

    JsonNode payload = record.get("payload");
    if (payload != null) {
      Iterator<String> dataKeys = payload.fieldNames();

      while (dataKeys.hasNext()) {
        String key = dataKeys.next();

        if (this.lowercaseSourceColumns) {
          outputObject.put(key.toLowerCase(), payload.get(key));
        } else {
          outputObject.put(key, payload.get(key));
        }
      }
    }

    // Set after the payload so a source column with the same name cannot overwrite it.
    if (includeSortKeys) {
      outputObject.set("_metadata_sort_keys", getSortKeys(record));
    }

    // Rename/Copy columns supplied (including _metadata_* columns)
    applyRenameColumns(outputObject);

    // All Raw Metadata
    outputObject.put("_metadata_source", getSourceMetadata(record));

    c.output(FailsafeElement.of(outputObject.toString(), outputObject.toString()));
  }

  private String getStreamName(JsonNode record) {
    if (this.streamName == null) {
      return record.get("stream_name").textValue();
    }
    return this.streamName;
  }

  private String getSourceType(JsonNode record) {
    // If datastreamSourceType is provided, use it as override
    if (this.datastreamSourceType != null && !this.datastreamSourceType.isEmpty()) {
      return this.datastreamSourceType;
    }

    String sourceType = record.get("read_method").textValue().split("-")[0];
    // TODO: consider validating the value is mysql or oracle
    if (sourceType == "postgres" || sourceType == "postgresql") {
      return "postgresql";
    }
    return sourceType;
  }

  private long convertTimestampStringToSeconds(String timestamp) {
    ZonedDateTime zonedDateTime;
    try {
      timestamp = timestamp.replace(" ", "T");
      if (!timestamp.endsWith("Z")) {
        timestamp = timestamp + "Z";
      }
      zonedDateTime =
          ZonedDateTime.parse(timestamp, DEFAULT_TIMESTAMP_WITH_TZ_FORMATTER)
              .withZoneSameInstant(ZoneId.of("UTC"));
    } catch (Exception e) {
      LOG.error("Issue parsing Timestamp " + timestamp + " to milliseconds. " + e);
      return 0;
    }
    Instant result = Instant.from(zonedDateTime);
    long unixTimestampMilli = java.util.Date.from(result).getTime();
    long unixTimestampSec = unixTimestampMilli / 1000;
    return unixTimestampSec;
  }

  private long getMetadataTimestamp(JsonNode record) {
    if (record.get("read_timestamp").isLong()) {
      long unixTimestampMilli = record.get("read_timestamp").longValue();
      long unixTimestampSec = unixTimestampMilli / 1000;

      return unixTimestampSec;
    }
    String timestamp = record.get("read_timestamp").textValue();
    return convertTimestampStringToSeconds(timestamp);
  }

  private long getSourceTimestamp(JsonNode record) {
    if (record.get("source_timestamp").isLong()) {
      long unixTimestampMilli = record.get("source_timestamp").longValue();
      long unixTimestampSec = unixTimestampMilli / 1000;

      return unixTimestampSec;
    }
    String timestamp = record.get("source_timestamp").textValue();
    return convertTimestampStringToSeconds(timestamp);
  }

  /**
   * Returns a copy of Datastream's sort_keys array, or a JSON null if it has none. A value that is
   * not an array is logged and also returned as a JSON null.
   */
  private JsonNode getSortKeys(JsonNode record) {
    JsonNode sortKeys = record.get("sort_keys");
    if (sortKeys == null || sortKeys.isNull()) {
      return NullNode.getInstance();
    }
    if (!sortKeys.isArray()) {
      LOG.warn(
          "Ignoring sort_keys that is not an array ({}) in Datastream record for object {}",
          sortKeys.getNodeType(),
          record.get("object"));
      return NullNode.getInstance();
    }
    return sortKeys.deepCopy();
  }

  private String getSecondsFromMongoSortKeys(JsonNode record) {
    if (record.get("sort_keys") != null) {
      return (record.get("sort_keys")).get(0).toString();
    }

    return null;
  }

  private String getNanosFromMongoSortKeys(JsonNode record) {
    if (record.get("sort_keys") != null) {
      return (record.get("sort_keys")).get(1).toString();
    }

    return null;
  }

  private JsonNode getSourceMetadata(JsonNode record) {
    return record.get("source_metadata");
  }

  private String getSourceMetadata(JsonNode record, String fieldName) {
    JsonNode md = getSourceMetadata(record);
    if (md == null || md.isNull()) {
      return null;
    }

    JsonNode value = md.get(fieldName);
    if (value == null || value.isNull()) {
      return null;
    }

    return value.textValue();
  }

  private JsonNode getPrimaryKeys(JsonNode record) {
    JsonNode md = getSourceMetadata(record);
    if (md == null || md.isNull()) {
      return null;
    }

    // Try primary_keys first (MySQL, Oracle, PostgreSQL)
    JsonNode primaryKeys = md.get("primary_keys");
    if (primaryKeys != null && !primaryKeys.isNull()) {
      return primaryKeys;
    }

    // Fallback to replication_index for SQL Server
    JsonNode replicationIndex = md.get("replication_index");
    if (replicationIndex != null && !replicationIndex.isNull()) {
      return replicationIndex;
    }

    return null;
  }

  private Long getSourceMetadataAsLong(JsonNode record, String fieldName) {
    JsonNode md = getSourceMetadata(record);
    if (md == null || md.isNull()) {
      return null;
    }

    JsonNode value = md.get(fieldName);
    if (value == null || value.isNull()) {
      return null;
    }

    return value.longValue();
  }

  private Boolean getMetadataIsDeleted(JsonNode record) {
    boolean isDeleted = false;
    JsonNode md = getSourceMetadata(record);
    if (md == null || md.isNull()) {
      return isDeleted;
    }

    JsonNode value = md.get("is_deleted");
    if (value == null || value.isNull()) {
      return isDeleted;
    }

    return value.booleanValue();
  }

  private long getCurrentTimestamp() {
    return System.currentTimeMillis() / 1000L;
  }
}
