/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.writer;

import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.cdc.dlq.StringDeadLetterQueueSanitizer;
import com.google.cloud.teleport.v2.coders.FailsafeElementCoder;
import com.google.cloud.teleport.v2.constants.MetricCounters;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.source.SourceConnectorFactory;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.avro.GenericRecordTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.templates.RowContext;
import com.google.cloud.teleport.v2.transforms.DLQWriteTransform;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import com.google.common.annotations.VisibleForTesting;
import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.avro.Schema.Field;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;
import org.apache.commons.codec.binary.Hex;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Manages the dead letter queue in the pipeline. */
public class DeadLetterQueue implements Serializable {

  private static final Logger LOG = LoggerFactory.getLogger(DeadLetterQueue.class);

  private final String dlqDirectory;

  private final Ddl ddl;

  private final String sourceType;

  /** Source type to use in the dlq. Ideally fix the dlq to just use the regular source type. */
  private final String dlqSourceType;

  private final ISchemaMapper schemaMapper;

  /** Error message prefix of the DLQ records of rows that Spanner did not accept. */
  public static final String SPANNER_WRITE_FAILED = "SpannerWriteFailed";

  public static final Counter FAILED_MUTATION_COUNTER =
      Metrics.counter(SpannerWriter.class, MetricCounters.FAILED_MUTATION_ERRORS);

  /**
   * Creates a {@link DeadLetterQueue} instance.
   *
   * <p>Note: Explicit shard ID and table-to-shard-column mappings are no longer required here as
   * they are now encapsulated within the {@link SourceRow} and processed dynamically.
   */
  public static DeadLetterQueue create(
      String dlqDirectory, Ddl ddl, String sourceType, ISchemaMapper iSchemaMapper) {
    return new DeadLetterQueue(dlqDirectory, ddl, sourceType, iSchemaMapper);
  }

  public String getDlqDirectory() {
    return dlqDirectory;
  }

  private DeadLetterQueue(
      String dlqDirectory, Ddl ddl, String sourceType, ISchemaMapper iSchemaMapper) {
    this.dlqDirectory = dlqDirectory;
    this.ddl = ddl;
    this.sourceType = sourceType;
    this.dlqSourceType =
        SourceConnectorFactory.getSourceConnectorBySourceType(sourceType).getDlqSourceType();
    this.schemaMapper = iSchemaMapper;
  }

  @VisibleForTesting
  PTransform<PCollection<String>, PDone> createDLQTransform(String dlqDirectory) {
    if (dlqDirectory == null) {
      throw new RuntimeException("Unable to start pipeline as DLQ is not configured");
    }
    if (dlqDirectory == "LOG") {
      LOG.warn("writing errors to log as no DLQ directory configured");
      return new WriteToLog();
    } else if (dlqDirectory == "IGNORE") {
      LOG.warn("the pipeline will ignore all errors");
      return null;
    } else {
      String dlqUri = FileSystems.matchNewResource(dlqDirectory, true).toString();
      LOG.info("setting up dead letter queue directory: {}", dlqDirectory);
      return DLQWriteTransform.WriteDLQ.newBuilder()
          .withDlqDirectory(dlqUri)
          .withTmpDirectory(dlqUri + "/tmp")
          .setIncludePaneInfo(true)
          .setFileNamePrefix(UUID.randomUUID().toString())
          .build();
    }
  }

  public static class WriteToLog extends PTransform<PCollection<String>, PDone> {

    @Override
    public PDone expand(PCollection<String> input) {
      input.apply(
          ParDo.of(
              new DoFn<String, String>() {
                @ProcessElement
                public void process(@Element String s) {
                  LOG.info("logging failed row: {}", s);
                  FAILED_MUTATION_COUNTER.inc();
                }
              }));
      return PDone.in(input.getPipeline());
    }
  }

  public void filteredEventsToDLQ(
      PCollection<@UnknownKeyFor @NonNull @Initialized RowContext> filteredRows) {
    LOG.warn("added filtered transformation output to pipeline");
    DoFn<RowContext, FailsafeElement<String, String>> rowContextToString =
        new DoFn<RowContext, FailsafeElement<String, String>>() {
          @ProcessElement
          public void processElement(
              @Element RowContext rowContext,
              OutputReceiver<FailsafeElement<String, String>> out,
              ProcessContext c) {
            c.output(rowContextToDlqElement(rowContext));
          }
        };
    filteredRows
        .apply("filteredRowTransformString", ParDo.of(rowContextToString))
        .setCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply(
            "SanitizeFilteredRowTransformWriteDLQ",
            MapElements.via(new StringDeadLetterQueueSanitizer()))
        .setCoder(StringUtf8Coder.of())
        .apply("FilteredRowsDLQ", createDLQTransform(dlqDirectory));
    LOG.info("added filtering dlq stage after transformer");
  }

  public void failedTransformsToDLQ(
      PCollection<@UnknownKeyFor @NonNull @Initialized RowContext> failedRows) {
    // TODO - add the exception message
    LOG.warn("added failed transformation output to pipeline");
    DoFn<RowContext, FailsafeElement<String, String>> rowContextToString =
        new DoFn<RowContext, FailsafeElement<String, String>>() {
          @ProcessElement
          public void processElement(
              @Element RowContext rowContext,
              OutputReceiver<FailsafeElement<String, String>> out,
              ProcessContext c) {
            c.output(rowContextToDlqElement(rowContext));
          }
        };
    failedRows
        .apply("failedRowTransformString", ParDo.of(rowContextToString))
        .setCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply(
            "SanitizeFailedRowTransformWriteDLQ",
            MapElements.via(new StringDeadLetterQueueSanitizer()))
        .setCoder(StringUtf8Coder.of())
        .apply("TransformerDLQ", createDLQTransform(dlqDirectory));
    LOG.info("added dlq stage after transformer");
  }

  @VisibleForTesting
  protected FailsafeElement<String, String> rowContextToDlqElement(RowContext r) {
    GenericRecord record = r.row().getPayload();
    JSONObject json = new JSONObject();
    initializeJsonNode(json, r.row().tableName(), r.row().getReadTimeMicros());

    for (Field f : record.getSchema().getFields()) {
      Object value = record.get(f.name());
      /*
       * We take special care that if GenericRecordTypeConvertor throws an exception,
       * we would still preserve the original record in DLQ.
       * Also note that here we are calling a static utility from GenericRecordTypeConvertor
       * Which just marshals types like logical, record etc. It does not pass the data via custom transform.
       */
      try {
        value =
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                record, f, r.row().tableName(), schemaMapper);
      } catch (Exception e) {
        LOG.error(
            "Error in mapping DLQ record field to Json Node, record, record = {}, field = {}. Unmapped record would be emitted to DLQ.",
            record,
            f,
            e);
      }
      putValueToJson(json, f.name(), value);
    }

    String spannerTable = r.row().tableName();
    try {
      if (schemaMapper != null) {
        spannerTable = schemaMapper.getSpannerTableName("", r.row().tableName());
      }
    } catch (Exception e) {
      LOG.debug("Could not map source table {} to Spanner table", r.row().tableName(), e);
    }
    if (r.row().shardId() != null) {
      json.put(Constants.EVENT_SHARD_ID, r.row().shardId());
      populateShardIdColumnAndValue(json, spannerTable, r.row().shardId());
    }
    FailsafeElement<String, String> dlqElement =
        FailsafeElement.of(json.toString(), json.toString());
    if (r.err() != null) {
      dlqElement =
          dlqElement.setErrorMessage(
              "TransformationFailed: " + r.err() + "\n" + r.getStackTraceString());
    }
    return dlqElement;
  }

  public void failedMutationsToDLQ(
      PCollection<@UnknownKeyFor @NonNull @Initialized MutationGroup> failedMutations) {
    failedMutationsToDLQ(failedMutations, null);
  }

  /**
   * Writes the mutation groups that failed to be written to Spanner to the DLQ.
   *
   * @param errorReader finds the Spanner error of each failed group, so that the DLQ record carries
   *     it. A group that Spanner now accepts is written and not sent to the DLQ. If null, the
   *     record only says {@value #SPANNER_WRITE_FAILED}.
   */
  public void failedMutationsToDLQ(
      PCollection<@UnknownKeyFor @NonNull @Initialized MutationGroup> failedMutations,
      @Nullable SpannerWriteErrorReader errorReader) {
    // TODO - Explore windowing with CoGroupByKey to extract source row based on mutation
    LOG.warn("added mutation output to pipeline");
    failedMutationsToDlqElements(failedMutations, errorReader)
        .apply("SanitizeSpannerWriteDLQ", MapElements.via(new StringDeadLetterQueueSanitizer()))
        .setCoder(StringUtf8Coder.of())
        .apply("WriterDLQ", createDLQTransform(dlqDirectory));
    LOG.info("added dlq stage after writer");
  }

  @VisibleForTesting
  PCollection<FailsafeElement<String, String>> failedMutationsToDlqElements(
      PCollection<MutationGroup> failedMutations, @Nullable SpannerWriteErrorReader errorReader) {
    return failedMutations
        .apply("failedMutationToString", ParDo.of(new FailedMutationToDlqElementFn(errorReader)))
        .setCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
  }

  private class FailedMutationToDlqElementFn
      extends DoFn<MutationGroup, FailsafeElement<String, String>> {

    @Nullable private final SpannerWriteErrorReader errorReader;

    FailedMutationToDlqElementFn(@Nullable SpannerWriteErrorReader errorReader) {
      this.errorReader = errorReader;
    }

    @Teardown
    public void teardown() {
      if (errorReader != null) {
        errorReader.teardown();
      }
    }

    @ProcessElement
    public void processElement(
        @Element MutationGroup mg, OutputReceiver<FailsafeElement<String, String>> out) {
      String errorMessage = SPANNER_WRITE_FAILED;
      if (errorReader != null) {
        String spannerError = errorReader.writeAndGetError(mg);
        if (spannerError == null) {
          LOG.info("failed mutation group was written to Spanner on retry: {}", mg.size());
          return;
        }
        errorMessage = SPANNER_WRITE_FAILED + ": " + spannerError;
      }
      for (Mutation m : mg) {
        LOG.debug("saving failed mutation to DLQ Table: {}", m);
        out.output(mutationToDlqElement(m, errorMessage));
      }
      FAILED_MUTATION_COUNTER.inc(mg.size());
      LOG.info("completed stringifying of failed mutations: {}", mg.size());
    }
  }

  @VisibleForTesting
  protected FailsafeElement<String, String> mutationToDlqElement(Mutation m) {
    return mutationToDlqElement(m, SPANNER_WRITE_FAILED);
  }

  @VisibleForTesting
  protected FailsafeElement<String, String> mutationToDlqElement(Mutation m, String errorMessage) {
    JSONObject json = new JSONObject();
    json.put("_metadata_spanner_mutation", true);

    Instant instant = Instant.now();
    initializeJsonNode(
        json, m.getTable(), (instant.getEpochSecond() * 1000_000 + instant.getNano() / 1000));
    Map<String, Value> mutationMap = m.asMap();
    for (Map.Entry<String, Value> entry : mutationMap.entrySet()) {
      Value value = entry.getValue();
      Object val = null;
      if (value != null && !value.isNull()) {
        switch (value.getType().getCode()) {
          case BYTES:
            val = Hex.encodeHexString(value.getBytes().toByteArray());
            break;
          case INT64:
            val = value.getInt64();
            break;
          case FLOAT64:
            val = value.getFloat64();
            break;
          case FLOAT32:
            val = value.getFloat32();
            break;
          case NUMERIC:
            val = value.getNumeric();
            break;
          case BOOL:
            val = value.getBool();
            break;
          case ARRAY:
            if (value.getType().getArrayElementType().getCode() == Type.Code.BYTES) {
              val =
                  value.getBytesArray().stream()
                      .map(v -> v == null ? null : Hex.encodeHexString(v.toByteArray()))
                      .collect(Collectors.toList());
            } else {
              val = value.toString();
            }
            break;
          default:
            val = value.toString();
        }
      }
      putValueToJson(json, entry.getKey(), val);
    }

    populateShardIdMetadataForMutation(json, m, mutationMap);

    return FailsafeElement.of(json.toString(), json.toString()).setErrorMessage(errorMessage);
  }

  private void initializeJsonNode(JSONObject json, String tableName, long timeStamp) {
    json.put(Constants.EVENT_CHANGE_TYPE_KEY, Constants.UPDATE_INSERT_EVENT);
    json.put(Constants.EVENT_TABLE_NAME_KEY, tableName);
    json.put("_metadata_timestamp", timeStamp);
    json.put("_metadata_read_timestamp", timeStamp);
    json.put("_metadata_dataflow_timestamp", timeStamp);
    json.put(Constants.EVENT_SOURCE_TYPE_KEY, this.dlqSourceType);
  }

  /*
   * Puts the value into the JSON object.
   * If the value is an integral type (Long, Integer, Short, Byte, BigInteger), it is put as is.
   * Otherwise, it is converted to string.
   * This is to ensure that BIT datatypes (which are mapped to Long/BigInteger) are preserved as numbers in the JSON output.
   */
  private void putValueToJson(JSONObject json, String key, Object value) {
    if (value == null) {
      json.put(key, (Object) null);
    } else if (value instanceof Number || value instanceof java.util.Collection) {
      try {
        json.put(key, value);
      } catch (Exception e) {
        // Fallback to string if putting as-is fails.
        // json.put fails if NaN and Infinity are passed.
        // Postgres DB and Spanner contain NaN and Infinity values for Numbers.
        // When we get here, we don't have any other option than to encode the value as string and
        // write to json in DLQ file.
        LOG.warn(
            "Failure while creating DLQ event JSON. Failed to put a column value in original type, falling back to string",
            e);
        json.put(key, value.toString());
      }
    } else {
      json.put(key, value.toString());
    }
  }

  private void populateShardIdMetadataForMutation(
      JSONObject json, Mutation m, Map<String, Value> mutationMap) {
    // Attempt to extract and populate shard ID metadata
    try {
      // Just try to find if the mutation has the shard id column and populate it in metadata
      // We know that if the mutation has the shard id column, it must have the shard id value
      String shardIdColName = getShardIdColumnName(m.getTable());
      if (mutationMap.containsKey(shardIdColName)) {
        Value shardIdValue = mutationMap.get(shardIdColName);
        if (shardIdValue != null && !shardIdValue.isNull()) {
          String shardIdStr = shardIdValue.toString();
          json.put(Constants.EVENT_SHARD_ID, shardIdStr);
          json.put(Constants.SHARD_ID_COLUMN_NAME, shardIdColName);
        }
      }
    } catch (Exception e) {
      LOG.warn("Failed to populate shard ID metadata for DLQ mutation", e);
    }
  }

  private void populateShardIdColumnAndValue(
      JSONObject json, String spannerTableName, String shardIdValue) {
    String shardIdColName = getShardIdColumnName(spannerTableName);

    // We want to populate these in the change event only if Spanner has a dedicated shard id
    // column.
    if (spannerTableName != null
        && ddl.table(spannerTableName) != null
        && ddl.table(spannerTableName).column(shardIdColName) != null) {
      json.put(shardIdColName, shardIdValue);
      json.put(Constants.SHARD_ID_COLUMN_NAME, shardIdColName);
    }
  }

  private String getShardIdColumnName(String spannerTableName) {
    String shardIdColName = null;
    if (schemaMapper != null) {
      try {
        if (spannerTableName != null) {
          shardIdColName = schemaMapper.getShardIdColumnName("", spannerTableName);
          if (shardIdColName != null && !shardIdColName.isEmpty()) {
            return shardIdColName;
          }
        }
      } catch (Exception e) {
        LOG.debug("Could not get shard ID column for Spanner table {}", spannerTableName);
      }
    }
    shardIdColName =
        Constants
            .DEFAULT_SHARD_ID_COLUMN; // we can fallback to this as we explicitly check the Spanner
    // DDL
    return shardIdColName;
  }
}
