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
package com.google.cloud.teleport.v2.source.oracle;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SchemaTestUtils;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimeStampTzNano;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Instant;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;

/** Unit tests for {@link OracleSrcToSpSourceConnector}. */
public class OracleSrcToSpSourceConnectorTest {

  @Test
  public void testGetTypeMapping() {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    assertThat(connector.getTypeMapping().get("TIMESTAMP"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH TIME ZONE"))
        .isEqualTo(
            UnifiedMappingProvider.getMapping(
                UnifiedMappingProvider.Type.TIMESTAMP_WITH_TIME_ZONE_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH LOCAL TIME ZONE"))
        .isEqualTo(
            UnifiedMappingProvider.getMapping(
                UnifiedMappingProvider.Type.TIMESTAMP_WITH_TIME_ZONE_NANO));
    assertThat(connector.getTypeMapping().get("DATE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP));
  }

  @Test
  public void testMultiColumnTimestampNanoAvroRoundTrip() throws Exception {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    SourceSchemaReference schemaRef = SchemaTestUtils.generateSchemaReference("HR", "orcl");
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("events")
            .addSourceColumnNameToSourceColumnType(
                "ts1", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "ts2", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tstz1", new SourceColumnType("TIMESTAMP WITH TIME ZONE", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tsltz1",
                new SourceColumnType("TIMESTAMP WITH LOCAL TIME ZONE", new Long[] {9L}, null))
            .setEstimatedRowSize(0L)
            .build();

    GenericRecord tsMin = new GenericData.Record(TimestampNano.SCHEMA);
    tsMin.put(
        TimestampNano.SECONDS_FIELD_NAME, Instant.parse("0001-01-01T00:00:00Z").getEpochSecond());
    tsMin.put(TimestampNano.NANOS_FIELD_NAME, 1);

    GenericRecord tstzNeg = new GenericData.Record(TimeStampTzNano.SCHEMA);
    tstzNeg.put(TimeStampTzNano.SECONDS_FIELD_NAME, -1L);
    tstzNeg.put(TimeStampTzNano.NANOS_FIELD_NAME, 123456789);
    tstzNeg.put(TimeStampTzNano.OFFSET_FIELD_NAME, -18000000);

    GenericRecord tsltzMax = new GenericData.Record(TimeStampTzNano.SCHEMA);
    tsltzMax.put(
        TimeStampTzNano.SECONDS_FIELD_NAME, Instant.parse("9999-12-31T23:59:59Z").getEpochSecond());
    tsltzMax.put(TimeStampTzNano.NANOS_FIELD_NAME, 999999999);
    tsltzMax.put(TimeStampTzNano.OFFSET_FIELD_NAME, 19800000);

    SourceRow row =
        SourceRow.builder(schemaRef, tableSchema, "shard1", 1000L)
            .setField("ts1", tsMin)
            .setField("ts2", null)
            .setField("tstz1", tstzNeg)
            .setField("tsltz1", tsltzMax)
            .build();

    // Java serialization round-trip (SerializableGenericRecord)
    ByteArrayOutputStream javaOut = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(javaOut)) {
      oos.writeObject(row);
    }
    SourceRow deserializedRow;
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(javaOut.toByteArray()))) {
      deserializedRow = (SourceRow) ois.readObject();
    }

    // Avro DataFile round-trip (toGcsRecord)
    GenericRecord gcsRecord = deserializedRow.toGcsRecord();
    ByteArrayOutputStream avroOut = new ByteArrayOutputStream();
    try (DataFileWriter<GenericRecord> writer =
        new DataFileWriter<>(new GenericDatumWriter<>(gcsRecord.getSchema()))) {
      writer.create(gcsRecord.getSchema(), avroOut);
      writer.append(gcsRecord);
    }
    GenericRecord roundTrippedGcsRecord;
    try (DataFileStream<GenericRecord> reader =
        new DataFileStream<>(
            new ByteArrayInputStream(avroOut.toByteArray()), new GenericDatumReader<>())) {
      roundTrippedGcsRecord = reader.next();
    }

    GenericRecord payload = (GenericRecord) roundTrippedGcsRecord.get("payload");
    GenericRecord outTs1 = (GenericRecord) payload.get("ts1");
    assertThat(outTs1.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(Instant.parse("0001-01-01T00:00:00Z").getEpochSecond());
    assertThat(outTs1.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(1);
    assertThat(payload.get("ts2")).isNull();

    GenericRecord outTstz1 = (GenericRecord) payload.get("tstz1");
    assertThat(outTstz1.get(TimeStampTzNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(outTstz1.get(TimeStampTzNano.NANOS_FIELD_NAME)).isEqualTo(123456789);
    assertThat(outTstz1.get(TimeStampTzNano.OFFSET_FIELD_NAME)).isEqualTo(-18000000);

    GenericRecord outTsltz1 = (GenericRecord) payload.get("tsltz1");
    assertThat(outTsltz1.get(TimeStampTzNano.SECONDS_FIELD_NAME))
        .isEqualTo(Instant.parse("9999-12-31T23:59:59Z").getEpochSecond());
    assertThat(outTsltz1.get(TimeStampTzNano.NANOS_FIELD_NAME)).isEqualTo(999999999);
    assertThat(outTsltz1.get(TimeStampTzNano.OFFSET_FIELD_NAME)).isEqualTo(19800000);
  }
}
