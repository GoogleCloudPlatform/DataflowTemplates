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
package com.google.cloud.teleport.v2.source.postgres.reader.io.jdbc.rowmapper.provider;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcSourceRowMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimeStampTz;
import com.google.cloud.teleport.v2.source.postgres.PostgresSrcToSpSourceConnector;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.avro.GenericRecordTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.cloud.teleport.v2.spanner.type.Type;
import java.io.ByteArrayOutputStream;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PostgreSQLJdbcValueMappingsTest {

  @Test
  public void testAllMappedTypesHaveRowSizeEstimate() {
    PostgreSQLJdbcValueMappings mappings = new PostgreSQLJdbcValueMappings();
    for (String typeName : mappings.getMappings().keySet()) {
      SourceColumnType sourceColumnType = new SourceColumnType(typeName, new Long[] {10L}, null);
      int size = mappings.estimateColumnSize(sourceColumnType);
      assertTrue("Row size estimate for type " + typeName + " should be > 0", size > 0);
    }
  }

  @Test
  public void testAllMappedTypesHaveRowSizeEstimateWithoutMods() {
    PostgreSQLJdbcValueMappings mappings = new PostgreSQLJdbcValueMappings();
    for (String typeName : mappings.getMappings().keySet()) {
      SourceColumnType sourceColumnType = new SourceColumnType(typeName, null, null);
      int size = mappings.estimateColumnSize(sourceColumnType);
      assertTrue(
          "Row size estimate for type " + typeName + " without mods should be > 0", size > 0);
    }
  }

  @Test
  public void testUnknownTypeReturnsDefaultSize() {
    PostgreSQLJdbcValueMappings mappings = new PostgreSQLJdbcValueMappings();
    SourceColumnType sourceColumnType =
        new SourceColumnType("UNKNOWN_TYPE", new Long[] {10L}, null);
    int size = mappings.estimateColumnSize(sourceColumnType);
    assertTrue("Row size estimate for unknown type should be 65,535", size == 65_535);
  }

  @Test
  public void testDateAndTimestampPre1582AndBoundaries() throws Exception {
    PostgreSQLJdbcValueMappings mappings = new PostgreSQLJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);
    JdbcValueMapper<?> dateMapper = mappings.getMappings().get("DATE");
    JdbcValueMapper<?> tsMapper = mappings.getMappings().get("TIMESTAMP");

    for (LocalDate d :
        new LocalDate[] {
          LocalDate.of(1, 1, 1),
          LocalDate.of(1000, 6, 15),
          LocalDate.of(1582, 10, 4),
          LocalDate.of(1582, 10, 14),
          LocalDate.of(1582, 10, 15),
          LocalDate.of(9999, 12, 31)
        }) {
      when(rs.getObject("d_col", LocalDate.class)).thenReturn(d);
      assertEquals(Integer.valueOf((int) d.toEpochDay()), dateMapper.mapValue(rs, "d_col", null));
    }

    for (LocalDateTime dt :
        new LocalDateTime[] {
          LocalDateTime.of(1, 1, 1, 0, 0, 0),
          LocalDateTime.of(1000, 6, 15, 12, 0, 0),
          LocalDateTime.of(1582, 10, 4, 0, 0, 0),
          LocalDateTime.of(1582, 10, 14, 0, 0, 0),
          LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123_456_000),
          LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000)
        }) {
      when(rs.getObject("ts_col", LocalDateTime.class)).thenReturn(dt);
      long expectedMicros =
          dt.toInstant(ZoneOffset.UTC).getEpochSecond() * 1_000_000L + dt.getNano() / 1_000L;
      assertEquals(Long.valueOf(expectedMicros), tsMapper.mapValue(rs, "ts_col", null));
    }

    when(rs.getObject("null_col", LocalDate.class)).thenReturn(null);
    assertNull(dateMapper.mapValue(rs, "null_col", null));
    when(rs.getObject("null_ts", LocalDateTime.class)).thenReturn(null);
    assertNull(tsMapper.mapValue(rs, "null_ts", null));
  }

  @Test
  public void testTimestampTzEncodingAndEndToEndConversion() throws Exception {
    PostgresSrcToSpSourceConnector connector = new PostgresSrcToSpSourceConnector();
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("tz_events")
            .addSourceColumnNameToSourceColumnType(
                "ts_pos", new SourceColumnType("TIMESTAMPTZ", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_neg", new SourceColumnType("TIMESTAMPTZ", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_utc", new SourceColumnType("TIMESTAMP WITH TIME ZONE", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_pre_epoch", new SourceColumnType("TIMESTAMPTZ", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_min", new SourceColumnType("TIMESTAMPTZ", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_max", new SourceColumnType("TIMESTAMPTZ", null, null))
            .addSourceColumnNameToSourceColumnType(
                "ts_null", new SourceColumnType("TIMESTAMPTZ", null, null))
            .build();

    ResultSet rs = mock(ResultSet.class);
    when(rs.getString("ts_pos")).thenReturn("2024-01-15 10:30:45.123456+05:30");
    when(rs.getString("ts_neg")).thenReturn("2024-02-29 23:00:00-05");
    when(rs.getString("ts_utc")).thenReturn("1970-02-02 18:05:06.123456+00");
    when(rs.getString("ts_pre_epoch")).thenReturn("1969-12-31 23:59:59.123456+05:30");
    when(rs.getString("ts_min")).thenReturn("0001-01-01 00:00:00-05:00");
    when(rs.getString("ts_max")).thenReturn("9999-12-31 23:59:59.999999+14:00");
    when(rs.getString("ts_null")).thenReturn(null);

    JdbcSourceRowMapper rowMapper =
        new JdbcSourceRowMapper(
            new PostgreSQLJdbcValueMappings(),
            SourceSchemaReference.ofJdbc(JdbcSchemaReference.builder().setDbName("testdb").build()),
            tableSchema,
            "shard1");
    SourceRow sourceRow = rowMapper.mapRow(rs);
    GenericRecord payload = sourceRow.getPayload();

    // Verify Datastream unified timestampTz encoding: local wall-clock micros + int offset millis.
    GenericRecord posRecord = (GenericRecord) payload.get("ts_pos");
    assertThat(posRecord.get(TimeStampTz.TIMESTAMP_FIELD_NAME))
        .isEqualTo(Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L + 123_456L);
    assertThat(posRecord.get(TimeStampTz.OFFSET_FIELD_NAME)).isEqualTo(19_800_000);
    assertThat(payload.get("ts_null")).isNull();

    // Verify Avro binary serialization round-trip (mirrors GCS Avro export for DV).
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new GenericDatumWriter<GenericRecord>(payload.getSchema()).write(payload, encoder);
    encoder.flush();
    BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(out.toByteArray(), null);
    GenericRecord roundTripped =
        new GenericDatumReader<GenericRecord>(payload.getSchema()).read(null, decoder);
    assertThat(roundTripped).isEqualTo(payload);

    // Verify end-to-end conversion to GoogleSQL Spanner TIMESTAMP / STRING values.
    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("tz_events")
            .column("ts_pos")
            .timestamp()
            .endColumn()
            .column("ts_neg")
            .timestamp()
            .endColumn()
            .column("ts_utc")
            .timestamp()
            .endColumn()
            .column("ts_pre_epoch")
            .timestamp()
            .endColumn()
            .column("ts_min")
            .timestamp()
            .endColumn()
            .column("ts_max")
            .timestamp()
            .endColumn()
            .column("ts_null")
            .timestamp()
            .endColumn()
            .endTable()
            .build();
    Map<String, Value> gsqlValues =
        new GenericRecordTypeConvertor(new IdentityMapper(gsqlDdl), "", "shard1", null)
            .transformChangeEvent(roundTripped, "tz_events");
    assertThat(gsqlValues.get("ts_pos"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-01-15T05:00:45.123456Z")));
    assertThat(gsqlValues.get("ts_neg"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-03-01T04:00:00Z")));
    assertThat(gsqlValues.get("ts_utc"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("1970-02-02T18:05:06.123456Z")));
    assertThat(gsqlValues.get("ts_pre_epoch"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("1969-12-31T18:29:59.123456Z")));
    assertThat(gsqlValues.get("ts_min"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("0001-01-01T05:00:00Z")));
    assertThat(gsqlValues.get("ts_max"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("9999-12-31T09:59:59.999999Z")));
    assertThat(gsqlValues.get("ts_null")).isEqualTo(Value.timestamp(null));

    // Verify end-to-end conversion to PostgreSQL-dialect Spanner TIMESTAMPTZ / VARCHAR values.
    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("tz_events")
            .column("ts_pos")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_neg")
            .type(Type.pgVarchar())
            .max()
            .endColumn()
            .column("ts_pre_epoch")
            .type(Type.pgTimestamptz())
            .endColumn()
            .endTable()
            .build();
    Map<String, Value> pgValues =
        new GenericRecordTypeConvertor(new IdentityMapper(pgDdl), "", "shard1", null)
            .transformChangeEvent(roundTripped, "tz_events");
    assertThat(pgValues.get("ts_pos"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-01-15T05:00:45.123456Z")));
    assertThat(pgValues.get("ts_neg")).isEqualTo(Value.string("2024-03-01T04:00:00Z"));
    assertThat(pgValues.get("ts_pre_epoch"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("1969-12-31T18:29:59.123456Z")));
  }
}
