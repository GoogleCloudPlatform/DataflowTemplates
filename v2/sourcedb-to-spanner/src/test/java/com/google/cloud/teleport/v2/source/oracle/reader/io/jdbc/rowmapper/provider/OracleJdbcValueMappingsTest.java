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
package com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.rowmapper.provider;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcSourceRowMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.source.oracle.OracleSrcToSpSourceConnector;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.avro.GenericRecordTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link OracleJdbcValueMappings}. */
@RunWith(JUnit4.class)
public class OracleJdbcValueMappingsTest {

  private final OracleJdbcValueMappings provider = new OracleJdbcValueMappings();

  @Test
  public void testTimestampPreservesNanosecondsAndFullRange() throws Exception {
    ResultSet rs = mock(ResultSet.class);

    LocalDateTime mid = LocalDateTime.of(2020, 6, 15, 12, 30, 45, 123456789);
    when(rs.getObject("ts_mid", LocalDateTime.class)).thenReturn(mid);
    GenericRecord midRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_mid", null);
    assertThat(midRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(mid.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(midRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    LocalDateTime min = LocalDateTime.of(1, 1, 1, 0, 0, 0, 1);
    when(rs.getObject("ts_min", LocalDateTime.class)).thenReturn(min);
    GenericRecord minRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_min", null);
    assertThat(minRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(min.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(minRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(1);

    LocalDateTime max = LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999);
    when(rs.getObject("ts_max", LocalDateTime.class)).thenReturn(max);
    GenericRecord maxRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_max", null);
    assertThat(maxRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(max.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(maxRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(999999999);

    LocalDateTime preEpoch = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456789);
    when(rs.getObject("ts_pre", LocalDateTime.class)).thenReturn(preEpoch);
    GenericRecord preRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_pre", null);
    assertThat(preRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(preRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    when(rs.getObject("ts_null", LocalDateTime.class)).thenReturn(null);
    assertThat(provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_null", null)).isNull();
  }

  @Test
  public void testTimestampWithTimeZonePreservesNanosecondsAndUtcInstant() throws Exception {
    ResultSet rs = mock(ResultSet.class);

    ZonedDateTime zdt =
        ZonedDateTime.of(2020, 6, 15, 18, 0, 45, 123456789, ZoneOffset.of("+05:30"));
    when(rs.getObject("tstz", ZonedDateTime.class)).thenReturn(zdt);
    GenericRecord rec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz", null);
    assertThat(rec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(zdt.toEpochSecond());
    assertThat(rec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    ZonedDateTime farFuture = ZonedDateTime.of(9999, 12, 31, 23, 59, 59, 999999999, ZoneOffset.UTC);
    when(rs.getObject("tsltz", ZonedDateTime.class)).thenReturn(farFuture);
    GenericRecord ltzRec =
        (GenericRecord)
            provider
                .getMappings()
                .get("TIMESTAMP WITH LOCAL TIME ZONE")
                .mapValue(rs, "tsltz", null);
    assertThat(ltzRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(farFuture.toEpochSecond());
    assertThat(ltzRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(999999999);

    ZonedDateTime negOffsetPreEpoch =
        ZonedDateTime.of(1969, 12, 31, 18, 59, 59, 123456789, ZoneOffset.of("-05:00"));
    when(rs.getObject("tstz_neg", ZonedDateTime.class)).thenReturn(negOffsetPreEpoch);
    GenericRecord negRec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz_neg", null);
    assertThat(negRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(negRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    when(rs.getObject("tstz_null", ZonedDateTime.class)).thenReturn(null);
    assertThat(
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz_null", null))
        .isNull();
    assertThat(
            provider
                .getMappings()
                .get("TIMESTAMP WITH LOCAL TIME ZONE")
                .mapValue(rs, "tstz_null", null))
        .isNull();
  }

  @Test
  public void testBfileReturnsNullWithoutReadingResultSet() throws Exception {
    ResultSet rs = mock(ResultSet.class);

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "bfile_col", null)).isNull();
    verifyNoInteractions(rs);

    int size = provider.estimateColumnSize(new SourceColumnType("BFILE", new Long[] {}, null));
    assertThat(size).isEqualTo(0);
  }

  @Test
  public void testBfileMapsToNullForGoogleSqlAndPostgresStringAndBytesTargets() throws Exception {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("bfile_table")
            .addSourceColumnNameToSourceColumnType(
                "id", new SourceColumnType("NUMBER", new Long[] {10L, 0L}, null))
            .addSourceColumnNameToSourceColumnType(
                "bfile_str", new SourceColumnType("BFILE", new Long[] {}, null))
            .addSourceColumnNameToSourceColumnType(
                "bfile_bytes", new SourceColumnType("BFILE", new Long[] {}, null))
            .setEstimatedRowSize(22L)
            .build();

    ResultSet rs = mock(ResultSet.class);
    when(rs.getString("id")).thenReturn("1");

    JdbcSourceRowMapper rowMapper =
        new JdbcSourceRowMapper(
            provider,
            SourceSchemaReference.ofJdbc(
                JdbcSchemaReference.builder().setDbName("ORCLPDB1").build()),
            tableSchema,
            "shard1");
    SourceRow sourceRow = rowMapper.mapRow(rs);
    GenericRecord payload = sourceRow.getPayload();
    assertThat(payload.get("bfile_str")).isNull();
    assertThat(payload.get("bfile_bytes")).isNull();

    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("bfile_table")
            .column("id")
            .int64()
            .notNull()
            .endColumn()
            .column("bfile_str")
            .string()
            .max()
            .endColumn()
            .column("bfile_bytes")
            .bytes()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    Map<String, Value> gsqlValues =
        new GenericRecordTypeConvertor(new IdentityMapper(gsqlDdl), "", "shard1", null)
            .transformChangeEvent(payload, "bfile_table");
    assertThat(gsqlValues.get("id")).isEqualTo(Value.int64(1L));
    assertThat(gsqlValues.get("bfile_str")).isEqualTo(Value.string(null));
    assertThat(gsqlValues.get("bfile_bytes")).isEqualTo(Value.bytes(null));

    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("bfile_table")
            .column("id")
            .pgInt8()
            .notNull()
            .endColumn()
            .column("bfile_str")
            .pgVarchar()
            .max()
            .endColumn()
            .column("bfile_bytes")
            .pgBytea()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    Map<String, Value> pgValues =
        new GenericRecordTypeConvertor(new IdentityMapper(pgDdl), "", "shard1", null)
            .transformChangeEvent(payload, "bfile_table");
    assertThat(pgValues.get("id")).isEqualTo(Value.int64(1L));
    assertThat(pgValues.get("bfile_str")).isEqualTo(Value.string(null));
    assertThat(pgValues.get("bfile_bytes")).isEqualTo(Value.bytes(null));
  }
}
