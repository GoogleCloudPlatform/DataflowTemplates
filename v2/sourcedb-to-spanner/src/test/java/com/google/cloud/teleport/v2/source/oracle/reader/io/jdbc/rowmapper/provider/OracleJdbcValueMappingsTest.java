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
import java.sql.ResultSetMetaData;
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

  @Test
  public void testFloatExtractsDoublePrecisionWithout32BitNarrowing() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getDouble("f_exact_int")).thenReturn(9007199254740992.0d);
    when(rs.getDouble("f_tiny")).thenReturn(2.2250738585072014E-100d);
    when(rs.getDouble("f_large")).thenReturn(1.7976931348623157E+100d);
    when(rs.getDouble("f_dec")).thenReturn(99999999.99d);
    when(rs.getDouble("f_null")).thenReturn(0.0d);
    when(rs.wasNull()).thenReturn(false, false, false, false, true);

    JdbcValueMapper<?> floatMapper = provider.getMappings().get("FLOAT");
    assertThat(floatMapper.mapValue(rs, "f_exact_int", null)).isEqualTo(9007199254740992.0d);
    assertThat(floatMapper.mapValue(rs, "f_tiny", null)).isEqualTo(2.2250738585072014E-100d);
    assertThat(floatMapper.mapValue(rs, "f_large", null)).isEqualTo(1.7976931348623157E+100d);
    assertThat(floatMapper.mapValue(rs, "f_dec", null)).isEqualTo(99999999.99d);
    assertThat(floatMapper.mapValue(rs, "f_null", null)).isNull();
  }

  @Test
  public void testFloatMapsEndToEndForGoogleSqlAndPostgresTargets() throws Exception {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("float_t")
            .addSourceColumnNameToSourceColumnType(
                "id", new SourceColumnType("NUMBER", new Long[] {5L, 0L}, null))
            .addSourceColumnNameToSourceColumnType(
                "f53_int", new SourceColumnType("FLOAT", new Long[] {53L}, null))
            .addSourceColumnNameToSourceColumnType(
                "f53_tiny", new SourceColumnType("FLOAT", new Long[] {53L}, null))
            .addSourceColumnNameToSourceColumnType(
                "f53_large", new SourceColumnType("FLOAT", new Long[] {53L}, null))
            .setEstimatedRowSize(88L)
            .build();

    ResultSet rs = mock(ResultSet.class);
    when(rs.getString("id")).thenReturn("1");
    when(rs.getDouble("f53_int")).thenReturn(9007199254740992.0d);
    when(rs.getDouble("f53_tiny")).thenReturn(2.2250738585072014E-100d);
    when(rs.getDouble("f53_large")).thenReturn(1.7976931348623157E+100d);

    JdbcSourceRowMapper rowMapper =
        new JdbcSourceRowMapper(
            provider,
            SourceSchemaReference.ofJdbc(
                JdbcSchemaReference.builder().setDbName("ORCLPDB1").build()),
            tableSchema,
            "shard1");
    GenericRecord payload = rowMapper.mapRow(rs).getPayload();

    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("float_t")
            .column("id")
            .int64()
            .notNull()
            .endColumn()
            .column("f53_int")
            .float64()
            .endColumn()
            .column("f53_tiny")
            .float64()
            .endColumn()
            .column("f53_large")
            .float64()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    Map<String, Value> gsqlValues =
        new GenericRecordTypeConvertor(new IdentityMapper(gsqlDdl), "", "shard1", null)
            .transformChangeEvent(payload, "float_t");
    assertThat(gsqlValues.get("f53_int")).isEqualTo(Value.float64(9007199254740992.0d));
    assertThat(gsqlValues.get("f53_tiny")).isEqualTo(Value.float64(2.2250738585072014E-100d));
    assertThat(gsqlValues.get("f53_large")).isEqualTo(Value.float64(1.7976931348623157E+100d));

    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("float_t")
            .column("id")
            .pgInt8()
            .notNull()
            .endColumn()
            .column("f53_int")
            .pgFloat8()
            .endColumn()
            .column("f53_tiny")
            .pgFloat8()
            .endColumn()
            .column("f53_large")
            .pgFloat8()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    Map<String, Value> pgValues =
        new GenericRecordTypeConvertor(new IdentityMapper(pgDdl), "", "shard1", null)
            .transformChangeEvent(payload, "float_t");
    assertThat(pgValues.get("f53_int")).isEqualTo(Value.float64(9007199254740992.0d));
    assertThat(pgValues.get("f53_tiny")).isEqualTo(Value.float64(2.2250738585072014E-100d));
    assertThat(pgValues.get("f53_large")).isEqualTo(Value.float64(1.7976931348623157E+100d));
  }

  @Test
  public void testIntervalYearToMonthPreservesSignAndZeroPadding() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    ResultSetMetaData meta = mock(ResultSetMetaData.class);
    when(rs.getMetaData()).thenReturn(meta);

    when(rs.getString("ym_pos")).thenReturn("1-2");
    when(rs.findColumn("ym_pos")).thenReturn(1);
    when(meta.getPrecision(1)).thenReturn(2);

    when(rs.getString("ym_neg")).thenReturn("-1-2");
    when(rs.findColumn("ym_neg")).thenReturn(2);
    when(meta.getPrecision(2)).thenReturn(2);

    when(rs.getString("ym_neg_months")).thenReturn("-0-5");
    when(rs.findColumn("ym_neg_months")).thenReturn(3);
    when(meta.getPrecision(3)).thenReturn(2);

    when(rs.getString("ym_zero")).thenReturn("0-0");
    when(rs.findColumn("ym_zero")).thenReturn(4);
    when(meta.getPrecision(4)).thenReturn(2);

    when(rs.getString("ym_p4")).thenReturn("1-2");
    when(rs.findColumn("ym_p4")).thenReturn(5);
    when(meta.getPrecision(5)).thenReturn(4);

    when(rs.getString("ym_p0")).thenReturn("0-5");
    when(rs.findColumn("ym_p0")).thenReturn(6);
    when(meta.getPrecision(6)).thenReturn(0);

    when(rs.getString("ym_null")).thenReturn(null);

    JdbcValueMapper<?> mapper = provider.getMappings().get("INTERVAL YEAR TO MONTH");
    assertThat(mapper.mapValue(rs, "ym_pos", null)).isEqualTo("+01-02");
    assertThat(mapper.mapValue(rs, "ym_neg", null)).isEqualTo("-01-02");
    assertThat(mapper.mapValue(rs, "ym_neg_months", null)).isEqualTo("-00-05");
    assertThat(mapper.mapValue(rs, "ym_zero", null)).isEqualTo("+00-00");
    assertThat(mapper.mapValue(rs, "ym_p4", null)).isEqualTo("+0001-02");
    assertThat(mapper.mapValue(rs, "ym_p0", null)).isEqualTo("+0-05");
    assertThat(mapper.mapValue(rs, "ym_null", null)).isNull();

    // Falls back to Oracle's default year precision (2) when ResultSetMetaData is unavailable.
    ResultSet rsNoMeta = mock(ResultSet.class);
    when(rsNoMeta.getString("ym_default")).thenReturn("1-2");
    assertThat(mapper.mapValue(rsNoMeta, "ym_default", null)).isEqualTo("+01-02");

    // Already formatted, max precision, negative zero, null, negative precision, and unrecognized.
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth(null, 2)).isNull();
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("+01-02", 2)).isEqualTo("+01-02");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("99-11", 2)).isEqualTo("+99-11");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("-0-0", 2)).isEqualTo("+00-00");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("1-2", 0)).isEqualTo("+01-02");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("1-2", -1)).isEqualTo("+01-02");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("123456789-11", 9))
        .isEqualTo("+123456789-11");
    assertThat(OracleJdbcValueMappings.formatIntervalYearToMonth("unexpected", 2))
        .isEqualTo("unexpected");

    // Non-positive column index or negative precision falls back to default (2).
    when(rs.getString("ym_no_idx")).thenReturn("1-2");
    when(rs.findColumn("ym_no_idx")).thenReturn(0);
    assertThat(mapper.mapValue(rs, "ym_no_idx", null)).isEqualTo("+01-02");

    when(rs.getString("ym_neg_prec")).thenReturn("1-2");
    when(rs.findColumn("ym_neg_prec")).thenReturn(7);
    when(meta.getPrecision(7)).thenReturn(-1);
    assertThat(mapper.mapValue(rs, "ym_neg_prec", null)).isEqualTo("+01-02");
  }

  @Test
  public void testIntervalDayToSecondPreservesSignAndZeroPadding() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    ResultSetMetaData meta = mock(ResultSetMetaData.class);
    when(rs.getMetaData()).thenReturn(meta);

    when(rs.getString("ds_pos")).thenReturn("1 2:3:4.5");
    when(rs.findColumn("ds_pos")).thenReturn(1);
    when(meta.getPrecision(1)).thenReturn(2);
    when(meta.getScale(1)).thenReturn(6);

    when(rs.getString("ds_neg_tiny")).thenReturn("-0 0:0:0.000001");
    when(rs.findColumn("ds_neg_tiny")).thenReturn(2);
    when(meta.getPrecision(2)).thenReturn(2);
    when(meta.getScale(2)).thenReturn(6);

    when(rs.getString("ds_zero")).thenReturn("0 0:0:0.0");
    when(rs.findColumn("ds_zero")).thenReturn(3);
    when(meta.getPrecision(3)).thenReturn(2);
    when(meta.getScale(3)).thenReturn(6);

    when(rs.getString("ds_scale0")).thenReturn("1 2:3:4.0");
    when(rs.findColumn("ds_scale0")).thenReturn(4);
    when(meta.getPrecision(4)).thenReturn(2);
    when(meta.getScale(4)).thenReturn(0);

    when(rs.getString("ds_p9_s9")).thenReturn("1 0:0:0.123456789");
    when(rs.findColumn("ds_p9_s9")).thenReturn(5);
    when(meta.getPrecision(5)).thenReturn(9);
    when(meta.getScale(5)).thenReturn(9);

    when(rs.getString("ds_p0_s6")).thenReturn("0 2:3:4.5");
    when(rs.findColumn("ds_p0_s6")).thenReturn(6);
    when(meta.getPrecision(6)).thenReturn(0);
    when(meta.getScale(6)).thenReturn(6);

    when(rs.getString("ds_null")).thenReturn(null);

    JdbcValueMapper<?> mapper = provider.getMappings().get("INTERVAL DAY TO SECOND");
    assertThat(mapper.mapValue(rs, "ds_pos", null)).isEqualTo("+01 02:03:04.500000");
    assertThat(mapper.mapValue(rs, "ds_neg_tiny", null)).isEqualTo("-00 00:00:00.000001");
    assertThat(mapper.mapValue(rs, "ds_zero", null)).isEqualTo("+00 00:00:00.000000");
    assertThat(mapper.mapValue(rs, "ds_scale0", null)).isEqualTo("+01 02:03:04");
    assertThat(mapper.mapValue(rs, "ds_p9_s9", null)).isEqualTo("+000000001 00:00:00.123456789");
    assertThat(mapper.mapValue(rs, "ds_p0_s6", null)).isEqualTo("+0 02:03:04.500000");
    assertThat(mapper.mapValue(rs, "ds_null", null)).isNull();

    // Falls back to Oracle's default DAY(2) TO SECOND(6) when ResultSetMetaData is unavailable.
    ResultSet rsNoMeta = mock(ResultSet.class);
    when(rsNoMeta.getString("ds_default")).thenReturn("99 23:59:59.999999");
    assertThat(mapper.mapValue(rsNoMeta, "ds_default", null)).isEqualTo("+99 23:59:59.999999");

    // Additional edge cases: null, negative zero, omitted/non-zero frac, negative precision/scale.
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond(null, 2, 6)).isNull();
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("-0 0:0:0.0", 2, 6))
        .isEqualTo("+00 00:00:00.000000");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("1 2:3:4", 2, 6))
        .isEqualTo("+01 02:03:04.000000");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("1 2:3:4", 2, 0))
        .isEqualTo("+01 02:03:04");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("1 2:3:4.5", 2, 0))
        .isEqualTo("+01 02:03:04.5");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("1 2:3:4.5", 0, -1))
        .isEqualTo("+01 02:03:04.500000");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("1 2:3:4.5", -1, 6))
        .isEqualTo("+01 02:03:04.500000");
    assertThat(OracleJdbcValueMappings.formatIntervalDayToSecond("unexpected", 2, 6))
        .isEqualTo("unexpected");

    // Non-positive column index or negative metadata precision/scale falls back to defaults.
    when(rs.getString("ds_no_idx")).thenReturn("1 2:3:4.5");
    when(rs.findColumn("ds_no_idx")).thenReturn(0);
    assertThat(mapper.mapValue(rs, "ds_no_idx", null)).isEqualTo("+01 02:03:04.500000");

    when(rs.getString("ds_neg_meta")).thenReturn("1 2:3:4.5");
    when(rs.findColumn("ds_neg_meta")).thenReturn(7);
    when(meta.getPrecision(7)).thenReturn(-1);
    when(meta.getScale(7)).thenReturn(-1);
    assertThat(mapper.mapValue(rs, "ds_neg_meta", null)).isEqualTo("+01 02:03:04.500000");
  }

  @Test
  public void testDatePreservesPre1582AndBoundaryDates() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    JdbcValueMapper<?> dateMapper = provider.getMappings().get("DATE");

    for (LocalDateTime dt :
        new LocalDateTime[] {
          LocalDateTime.of(1, 1, 1, 0, 0, 0),
          LocalDateTime.of(1000, 6, 15, 12, 0, 0),
          LocalDateTime.of(1582, 10, 4, 0, 0, 0),
          LocalDateTime.of(1582, 10, 15, 0, 0, 0),
          LocalDateTime.of(1969, 12, 31, 23, 59, 59),
          LocalDateTime.of(9999, 12, 31, 23, 59, 59)
        }) {
      when(rs.getObject("d_col", LocalDateTime.class)).thenReturn(dt);
      assertThat(dateMapper.mapValue(rs, "d_col", null))
          .isEqualTo(dt.toInstant(ZoneOffset.UTC).getEpochSecond() * 1_000_000L);
    }

    when(rs.getObject("d_null", LocalDateTime.class)).thenReturn(null);
    assertThat(dateMapper.mapValue(rs, "d_null", null)).isNull();
  }
}
