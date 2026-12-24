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
package com.google.cloud.teleport.v2.source.sqlserver.reader.io.jdbc.rowmapper.provider;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;

public class SqlServerJdbcValueMappingsTest {

  @Test
  public void testJsonJdbcMappings() throws Exception {
    SqlServerJdbcValueMappings provider = new SqlServerJdbcValueMappings();
    assertTrue(provider.getMappings().containsKey("JSON"));

    ResultSet rs = mock(ResultSet.class);
    when(rs.getString("json_col")).thenReturn("{\"key\": \"value\"}");

    JdbcValueMapper<?> jsonMapper = provider.getMappings().get("JSON");
    assertEquals("{\"key\": \"value\"}", jsonMapper.mapValue(rs, "json_col", null));
  }

  @Test
  public void testAllTypeMappingsAndEstimateColumnSize() throws Exception {
    SqlServerJdbcValueMappings provider = new SqlServerJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);

    byte[] sampleBytes = new byte[] {1, 2, 3, 4};
    when(rs.getBytes("bin_col")).thenReturn(sampleBytes);
    assertEquals(
        ByteBuffer.wrap(sampleBytes),
        provider.getMappings().get("BINARY").mapValue(rs, "bin_col", null));

    LocalDateTime dt = LocalDateTime.of(1970, 1, 1, 0, 0, 1, 500_000);
    when(rs.getObject("dt_col", LocalDateTime.class)).thenReturn(dt);
    assertEquals(
        Long.valueOf(1000L * 1000 + 500),
        provider.getMappings().get("DATETIME").mapValue(rs, "dt_col", null));

    LocalDateTime dt2 = LocalDateTime.of(2020, 6, 15, 12, 30, 45, 123456700);
    when(rs.getObject("dt2_col", LocalDateTime.class)).thenReturn(dt2);
    GenericRecord dt2Record =
        (GenericRecord) provider.getMappings().get("DATETIME2").mapValue(rs, "dt2_col", null);
    assertEquals(
        dt2.toInstant(ZoneOffset.UTC).getEpochSecond(),
        dt2Record.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(123456700, dt2Record.get(TimestampNano.NANOS_FIELD_NAME));

    OffsetDateTime dto =
        OffsetDateTime.of(2020, 6, 15, 18, 0, 45, 999999900, ZoneOffset.of("+05:30"));
    when(rs.getObject("dto_col", OffsetDateTime.class)).thenReturn(dto);
    GenericRecord dtoRecord =
        (GenericRecord) provider.getMappings().get("DATETIMEOFFSET").mapValue(rs, "dto_col", null);
    assertEquals(dto.toInstant().getEpochSecond(), dtoRecord.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(999999900, dtoRecord.get(TimestampNano.NANOS_FIELD_NAME));

    LocalDate localDate = LocalDate.of(2023, 1, 2);
    when(rs.getObject("date_col", LocalDate.class)).thenReturn(localDate);
    assertEquals(
        Integer.valueOf((int) localDate.toEpochDay()),
        provider.getMappings().get("DATE").mapValue(rs, "date_col", null));

    BigDecimal bd = new BigDecimal("123.45");
    when(rs.getBigDecimal("dec_col")).thenReturn(bd);
    assertEquals(
        ByteBuffer.wrap(bd.unscaledValue().toByteArray()),
        provider.getMappings().get("DECIMAL").mapValue(rs, "dec_col", null));

    // estimateColumnSize for known and unknown types
    assertEquals(4, provider.estimateColumnSize(new SourceColumnType("INT", new Long[] {}, null)));
    assertEquals(
        5, provider.estimateColumnSize(new SourceColumnType("DECIMAL", new Long[] {5L, 2L}, null)));
    assertEquals(
        9,
        provider.estimateColumnSize(new SourceColumnType("DECIMAL", new Long[] {15L, 2L}, null)));
    assertEquals(
        13,
        provider.estimateColumnSize(new SourceColumnType("DECIMAL", new Long[] {25L, 2L}, null)));
    assertEquals(
        17,
        provider.estimateColumnSize(new SourceColumnType("NUMERIC", new Long[] {38L, 9L}, null)));
    assertEquals(
        10, provider.estimateColumnSize(new SourceColumnType("CHAR", new Long[] {10L}, null)));
    assertEquals(
        50, provider.estimateColumnSize(new SourceColumnType("VARCHAR", new Long[] {50L}, null)));
    assertEquals(
        8000, provider.estimateColumnSize(new SourceColumnType("VARCHAR", new Long[] {}, null)));
    assertEquals(
        20, provider.estimateColumnSize(new SourceColumnType("NCHAR", new Long[] {10L}, null)));
    assertEquals(
        100, provider.estimateColumnSize(new SourceColumnType("NVARCHAR", new Long[] {50L}, null)));
    assertEquals(
        16, provider.estimateColumnSize(new SourceColumnType("BINARY", new Long[] {16L}, null)));
    assertEquals(
        100,
        provider.estimateColumnSize(new SourceColumnType("VARBINARY", new Long[] {100L}, null)));
    assertEquals(
        65535,
        provider.estimateColumnSize(new SourceColumnType("UNKNOWN_TYPE", new Long[] {}, null)));
  }

  @Test
  public void testDatetime2AndDatetimeoffsetBoundariesAndNulls() throws Exception {
    SqlServerJdbcValueMappings provider = new SqlServerJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);

    LocalDateTime dt2Min = LocalDateTime.of(1, 1, 1, 0, 0, 0, 100);
    when(rs.getObject("dt2_min", LocalDateTime.class)).thenReturn(dt2Min);
    GenericRecord dt2MinRec =
        (GenericRecord) provider.getMappings().get("DATETIME2").mapValue(rs, "dt2_min", null);
    assertEquals(
        dt2Min.toInstant(ZoneOffset.UTC).getEpochSecond(),
        dt2MinRec.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(100, dt2MinRec.get(TimestampNano.NANOS_FIELD_NAME));

    LocalDateTime dt2Max = LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999900);
    when(rs.getObject("dt2_max", LocalDateTime.class)).thenReturn(dt2Max);
    GenericRecord dt2MaxRec =
        (GenericRecord) provider.getMappings().get("DATETIME2").mapValue(rs, "dt2_max", null);
    assertEquals(
        dt2Max.toInstant(ZoneOffset.UTC).getEpochSecond(),
        dt2MaxRec.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(999999900, dt2MaxRec.get(TimestampNano.NANOS_FIELD_NAME));

    LocalDateTime dt2PreEpoch = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456700);
    when(rs.getObject("dt2_pre", LocalDateTime.class)).thenReturn(dt2PreEpoch);
    GenericRecord dt2PreRec =
        (GenericRecord) provider.getMappings().get("DATETIME2").mapValue(rs, "dt2_pre", null);
    assertEquals(-1L, dt2PreRec.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(123456700, dt2PreRec.get(TimestampNano.NANOS_FIELD_NAME));

    OffsetDateTime dtoNegOffset =
        OffsetDateTime.of(1969, 12, 31, 18, 59, 59, 123456700, ZoneOffset.of("-05:00"));
    when(rs.getObject("dto_neg", OffsetDateTime.class)).thenReturn(dtoNegOffset);
    GenericRecord dtoNegRec =
        (GenericRecord) provider.getMappings().get("DATETIMEOFFSET").mapValue(rs, "dto_neg", null);
    assertEquals(-1L, dtoNegRec.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(123456700, dtoNegRec.get(TimestampNano.NANOS_FIELD_NAME));

    OffsetDateTime dtoMin = OffsetDateTime.of(1, 1, 1, 0, 0, 0, 100, ZoneOffset.UTC);
    when(rs.getObject("dto_min", OffsetDateTime.class)).thenReturn(dtoMin);
    GenericRecord dtoMinRec =
        (GenericRecord) provider.getMappings().get("DATETIMEOFFSET").mapValue(rs, "dto_min", null);
    assertEquals(
        dtoMin.toInstant().getEpochSecond(), dtoMinRec.get(TimestampNano.SECONDS_FIELD_NAME));
    assertEquals(100, dtoMinRec.get(TimestampNano.NANOS_FIELD_NAME));

    when(rs.getObject("dt2_null", LocalDateTime.class)).thenReturn(null);
    assertNull(provider.getMappings().get("DATETIME2").mapValue(rs, "dt2_null", null));

    when(rs.getObject("dto_null", OffsetDateTime.class)).thenReturn(null);
    assertNull(provider.getMappings().get("DATETIMEOFFSET").mapValue(rs, "dto_null", null));
  }

  @Test
  public void testDateAndDatetimePre1582AndBoundaries() throws Exception {
    SqlServerJdbcValueMappings provider = new SqlServerJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);
    JdbcValueMapper<?> dateMapper = provider.getMappings().get("DATE");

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

    when(rs.getObject("d_null", LocalDate.class)).thenReturn(null);
    assertNull(dateMapper.mapValue(rs, "d_null", null));

    JdbcValueMapper<?> datetimeMapper = provider.getMappings().get("DATETIME");
    LocalDateTime dtMin = LocalDateTime.of(1753, 1, 1, 0, 0, 0);
    when(rs.getObject("dt_min", LocalDateTime.class)).thenReturn(dtMin);
    assertEquals(
        Long.valueOf(Instant.parse("1753-01-01T00:00:00Z").getEpochSecond() * 1_000_000L),
        datetimeMapper.mapValue(rs, "dt_min", null));

    LocalDateTime preEpochDt = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 500_000_000);
    when(rs.getObject("dt_pre", LocalDateTime.class)).thenReturn(preEpochDt);
    assertEquals(Long.valueOf(-500_000L), datetimeMapper.mapValue(rs, "dt_pre", null));

    LocalDateTime dtMax = LocalDateTime.of(9999, 12, 31, 23, 59, 59, 997_000_000);
    when(rs.getObject("dt_max", LocalDateTime.class)).thenReturn(dtMax);
    assertEquals(
        Long.valueOf(
            Instant.parse("9999-12-31T23:59:59Z").getEpochSecond() * 1_000_000L + 997_000L),
        datetimeMapper.mapValue(rs, "dt_max", null));

    when(rs.getObject("dt_null", LocalDateTime.class)).thenReturn(null);
    assertNull(datetimeMapper.mapValue(rs, "dt_null", null));

    JdbcValueMapper<?> smallDatetimeMapper = provider.getMappings().get("SMALLDATETIME");
    LocalDateTime sdtMin = LocalDateTime.of(1900, 1, 1, 0, 0, 0);
    when(rs.getObject("sdt_min", LocalDateTime.class)).thenReturn(sdtMin);
    assertEquals(
        Long.valueOf(Instant.parse("1900-01-01T00:00:00Z").getEpochSecond() * 1_000_000L),
        smallDatetimeMapper.mapValue(rs, "sdt_min", null));

    LocalDateTime sdtMax = LocalDateTime.of(2079, 6, 6, 23, 59, 0);
    when(rs.getObject("sdt_max", LocalDateTime.class)).thenReturn(sdtMax);
    assertEquals(
        Long.valueOf(Instant.parse("2079-06-06T23:59:00Z").getEpochSecond() * 1_000_000L),
        smallDatetimeMapper.mapValue(rs, "sdt_max", null));

    when(rs.getObject("sdt_null", LocalDateTime.class)).thenReturn(null);
    assertNull(smallDatetimeMapper.mapValue(rs, "sdt_null", null));
  }
}
