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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import java.sql.ResultSet;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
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
}
