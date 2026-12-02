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
package com.custom;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.teleport.v2.spanner.exceptions.InvalidTransformationException;
import com.google.cloud.teleport.v2.spanner.utils.MigrationTransformationRequest;
import com.google.cloud.teleport.v2.spanner.utils.MigrationTransformationResponse;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/** Tests for {@link CustomTransformationWithShardForLiveIT#toSourceRow}. */
public class CustomTransformationWithShardForLiveITTest {

  private final CustomTransformationWithShardForLiveIT transformer =
      new CustomTransformationWithShardForLiveIT();

  private static Map<String, Object> allDatatypeRow() {
    Map<String, Object> row = new HashMap<>();
    row.put("varchar_column", "example2");
    row.put("tinyint_column", "12");
    row.put("text_column", "text");
    row.put("int_column", "112");
    row.put("bigint_column", "1000");
    row.put("float_column", new BigDecimal("1.5"));
    row.put("double_column", new BigDecimal("2.5"));
    row.put("decimal_column", "10.5");
    row.put("year_column", "2024");
    row.put("date_column", "2024-01-31");
    row.put("datetime_column", "2024-01-01T10:00:00Z");
    row.put("timestamp_column", "2024-01-01T10:00:00Z");
    row.put("time_column", "10:00:00");
    return row;
  }

  private static MigrationTransformationRequest request(
      String table, Map<String, Object> row, String eventType) {
    return new MigrationTransformationRequest(table, row, "shard1", eventType);
  }

  @Test
  public void testToSourceRow_AllDatatypeTransformation_InsertReturnsPlainValues()
      throws Exception {
    MigrationTransformationResponse response =
        transformer.toSourceRow(request("AllDatatypeTransformation", allDatatypeRow(), "INSERT"));

    assertFalse(response.isEventFiltered());
    Map<String, Object> out = response.getResponseRow();
    assertEquals("100", out.get("source_only_pk"));
    assertEquals("13", out.get("tinyint_column"));
    assertEquals("text append", out.get("text_column"));
    assertEquals("113", out.get("int_column"));
    assertEquals("1001", out.get("bigint_column"));
    assertEquals("2.5", out.get("float_column"));
    assertEquals("3.5", out.get("double_column"));
    assertEquals("9.5", out.get("decimal_column"));
    assertEquals(Boolean.FALSE, out.get("bool_column"));
    assertEquals("3", out.get("enum_column"));
    assertArrayEquals(
        "blob_column_appended".getBytes(StandardCharsets.UTF_8), (byte[]) out.get("blob_column"));
    assertArrayEquals(
        "binary_column_appended".getBytes(StandardCharsets.UTF_8),
        (byte[]) out.get("binary_column"));
    assertArrayEquals("5".getBytes(StandardCharsets.UTF_8), (byte[]) out.get("bit_column"));
    assertEquals("2025", out.get("year_column"));
    assertEquals("2024-02-01", out.get("date_column"));
    // Temporal values are returned in the source format, without timezone conversion.
    assertEquals("2024-01-01 09:59:59", out.get("datetime_column"));
    assertEquals("2024-01-01 09:59:59", out.get("timestamp_column"));
    assertEquals("10:10:00", out.get("time_column"));
  }

  @Test
  public void testToSourceRow_AllDatatypeTransformation_InvalidDate() {
    Map<String, Object> row = allDatatypeRow();
    row.put("date_column", "not-a-date");

    assertThrows(
        InvalidTransformationException.class,
        () -> transformer.toSourceRow(request("AllDatatypeTransformation", row, "INSERT")));
  }

  @Test
  public void testToSourceRow_AllDatatypeTransformation_FilteredUpdatedAndDeletedEvents()
      throws Exception {
    Map<String, Object> filteredRow = allDatatypeRow();
    filteredRow.put("varchar_column", "example1");
    assertTrue(
        transformer
            .toSourceRow(request("AllDatatypeTransformation", filteredRow, "INSERT"))
            .isEventFiltered());

    MigrationTransformationResponse update =
        transformer.toSourceRow(request("AllDatatypeTransformation", allDatatypeRow(), "UPDATE"));
    assertFalse(update.isEventFiltered());
    assertNull(update.getResponseRow());

    assertTrue(
        transformer
            .toSourceRow(request("AllDatatypeTransformation", allDatatypeRow(), "DELETE"))
            .isEventFiltered());
  }

  @Test
  public void testToSourceRow_OtherTables() throws Exception {
    Map<String, Object> person = new HashMap<>();
    person.put("first_name1", "a");
    person.put("last_name1", "b");
    person.put("first_name2", "c");
    person.put("last_name2", "d");
    person.put("first_name3", "e");
    person.put("last_name3", "f");
    Map<String, Object> personOut =
        transformer.toSourceRow(request("Person", person, "INSERT")).getResponseRow();
    assertEquals("a b", personOut.get("full_name1"));
    assertEquals("e f", personOut.get("full_name3"));

    Map<String, Object> user = new HashMap<>();
    user.put("name", "first last");
    Map<String, Object> userOut =
        transformer.toSourceRow(request("Users1", user, "INSERT")).getResponseRow();
    assertEquals("first", userOut.get("first_name"));
    assertEquals("last", userOut.get("last_name"));

    assertNull(
        transformer.toSourceRow(request("Unknown", new HashMap<>(), "INSERT")).getResponseRow());
  }
}
