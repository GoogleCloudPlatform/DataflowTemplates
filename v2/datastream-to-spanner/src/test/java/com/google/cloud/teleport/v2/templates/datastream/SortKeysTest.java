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
package com.google.cloud.teleport.v2.templates.datastream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.junit.Test;

/** Unit tests for {@link SortKeys}. */
public final class SortKeysTest {

  private static int compare(String a, String b) {
    return SortKeys.parse(a).compareTo(SortKeys.parse(b));
  }

  @Test
  public void parsesIntegersAndMixedScalarTypes() {
    assertEquals(
        List.of(1795651200L, 46L, 2944L, 2L, 1L),
        SortKeys.parse("[1795651200,46,2944,2,1]").getValues());
    assertEquals(
        Arrays.asList(1640410924408L, "mysql-bin.000001", 4L, null, new BigDecimal("2.5"), true),
        SortKeys.parse("[1640410924408,\"mysql-bin.000001\",4,null,2.5,true]").getValues());
    assertEquals(
        List.of(1794463725000L, 2299408374L, "0xffffff.ffffffff.ffff", 51L),
        SortKeys.parse("[1794463725000,2299408374,\"0xffffff.ffffffff.ffff\",51]").getValues());
  }

  @Test
  public void returnsNullForMissingEmptyOrInvalidSortKeys() {
    assertNull(SortKeys.parse(null));
    assertNull(SortKeys.parse(""));
    assertNull(SortKeys.parse("   "));
    assertNull(SortKeys.parse("[]"));
    assertNull(SortKeys.parse("not json"));
    assertNull(SortKeys.parse("{\"a\":1}"));
    assertNull(SortKeys.parse("[1,{\"nested\":2}]"));
    assertNull(SortKeys.parse("[1,[2,3]]"));
  }

  @Test
  public void fromChangeEvent() {
    assertNull(SortKeys.fromChangeEvent(null));
    ObjectNode event = new ObjectMapper().createObjectNode();
    assertNull(SortKeys.fromChangeEvent(event));
    event.putNull(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.fromChangeEvent(event));

    // Native JSON array (all-long, e.g. SQL Server / Oracle OBLP).
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1795651200L).add(46).add(2944).add(2).add(1);
    assertEquals(
        List.of(1795651200L, 46L, 2944L, 2L, 1L), SortKeys.fromChangeEvent(event).getValues());

    // Native JSON array (mixed long + string, e.g. Oracle LogMiner / MySQL / PostgreSQL).
    event
        .putArray(SortKeys.SORT_KEYS_KEY)
        .add(1794463725000L)
        .add(2299408374L)
        .add("0xffffff.ffffffff.ffff")
        .add(51L);
    assertEquals(
        List.of(1794463725000L, 2299408374L, "0xffffff.ffffffff.ffff", 51L),
        SortKeys.fromChangeEvent(event).getValues());

    // JSON string holding the array (e.g. DLQ events).
    event.put(SortKeys.SORT_KEYS_KEY, "[1,\"a\",3]");
    assertEquals(List.of(1L, "a", 3L), SortKeys.fromChangeEvent(event).getValues());
  }

  @Test
  public void fromChangeEventReturnsNullForEmptyOrInvalidValue() {
    ObjectNode event = new ObjectMapper().createObjectNode();
    event.putArray(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.fromChangeEvent(event));
    event.put(SortKeys.SORT_KEYS_KEY, "  ");
    assertNull(SortKeys.fromChangeEvent(event));
    event.put(SortKeys.SORT_KEYS_KEY, "[]");
    assertNull(SortKeys.fromChangeEvent(event));
    event.putObject(SortKeys.SORT_KEYS_KEY).put("a", 1);
    assertNull(SortKeys.fromChangeEvent(event));
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1).addObject().put("nested", 1);
    assertNull(SortKeys.fromChangeEvent(event));
  }

  @Test
  public void toShadowValueConsistentWithFromChangeEvent() {
    assertNull(SortKeys.toShadowValue(null));
    ObjectNode event = new ObjectMapper().createObjectNode();
    assertNull(SortKeys.toShadowValue(event));
    event.putNull(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.toShadowValue(event));
    event.putArray(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.toShadowValue(event));
    event.put(SortKeys.SORT_KEYS_KEY, "");
    assertNull(SortKeys.toShadowValue(event));
    event.put(SortKeys.SORT_KEYS_KEY, "   ");
    assertNull(SortKeys.toShadowValue(event));
    event.put(SortKeys.SORT_KEYS_KEY, "[]");
    assertNull(SortKeys.toShadowValue(event));
    event.putObject(SortKeys.SORT_KEYS_KEY).put("a", 1);
    assertNull(SortKeys.toShadowValue(event));

    // All-long array round-trips cleanly.
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1795651200L).add(46).add(2944).add(2).add(1);
    String stored = SortKeys.toShadowValue(event);
    assertEquals("[1795651200,46,2944,2,1]", stored);
    assertEquals(0, SortKeys.parse(stored).compareTo(SortKeys.fromChangeEvent(event)));

    // Mixed long + string array round-trips cleanly.
    event
        .putArray(SortKeys.SORT_KEYS_KEY)
        .add(1794463725000L)
        .add(2299408374L)
        .add("0xffffff.ffffffff.ffff")
        .add(51L);
    String oracleStored = SortKeys.toShadowValue(event);
    assertEquals("[1794463725000,2299408374,\"0xffffff.ffffffff.ffff\",51]", oracleStored);
    assertEquals(0, SortKeys.parse(oracleStored).compareTo(SortKeys.fromChangeEvent(event)));

    // String holding a valid array is preserved (trimmed).
    event.put(SortKeys.SORT_KEYS_KEY, " [1,2,3] ");
    assertEquals("[1,2,3]", SortKeys.toShadowValue(event));
  }

  @Test
  public void comparesValueByValue() {
    // Numeric comparison (not lexicographic: 10 > 2).
    assertTrue(compare("[1795651200,33,271,2,0]", "[1795651200,33,271,10,0]") < 0);
    // Same LSN: DELETE (0) before INSERT (1).
    assertTrue(compare("[1795651200,33,271,1,0]", "[1795651200,33,271,1,1]") < 0);
    // Equal arrays.
    assertEquals(0, compare("[1795651200,33,271,1,1]", "[1795651200,33,271,1,1]"));
    // String elements compare lexicographically by default.
    assertTrue(
        compare(
                "[1640410924408,\"mysql-bin.000001\",100]",
                "[1640410924408,\"mysql-bin.000002\",4]")
            < 0);
    // Null sorts lowest; booleans compare false < true; decimals compare numerically.
    assertTrue(compare("[1,null]", "[1,0]") < 0);
    assertTrue(compare("[1,null]", "[1,\"\"]") < 0);
    assertEquals(0, compare("[1,null]", "[1,null]"));
    assertTrue(compare("[1,false]", "[1,true]") < 0);
    assertTrue(compare("[1,2]", "[1,2.5]") < 0);
    assertEquals(0, compare("[1,2]", "[1,2.0]"));
    // A prefix sorts first.
    assertTrue(compare("[1,2]", "[1,2,0]") < 0);
  }

  @Test
  public void comparesWithCustomStringComparator() {
    SortKeys a = SortKeys.parse("[100,200,\"abc\",1]");
    SortKeys b = SortKeys.parse("[100,200,\"ABC\",1]");
    // Default comparator is case-sensitive ('a' > 'A').
    assertTrue(a.compareTo(b) > 0);
    // Custom case-insensitive comparator treats them as equal.
    assertEquals(0, a.compareTo(b, String.CASE_INSENSITIVE_ORDER));
    // Reversed string comparator reverses ordering.
    assertTrue(
        SortKeys.parse("[1,\"a\"]")
                .compareTo(SortKeys.parse("[1,\"b\"]"), Comparator.reverseOrder())
            > 0);
  }

  @Test
  public void comparesFromStartIndex() {
    // Index 0 differs (999 > 100), but starting from index 1 compares 200 < 300.
    SortKeys a = SortKeys.parse("[999,200,\"x\"]");
    SortKeys b = SortKeys.parse("[100,300,\"x\"]");
    assertTrue(a.compareTo(b) > 0);
    assertTrue(a.compareTo(b, 1, Comparator.naturalOrder()) < 0);
    assertThrows(
        IllegalArgumentException.class, () -> a.compareTo(b, -1, Comparator.naturalOrder()));
  }

  @Test
  public void preservesHighPrecisionBigDecimalOnRoundTrip() throws Exception {
    ObjectMapper decimalMapper =
        new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    String json = "{\"_metadata_sort_keys\":[1,12345678901234567890.12345678901234567891]}";
    SortKeys fromEvent = SortKeys.fromChangeEvent(decimalMapper.readTree(json));
    String shadowValue = SortKeys.toShadowValue(decimalMapper.readTree(json));
    SortKeys fromShadow = SortKeys.parse(shadowValue);
    assertEquals(0, fromEvent.compareTo(fromShadow));
    assertEquals(
        new BigDecimal("12345678901234567890.12345678901234567891"), fromShadow.getValues().get(1));
  }

  @Test
  public void comparesCrossTypeElementsDeterministically() {
    SortKeys boolVal = SortKeys.parse("[1,true]");
    SortKeys numVal = SortKeys.parse("[1,10]");
    SortKeys strVal = SortKeys.parse("[1,\"10\"]");
    assertTrue(boolVal.compareTo(numVal) < 0);
    assertTrue(numVal.compareTo(strVal) < 0);
    assertTrue(boolVal.compareTo(strVal) < 0);
    assertTrue(strVal.compareTo(numVal) > 0);
  }

  @Test
  public void equalsAndHashCodeConsistentWithCompareTo() {
    SortKeys intVal = SortKeys.parse("[0,2,10,\"abc\",null,true]");
    SortKeys decVal = SortKeys.parse("[0.0,2.00,10.0,\"abc\",null,true]");
    SortKeys diffValue = SortKeys.parse("[0,2,11,\"abc\",null,true]");
    SortKeys diffLength = SortKeys.parse("[0,2,10,\"abc\",null]");
    SortKeys diffType = SortKeys.parse("[0,2,\"10\",\"abc\",null,true]");

    assertEquals(0, intVal.compareTo(decVal));
    assertEquals(intVal, decVal);
    assertEquals(intVal.hashCode(), decVal.hashCode());
    assertEquals(intVal, intVal);

    assertFalse(intVal.equals(diffValue));
    assertFalse(intVal.equals(diffLength));
    assertFalse(intVal.equals(diffType));
    assertFalse(intVal.equals(null));
    assertFalse(intVal.equals("not-sort-keys"));
  }

  @Test
  public void shadowTableHasColumn() {
    Ddl ddl =
        Ddl.builder()
            .createTable("shadow_Users")
            .column("id")
            .int64()
            .endColumn()
            .column("sort_keys")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    assertTrue(SortKeys.shadowTableHasColumn(ddl, "shadow_Users", "sort_keys"));
    assertFalse(SortKeys.shadowTableHasColumn(ddl, "shadow_Users", "other"));
    assertFalse(SortKeys.shadowTableHasColumn(ddl, "shadow_Other", "sort_keys"));
    assertFalse(SortKeys.shadowTableHasColumn(null, "shadow_Users", "sort_keys"));
  }
}
