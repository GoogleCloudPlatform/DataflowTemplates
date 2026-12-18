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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import org.junit.Test;

/** Unit tests for {@link SortKeys}. */
public final class SortKeysTest {

  private static int compare(String a, String b) {
    return SortKeys.parse(a).compareTo(SortKeys.parse(b));
  }

  @Test
  public void parsesIntegers() {
    assertArrayEquals(
        new long[] {1795651200L, 46L, 2944L, 2L, 1L},
        SortKeys.parse("[1795651200,46,2944,2,1]").getValues());
  }

  @Test
  public void returnsNullForMissingOrInvalidSortKeys() {
    assertNull(SortKeys.parse(null));
    assertNull(SortKeys.parse(""));
    assertNull(SortKeys.parse("[]"));
    assertNull(SortKeys.parse("not json"));
    assertNull(SortKeys.parse("{\"a\":1}"));
    assertNull(SortKeys.parse("[1,\"a\"]"));
    assertNull(SortKeys.parse("[1,2.5]"));
  }

  @Test
  public void fromChangeEvent() {
    ObjectNode event = new ObjectMapper().createObjectNode();
    assertNull(SortKeys.fromChangeEvent(event));
    event.putNull(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.fromChangeEvent(event));
    // JSON array, as set by DataStreamIO.
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1795651200L).add(46).add(2944).add(2).add(1);
    assertArrayEquals(
        new long[] {1795651200L, 46L, 2944L, 2L, 1L}, SortKeys.fromChangeEvent(event).getValues());
    // JSON string holding the array.
    event.put(SortKeys.SORT_KEYS_KEY, "[1,2,3]");
    assertArrayEquals(new long[] {1L, 2L, 3L}, SortKeys.fromChangeEvent(event).getValues());
  }

  @Test
  public void fromChangeEventReturnsNullForInvalidArray() {
    ObjectNode event = new ObjectMapper().createObjectNode();
    event.putArray(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.fromChangeEvent(event));
    // Other sources' sort_keys hold strings, e.g. MySQL [ts, "mysql-bin.000001", pos].
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1640410924408L).add("mysql-bin.000001").add(4);
    assertNull(SortKeys.fromChangeEvent(event));
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1).addNull();
    assertNull(SortKeys.fromChangeEvent(event));
    event.putObject(SortKeys.SORT_KEYS_KEY).put("a", 1);
    assertNull(SortKeys.fromChangeEvent(event));
  }

  @Test
  public void toShadowValue() {
    ObjectNode event = new ObjectMapper().createObjectNode();
    assertNull(SortKeys.toShadowValue(event));
    event.putNull(SortKeys.SORT_KEYS_KEY);
    assertNull(SortKeys.toShadowValue(event));
    event.putArray(SortKeys.SORT_KEYS_KEY).add(1795651200L).add(46).add(2944).add(2).add(1);
    String stored = SortKeys.toShadowValue(event);
    assertEquals("[1795651200,46,2944,2,1]", stored);
    // The stored text parses back to the same sort_keys.
    assertEquals(0, SortKeys.parse(stored).compareTo(SortKeys.fromChangeEvent(event)));
    event.put(SortKeys.SORT_KEYS_KEY, "[1,2,3]");
    assertEquals("[1,2,3]", SortKeys.toShadowValue(event));
  }

  @Test
  public void comparesValueByValue() {
    // Same LSN: DELETE (0) before INSERT (1).
    assertTrue(compare("[1795651200,33,271,1,0]", "[1795651200,33,271,1,1]") < 0);
    // Bigger LSN wins.
    assertTrue(compare("[1795651200,33,272,1,0]", "[1795651200,33,271,9,1]") > 0);
    assertEquals(0, compare("[1795651200,33,271,1,1]", "[1795651200,33,271,1,1]"));
    // A prefix sorts first.
    assertTrue(compare("[1,2]", "[1,2,0]") < 0);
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
