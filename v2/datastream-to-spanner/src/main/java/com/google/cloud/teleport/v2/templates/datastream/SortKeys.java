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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import java.util.Arrays;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Datastream {@code sort_keys} of a change event. Datastream doesn't deliver events in order and
 * documents {@code sort_keys} as the field to order a row's events by
 * (https://cloud.google.com/datastream/docs/events-and-streams#ordering). For SQL Server they are
 * [database creation time, LSN high, LSN mid, LSN low, DELETE ? 0 : 1].
 */
public final class SortKeys implements Comparable<SortKeys> {

  /** Change event key that holds {@code sort_keys} as a JSON array, set by DataStreamIO. */
  public static final String SORT_KEYS_KEY = "_metadata_sort_keys";

  public static final Pair<String, String> SORT_KEYS_SHADOW_INFO =
      Pair.of("sort_keys", "STRING(MAX)");
  public static final Pair<String, String> SORT_KEYS_SHADOW_INFO_PG_DIALECT =
      Pair.of("sort_keys", "character varying(2621440)");

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final long[] values;

  private SortKeys(long[] values) {
    this.values = values;
  }

  /**
   * Returns the change event's sort_keys, or null if it has none or they can't be parsed.
   * DataStreamIO sets them as a JSON array; a JSON string holding the array is also accepted.
   */
  @Nullable
  public static SortKeys fromChangeEvent(JsonNode changeEvent) {
    JsonNode value = changeEvent.get(SORT_KEYS_KEY);
    if (value == null || value.isNull()) {
      return null;
    }
    return value.isTextual() ? parse(value.asText()) : fromArray(value);
  }

  /**
   * Returns the text to store in the shadow table for the change event's sort_keys, e.g.
   * "[1795651200,46,2944,2,1]", or null if it has none.
   */
  @Nullable
  public static String toShadowValue(JsonNode changeEvent) {
    JsonNode value = changeEvent.get(SORT_KEYS_KEY);
    if (value == null || value.isNull()) {
      return null;
    }
    return value.isTextual() ? value.asText() : value.toString();
  }

  /**
   * Parses sort_keys stored as a JSON array of integers, e.g. "[1795651200,46,2944,2,1]"; returns
   * null if empty or not all integers.
   */
  @Nullable
  public static SortKeys parse(@Nullable String json) {
    if (json == null || json.isEmpty()) {
      return null;
    }
    try {
      return fromArray(MAPPER.readTree(json));
    } catch (Exception e) {
      return null;
    }
  }

  /** Returns sort_keys from a JSON array of integers; null if empty or not all integers. */
  @Nullable
  private static SortKeys fromArray(@Nullable JsonNode array) {
    if (array == null || !array.isArray() || array.isEmpty()) {
      return null;
    }
    long[] values = new long[array.size()];
    for (int i = 0; i < values.length; i++) {
      JsonNode element = array.get(i);
      if (!element.canConvertToExactIntegral() || !element.canConvertToLong()) {
        return null;
      }
      values[i] = element.asLong();
    }
    return new SortKeys(values);
  }

  /** Returns true if {@code shadowTable} in {@code shadowDdl} has {@code column}. */
  public static boolean shadowTableHasColumn(
      @Nullable Ddl shadowDdl, @Nullable String shadowTable, @Nullable String column) {
    if (shadowDdl == null || shadowTable == null || column == null) {
      return false;
    }
    Table table = shadowDdl.table(shadowTable);
    return table != null && table.column(column) != null;
  }

  long[] getValues() {
    return values.clone();
  }

  /** Compares value by value; a prefix sorts first. */
  @Override
  public int compareTo(SortKeys other) {
    int size = Math.min(values.length, other.values.length);
    for (int i = 0; i < size; i++) {
      int result = Long.compare(values[i], other.values[i]);
      if (result != 0) {
        return result;
      }
    }
    return Integer.compare(values.length, other.values.length);
  }

  @Override
  public String toString() {
    return Arrays.toString(values);
  }
}
