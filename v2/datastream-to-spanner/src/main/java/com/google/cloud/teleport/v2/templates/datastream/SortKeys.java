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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Datastream {@code sort_keys} of a change event. Datastream doesn't deliver events in order and
 * documents {@code sort_keys} as the field to order a row's events by
 * (https://cloud.google.com/datastream/docs/events-and-streams#ordering).
 *
 * <p>Supports heterogeneous JSON array elements emitted across Datastream sources (for example
 * all-long arrays for SQL Server and Oracle Binary Log Parser, and mixed long/string arrays for
 * Oracle LogMiner, MySQL, and PostgreSQL).
 */
public final class SortKeys implements Comparable<SortKeys> {

  /** Change event key that holds {@code sort_keys} as a JSON array, set by DataStreamIO. */
  public static final String SORT_KEYS_KEY = "_metadata_sort_keys";

  public static final Pair<String, String> SORT_KEYS_SHADOW_INFO =
      Pair.of("sort_keys", "STRING(MAX)");
  public static final Pair<String, String> SORT_KEYS_SHADOW_INFO_PG_DIALECT =
      Pair.of("sort_keys", "character varying(2621440)");

  private static final Logger LOG = LoggerFactory.getLogger(SortKeys.class);

  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

  private final List<Object> values;

  private SortKeys(List<Object> values) {
    this.values = Collections.unmodifiableList(values);
  }

  /**
   * Returns the change event's sort_keys, or null if it has none or they can't be parsed.
   * DataStreamIO sets them as a JSON array; a JSON string holding the array is also accepted.
   */
  @Nullable
  public static SortKeys fromChangeEvent(@Nullable JsonNode changeEvent) {
    if (changeEvent == null) {
      return null;
    }
    JsonNode value = changeEvent.get(SORT_KEYS_KEY);
    if (value == null || value.isNull()) {
      return null;
    }
    return value.isTextual() ? parse(value.asText()) : fromArray(value);
  }

  /**
   * Returns the text to store in the shadow table for the change event's sort_keys, e.g.
   * "[1795651200,46,2944,2,1]" or "[1794463725000,2299408374,\"0xffffff.ffffffff.ffff\",51]", or
   * null if it has no valid non-empty sort_keys.
   */
  @Nullable
  public static String toShadowValue(@Nullable JsonNode changeEvent) {
    if (changeEvent == null) {
      return null;
    }
    JsonNode value = changeEvent.get(SORT_KEYS_KEY);
    if (value == null || value.isNull()) {
      return null;
    }
    if (value.isTextual()) {
      String text = value.asText().trim();
      return parse(text) == null ? null : text;
    }
    return fromArray(value) == null ? null : value.toString();
  }

  /**
   * Parses sort_keys stored as a JSON array of scalar values (numbers, strings, booleans, or
   * nulls); returns null if empty, malformed, or containing non-scalar elements.
   */
  @Nullable
  public static SortKeys parse(@Nullable String json) {
    if (json == null || json.trim().isEmpty()) {
      return null;
    }
    try {
      return fromArray(MAPPER.readTree(json));
    } catch (Exception e) {
      return null;
    }
  }

  /** Returns sort_keys from a JSON array of scalar values; null if empty or invalid. */
  @Nullable
  private static SortKeys fromArray(@Nullable JsonNode array) {
    if (array == null || !array.isArray() || array.isEmpty()) {
      return null;
    }
    List<Object> values = new ArrayList<>(array.size());
    for (int i = 0; i < array.size(); i++) {
      JsonNode element = array.get(i);
      if (element == null || element.isNull()) {
        values.add(null);
      } else if (element.isIntegralNumber() && element.canConvertToLong()) {
        values.add(element.asLong());
      } else if (element.isNumber()) {
        values.add(element.decimalValue());
      } else if (element.isTextual()) {
        values.add(element.asText());
      } else if (element.isBoolean()) {
        values.add(element.booleanValue());
      } else {
        return null;
      }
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

  /** Returns the unmodifiable list of typed sort_keys elements. */
  public List<Object> getValues() {
    return values;
  }

  /**
   * Compares value by value using natural lexicographical ordering ({@link String#compareTo}) for
   * string elements; a shorter prefix sorts first.
   *
   * <p>This is appropriate for all-numeric sources or strings whose lexicographical order matches
   * their logical order. Sources with string sort keys that require custom ordering (for example
   * Oracle LogMiner hex RBA {@code rs_id} values) must use {@link #compareTo(SortKeys, Comparator)}
   * or {@link #compareTo(SortKeys, int, Comparator)}.
   */
  @Override
  public int compareTo(SortKeys other) {
    return compareTo(other, Comparator.naturalOrder());
  }

  /**
   * Compares value by value using {@code stringComparator} when both elements at an index are
   * strings; a shorter prefix sorts first.
   */
  public int compareTo(SortKeys other, Comparator<String> stringComparator) {
    return compareTo(other, /* startIndex= */ 0, stringComparator);
  }

  /**
   * Compares value by value starting from {@code startIndex} (inclusive) using {@code
   * stringComparator} when both elements at an index are strings; a shorter prefix sorts first.
   */
  public int compareTo(SortKeys other, int startIndex, Comparator<String> stringComparator) {
    if (startIndex < 0) {
      throw new IllegalArgumentException("startIndex must be non-negative: " + startIndex);
    }
    int size = Math.min(values.size(), other.values.size());
    for (int i = startIndex; i < size; i++) {
      int result = compareElement(values.get(i), other.values.get(i), i, stringComparator);
      if (result != 0) {
        return result;
      }
    }
    return Integer.compare(values.size(), other.values.size());
  }

  private static int compareElement(
      @Nullable Object a, @Nullable Object b, int index, Comparator<String> stringComparator) {
    if (a == null && b == null) {
      return 0;
    }
    if (a == null) {
      return -1;
    }
    if (b == null) {
      return 1;
    }
    if (a instanceof Long && b instanceof Long) {
      return Long.compare((Long) a, (Long) b);
    }
    if (a instanceof Number && b instanceof Number) {
      return toBigDecimal((Number) a).compareTo(toBigDecimal((Number) b));
    }
    if (a instanceof String && b instanceof String) {
      return stringComparator.compare((String) a, (String) b);
    }
    if (a instanceof Boolean && b instanceof Boolean) {
      return Boolean.compare((Boolean) a, (Boolean) b);
    }
    // Deterministic cross-type fallback to preserve total ordering while surfacing unexpected
    // Datastream sort_keys format drift in logs.
    LOG.warn(
        "Comparing sort_keys elements of different types at index {}: {} vs {}; falling back to"
            + " deterministic type-rank ordering.",
        index,
        a.getClass().getSimpleName(),
        b.getClass().getSimpleName());
    return Integer.compare(typeRank(a), typeRank(b));
  }

  private static boolean elementsEqual(@Nullable Object a, @Nullable Object b) {
    if (a == b) {
      return true;
    }
    if (a == null || b == null) {
      return false;
    }
    if (a instanceof Long && b instanceof Long) {
      return a.equals(b);
    }
    if (a instanceof Number && b instanceof Number) {
      return toBigDecimal((Number) a).compareTo(toBigDecimal((Number) b)) == 0;
    }
    return a.getClass().equals(b.getClass()) && Objects.equals(a, b);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof SortKeys)) {
      return false;
    }
    SortKeys other = (SortKeys) o;
    if (values.size() != other.values.size()) {
      return false;
    }
    for (int i = 0; i < values.size(); i++) {
      if (!elementsEqual(values.get(i), other.values.get(i))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    int hash = 1;
    for (Object value : values) {
      int elementHash;
      if (value == null) {
        elementHash = 0;
      } else if (value instanceof Number) {
        BigDecimal normalized = toBigDecimal((Number) value).stripTrailingZeros();
        elementHash = normalized.compareTo(BigDecimal.ZERO) == 0 ? 0 : normalized.hashCode();
      } else {
        elementHash = value.hashCode();
      }
      hash = 31 * hash + elementHash;
    }
    return hash;
  }

  private static BigDecimal toBigDecimal(Number number) {
    if (number instanceof BigDecimal) {
      return (BigDecimal) number;
    }
    if (number instanceof Long) {
      return BigDecimal.valueOf((Long) number);
    }
    return new BigDecimal(number.toString());
  }

  private static int typeRank(Object value) {
    if (value instanceof Boolean) {
      return 1;
    }
    if (value instanceof Number) {
      return 2;
    }
    return 3;
  }

  @Override
  public String toString() {
    return values.toString();
  }
}
