/*
 * Copyright (C) 2021 Google LLC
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

import java.util.Comparator;
import javax.annotation.Nullable;

/**
 * Abstract class that will be the super class of classes that will contain event sequence
 * information for all databases.
 */
public abstract class ChangeEventSequence implements Comparable<ChangeEventSequence> {

  private final String sourceDatabaseType;

  // Datastream sort_keys of the event, or null if the event or shadow table row has none.
  @Nullable private final SortKeys sortKeys;

  protected ChangeEventSequence(String sourceDatabaseType) {
    this(sourceDatabaseType, null);
  }

  protected ChangeEventSequence(String sourceDatabaseType, @Nullable SortKeys sortKeys) {
    this.sourceDatabaseType = sourceDatabaseType;
    this.sortKeys = sortKeys;
  }

  @Nullable
  public SortKeys getSortKeys() {
    return sortKeys;
  }

  /**
   * Returns the order by Datastream sort_keys when both sequences have them, or null otherwise (for
   * example a shadow table row written before sort_keys were stored), in which case the
   * source-specific order applies.
   *
   * <p>String elements are compared using natural lexicographical order ({@link String#compareTo}).
   * Sources with string sort keys requiring custom ordering (for example Oracle LogMiner hex RBA
   * {@code rs_id} values) must use {@link #compareSortKeys(ChangeEventSequence, Comparator)} or
   * {@link #compareSortKeysFromIndex(ChangeEventSequence, int, Comparator)}.
   */
  @Nullable
  protected Integer compareSortKeys(ChangeEventSequence other) {
    if (sortKeys == null || other.getSortKeys() == null) {
      return null;
    }
    return sortKeys.compareTo(other.getSortKeys());
  }

  /**
   * Same as {@link #compareSortKeys(ChangeEventSequence)}, using {@code stringComparator} when both
   * elements at an index are strings (for example Oracle LogMiner hex {@code rs_id} values).
   */
  @Nullable
  protected Integer compareSortKeys(
      ChangeEventSequence other, Comparator<String> stringComparator) {
    return compareSortKeysFromIndex(other, /* startIndex= */ 0, stringComparator);
  }

  /**
   * Compares Datastream {@code sort_keys} starting from {@code startIndex} (inclusive) when both
   * sequences have {@code sort_keys} with at least {@code startIndex + 1} elements, or returns null
   * otherwise so the caller can fall back to source-specific fields.
   */
  @Nullable
  protected Integer compareSortKeysFromIndex(
      ChangeEventSequence other, int startIndex, Comparator<String> stringComparator) {
    if (sortKeys == null
        || other.getSortKeys() == null
        || sortKeys.getValues().size() <= startIndex
        || other.getSortKeys().getValues().size() <= startIndex) {
      return null;
    }
    return sortKeys.compareTo(other.getSortKeys(), startIndex, stringComparator);
  }
}
