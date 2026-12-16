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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalchunk;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;

/**
 * Queries that the shared reader code runs to plan the physical chunks of one table. Supplied by
 * the dialect adapter.
 */
@AutoValue
public abstract class PhysicalChunkBoundaryQuery {

  /**
   * Query returning the table's split points. It must return at least one row, with two columns:
   *
   * <ol>
   *   <li>A split point (a physical row address as a string), or NULL. Non-null split points must
   *       be distinct and come in the order the database compares addresses in. Chunk {@code i}
   *       covers addresses in {@code [split(i-1), split(i))}, with open ends for the first and last
   *       chunk, so every row belongs to exactly one chunk.
   *   <li>The table's total allocated bytes in the layout, the same on every row. NULL or 0 means
   *       the layout shows no storage for the table.
   * </ol>
   */
  public abstract String sql();

  /** Values bound to the parameters of {@link #sql()}, in order. */
  public abstract ImmutableList<Object> bindValues();

  /**
   * Query returning a row if the table has any rows, and no rows otherwise. Runs only when the
   * layout shows no storage, so that a table with data is never read as a single chunk by mistake
   * (for example if the layout was read for the wrong table).
   */
  public abstract String nonEmptyProbeSql();

  public static PhysicalChunkBoundaryQuery create(
      String sql, ImmutableList<Object> bindValues, String nonEmptyProbeSql) {
    return new AutoValue_PhysicalChunkBoundaryQuery(sql, bindValues, nonEmptyProbeSql);
  }
}
