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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import javax.annotation.Nullable;

/**
 * Queries returned by {@link
 * com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter#getPhysicalPartitionBoundaryQuery}
 * to plan physical partition boundaries for a table.
 *
 * <p>Instances are ephemeral — constructed and executed within the split-planning DoFn rather than
 * serialized across Beam {@code PCollection}s — so this class is intentionally not {@link
 * java.io.Serializable}.
 */
@AutoValue
public abstract class BoundaryQuery {

  /**
   * Parameterized SQL query returning the table's ordered physical partition boundary points.
   *
   * <p>The query must return at least one row with two columns:
   *
   * <ol>
   *   <li>Column 1 ({@code String}, nullable): a physical row-address boundary point, or {@code
   *       NULL} when no interior split points exist (for example, a single-partition or empty
   *       table). Non-null boundary points must be distinct and ordered as the source database
   *       compares physical addresses; partition {@code i} covers {@code [boundary(i-1),
   *       boundary(i))}, with open ends for the first and last partition.
   *   <li>Column 2 ({@code long} / numeric, nullable): the table's total allocated storage bytes in
   *       the layout, identical on every row (used to size partitions according to {@link
   *       com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget#partitionBytes(long)}).
   *       {@code NULL} or {@code <= 0} indicates the layout shows no storage for the table.
   * </ol>
   */
  public abstract String sql();

  /**
   * Ordered static positional ({@code ?}) bind values for {@link #sql()}. Backed by {@link
   * ImmutableList}, so {@code null} elements are not permitted; empty when {@link #sql()} has no
   * parameters.
   */
  public abstract ImmutableList<Object> bindValues();

  /**
   * Optional zero-parameter SQL query returning at least one row if the table has any rows and zero
   * rows otherwise. Executed only when {@link #sql()} reports no allocated storage (total bytes
   * {@code NULL} or {@code <= 0}), so that a table containing data is not silently read as a single
   * partition by mistake (for example, if the layout query matched the wrong object). When {@code
   * null}, no empty-table verification probe is run.
   */
  @Nullable
  public abstract String nonEmptyProbeSql();

  /** Creates a boundary query with SQL only (no static bind values or non-empty probe). */
  public static BoundaryQuery ofSql(String sql) {
    return create(sql, ImmutableList.of(), null);
  }

  /**
   * Creates a boundary query with SQL, optional ordered bind values ({@code null} is treated as
   * empty), and an optional non-empty probe.
   */
  public static BoundaryQuery create(
      String sql, @Nullable ImmutableList<Object> bindValues, @Nullable String nonEmptyProbeSql) {
    return new AutoValue_BoundaryQuery(
        sql, bindValues == null ? ImmutableList.of() : bindValues, nonEmptyProbeSql);
  }
}
