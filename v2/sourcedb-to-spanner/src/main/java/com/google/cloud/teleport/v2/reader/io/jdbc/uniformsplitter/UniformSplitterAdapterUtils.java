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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import javax.annotation.Nullable;

/**
 * Shared validation and primary-key parameter-binding helpers for dialect implementations of {@link
 * UniformSplitterDBAdapter}.
 */
public final class UniformSplitterAdapterUtils {

  private UniformSplitterAdapterUtils() {}

  private static void requirePrimaryKeyStrategy(
      UniformSplitterDBAdapter dbAdapter, TableSplitSpecification tableSplitSpecification) {
    if (!tableSplitSpecification.isPrimaryKeyPartitioning()) {
      throw new UnsupportedOperationException(
          "Partition strategy "
              + tableSplitSpecification.partitionStrategy()
              + " is not supported by "
              + dbAdapter.getClass().getSimpleName()
              + " for table "
              + tableSplitSpecification.tableIdentifier());
    }
  }

  /**
   * Validates that {@code tableSplitSpecification} uses {@link PartitionStrategy#PRIMARY_KEY} (and
   * that {@code range}, if provided, is not a physical partition range) and returns its partition
   * column names.
   */
  public static ImmutableList<String> getPrimaryKeyPartitionColumns(
      UniformSplitterDBAdapter dbAdapter,
      TableSplitSpecification tableSplitSpecification,
      @Nullable Range range) {
    requirePrimaryKeyStrategy(dbAdapter, tableSplitSpecification);
    if (range != null) {
      Preconditions.checkArgument(
          !range.isPhysicalPartition(),
          "Got physical partition range %s for primary-key table %s",
          range,
          tableSplitSpecification.tableIdentifier());
    }
    return tableSplitSpecification.partitionColumns().stream()
        .map(PartitionColumn::columnName)
        .collect(ImmutableList.toImmutableList());
  }

  /**
   * Validates that {@code tableSplitSpecification} uses {@link PartitionStrategy#PRIMARY_KEY} and
   * that {@code range} is not a physical partition, then binds the 5 prepared-statement parameters
   * per partition column (converting boundary values via {@link
   * UniformSplitterDBAdapter#toQueryParameter}).
   */
  public static void setPrimaryKeyRangeParameters(
      UniformSplitterDBAdapter dbAdapter,
      TableSplitSpecification tableSplitSpecification,
      Range range,
      PreparedStatement preparedStatement)
      throws SQLException {
    requirePrimaryKeyStrategy(dbAdapter, tableSplitSpecification);
    Preconditions.checkArgument(
        !range.isPhysicalPartition(),
        "Got physical partition range %s for primary-key table %s",
        range,
        tableSplitSpecification.tableIdentifier());
    ImmutableList<PartitionColumn> partitionColumns = tableSplitSpecification.partitionColumns();
    long rangeColumns = range.height() + 1;
    long extraColumns = partitionColumns.size() - rangeColumns;
    Preconditions.checkArgument(
        extraColumns >= 0,
        "Range depth (%s) exceeds partition column count (%s) for table %s",
        rangeColumns,
        partitionColumns.size(),
        tableSplitSpecification.tableIdentifier());
    int parameterIdx = 1;
    Range current = range;
    for (long i = 0; i < rangeColumns; i++) {
      PartitionColumn pc = partitionColumns.get((int) i);
      Object start = dbAdapter.toQueryParameter(current.start(), pc);
      Object end = dbAdapter.toQueryParameter(current.end(), pc);
      preparedStatement.setObject(parameterIdx++, true /* include column */);
      preparedStatement.setObject(parameterIdx++, start);
      preparedStatement.setObject(parameterIdx++, end);
      preparedStatement.setObject(parameterIdx++, current.isLast());
      preparedStatement.setObject(parameterIdx++, end);
      current = current.childRange();
    }
    for (long i = 0; i < extraColumns; i++) {
      preparedStatement.setObject(parameterIdx++, false /* include column */);
      preparedStatement.setObject(parameterIdx++, null);
      preparedStatement.setObject(parameterIdx++, null);
      preparedStatement.setObject(parameterIdx++, false);
      preparedStatement.setObject(parameterIdx++, null);
    }
  }
}
