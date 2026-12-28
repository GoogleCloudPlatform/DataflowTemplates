/*
 * Copyright (C) 2024 Google LLC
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

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.PreparedStatement;
import org.apache.beam.sdk.io.jdbc.JdbcIO.PreparedStatementSetter;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implement {@link PreparedStatementSetter} to set {@link PreparedStatement} parameters for getting
 * a count of, and reading a {@link Range}, delegating strategy-specific parameter binding to {@link
 * UniformSplitterDBAdapter#setRangeQueryParameters}.
 */
public class RangePreparedStatementSetter implements PreparedStatementSetter<Range> {

  private final ImmutableMap<TableIdentifier, TableSplitSpecification> tableSplitSpecificationMap;
  private final UniformSplitterDBAdapter dbAdapter;
  private static final Logger logger = LoggerFactory.getLogger(PreparedStatementSetter.class);

  /**
   * Construct {@link RangePreparedStatementSetter}.
   *
   * @param tableSplitSpecifications list of table split specifications.
   * @param dbAdapter dialect adapter that binds range query parameters for each partition strategy.
   */
  public RangePreparedStatementSetter(
      ImmutableList<TableSplitSpecification> tableSplitSpecifications,
      UniformSplitterDBAdapter dbAdapter) {
    this.dbAdapter = dbAdapter;
    this.tableSplitSpecificationMap =
        tableSplitSpecifications.stream()
            .collect(
                ImmutableMap.toImmutableMap(
                    TableSplitSpecification::tableIdentifier, specification -> specification));
  }

  @Override
  public void setParameters(
      Range element, @UnknownKeyFor @NonNull @Initialized PreparedStatement preparedStatement)
      throws @UnknownKeyFor @NonNull @Initialized Exception {
    Preconditions.checkNotNull(element, "Range element cannot be null");
    TableSplitSpecification spec = tableSplitSpecificationMap.get(element.tableIdentifier());
    if (spec == null) {
      logger.error(
          "Got Range {} for unknown tableIdentifier. Known Identifiers are {}",
          element,
          tableSplitSpecificationMap.keySet());
      throw new RuntimeException("Invalid Range");
    }
    dbAdapter.setRangeQueryParameters(spec, element, preparedStatement);
  }
}
