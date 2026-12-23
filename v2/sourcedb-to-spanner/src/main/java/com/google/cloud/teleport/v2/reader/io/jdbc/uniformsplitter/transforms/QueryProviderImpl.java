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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.transforms;

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.transforms.MultiTableReadAll.QueryProvider;
import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of {@link QueryProvider} that resolves the SQL read query for any {@link Range}
 * via {@link UniformSplitterDBAdapter#getReadQuery(TableSplitSpecification, Range)}.
 *
 * <p>This allows {@link MultiTableReadFn} to dynamically look up the correct query for any table
 * and partition strategy during the data extraction phase.
 */
@AutoValue
public abstract class QueryProviderImpl implements QueryProvider<Range> {
  private static final Logger logger = LoggerFactory.getLogger(QueryProviderImpl.class);

  abstract ImmutableMap<TableIdentifier, TableSplitSpecification> tableSplitSpecificationMap();

  abstract UniformSplitterDBAdapter dbAdapter();

  @Override
  public String getQuery(Range element) throws Exception {
    TableSplitSpecification spec = tableSplitSpecificationMap().get(element.tableIdentifier());
    if (spec == null) {
      logger.error(
          "Got Range {} for unknown tableIdentifier. Known Identifiers are {}",
          element,
          tableSplitSpecificationMap().keySet());
      throw new RuntimeException("Invalid Range");
    }
    return dbAdapter().getReadQuery(spec, element);
  }

  public static Builder builder() {
    return new AutoValue_QueryProviderImpl.Builder();
  }

  @AutoValue.Builder
  public abstract static class Builder {
    public abstract ImmutableMap.Builder<TableIdentifier, TableSplitSpecification>
        tableSplitSpecificationMapBuilder();

    public abstract Builder setDbAdapter(UniformSplitterDBAdapter value);

    public Builder setTableSplitSpecifications(
        Iterable<TableSplitSpecification> tableSplitSpecifications,
        UniformSplitterDBAdapter dbAdapter) {
      setDbAdapter(dbAdapter);
      for (TableSplitSpecification tableSplitSpecification : tableSplitSpecifications) {
        tableSplitSpecificationMapBuilder()
            .put(tableSplitSpecification.tableIdentifier(), tableSplitSpecification);
      }
      return this;
    }

    public abstract QueryProviderImpl build();
  }
}
