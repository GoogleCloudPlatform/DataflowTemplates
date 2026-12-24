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
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.transforms.MultiTableReadAll.QueryProvider;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.util.Collections;
import java.util.Map;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of {@link QueryProvider} that resolves the SQL read query for any {@link Range}.
 *
 * <p>{@link PartitionStrategy#PRIMARY_KEY} read queries are precomputed once at build time into
 * {@link #queryMap()}. Strategies whose read SQL depends on individual range bounds (such as {@link
 * PartitionStrategy#PHYSICAL_PARTITION}) are validated at build time and resolved per range via
 * {@link UniformSplitterDBAdapter#getReadQuery(TableSplitSpecification, Range)}.
 */
@AutoValue
public abstract class QueryProviderImpl implements QueryProvider<Range> {
  private static final Logger logger = LoggerFactory.getLogger(QueryProviderImpl.class);

  abstract ImmutableMap<TableIdentifier, String> queryMap();

  abstract ImmutableMap<TableIdentifier, TableSplitSpecification> dynamicSpecMap();

  @Nullable
  abstract UniformSplitterDBAdapter dbAdapter();

  @Override
  public String getQuery(Range element) throws Exception {
    TableIdentifier tableIdentifier = element.tableIdentifier();
    String precomputedQuery = queryMap().get(tableIdentifier);
    if (precomputedQuery != null) {
      return precomputedQuery;
    }
    TableSplitSpecification dynamicSpec = dynamicSpecMap().get(tableIdentifier);
    if (dynamicSpec != null) {
      return Preconditions.checkNotNull(
              dbAdapter(), "dbAdapter must be set for dynamic table %s", tableIdentifier)
          .getReadQuery(dynamicSpec, element);
    }
    logger.error(
        "Got Range {} for unknown tableIdentifier. Known Identifiers are {}",
        element,
        Sets.union(queryMap().keySet(), dynamicSpecMap().keySet()));
    throw new RuntimeException("Invalid Range");
  }

  @Override
  public String toString() {
    if (dynamicSpecMap().isEmpty()) {
      return "QueryProviderImpl{queryMap=" + queryMap() + "}";
    }
    ImmutableMap<TableIdentifier, PartitionStrategy> dynamicStrategies =
        dynamicSpecMap().entrySet().stream()
            .collect(
                ImmutableMap.toImmutableMap(
                    Map.Entry::getKey, e -> e.getValue().partitionStrategy()));
    return "QueryProviderImpl{queryMap="
        + queryMap()
        + ", dynamicTables="
        + dynamicStrategies
        + "}";
  }

  public static Builder builder() {
    return new AutoValue_QueryProviderImpl.Builder();
  }

  @AutoValue.Builder
  public abstract static class Builder {
    private boolean specificationsSet;

    public abstract ImmutableMap.Builder<TableIdentifier, String> queryMapBuilder();

    abstract ImmutableMap.Builder<TableIdentifier, TableSplitSpecification> dynamicSpecMapBuilder();

    abstract Builder setDbAdapter(@Nullable UniformSplitterDBAdapter value);

    /**
     * Registers all table split specifications for this provider. Must be called at most once per
     * builder.
     *
     * <p>{@link PartitionStrategy#PRIMARY_KEY} read queries are precomputed eagerly into {@link
     * #queryMap()}; non-primary-key strategies are validated against {@code dbAdapter} here and
     * resolved per range at read time.
     */
    public Builder setTableSplitSpecifications(
        Iterable<TableSplitSpecification> tableSplitSpecifications,
        UniformSplitterDBAdapter dbAdapter) {
      Preconditions.checkState(
          !specificationsSet, "setTableSplitSpecifications can only be called once");
      Preconditions.checkNotNull(dbAdapter, "dbAdapter cannot be null");
      specificationsSet = true;
      boolean hasDynamicSpecs = false;
      for (TableSplitSpecification tableSplitSpecification : tableSplitSpecifications) {
        if (tableSplitSpecification.isPrimaryKeyPartitioning()) {
          String query = dbAdapter.getReadQuery(tableSplitSpecification, null);
          queryMapBuilder().put(tableSplitSpecification.tableIdentifier(), query);
        } else {
          Range validationProbe =
              tableSplitSpecification.partitionStrategy() == PartitionStrategy.PHYSICAL_PARTITION
                  ? Range.forPhysicalPartition(
                      tableSplitSpecification.tableIdentifier(), null, null, 0)
                  : null;
          // Fail fast at pipeline construction time if the dialect does not support this strategy.
          dbAdapter.getReadQuery(tableSplitSpecification, validationProbe);
          dynamicSpecMapBuilder()
              .put(tableSplitSpecification.tableIdentifier(), tableSplitSpecification);
          hasDynamicSpecs = true;
        }
      }
      if (hasDynamicSpecs) {
        setDbAdapter(dbAdapter);
      }
      return this;
    }

    abstract QueryProviderImpl autoBuild();

    public QueryProviderImpl build() {
      QueryProviderImpl provider = autoBuild();
      Preconditions.checkState(
          provider.dynamicSpecMap().isEmpty() || provider.dbAdapter() != null,
          "dbAdapter must be set when dynamic table split specifications are present");
      Preconditions.checkState(
          Collections.disjoint(provider.queryMap().keySet(), provider.dynamicSpecMap().keySet()),
          "Duplicate table identifiers across precomputed and dynamic specifications");
      return provider;
    }
  }
}
