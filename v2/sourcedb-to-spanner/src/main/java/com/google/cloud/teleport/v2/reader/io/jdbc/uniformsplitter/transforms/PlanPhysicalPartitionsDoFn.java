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

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.DataSourceProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plans the physical partitions of a table from its storage layout and emits one {@link Range} per
 * partition.
 *
 * <p>The dialect adapter supplies the layout query ({@link
 * UniformSplitterDBAdapter#getPhysicalPartitionBoundaryQuery}); this DoFn executes it. Boundary
 * points are streamed so only the previous boundary is held in memory, supporting tables with
 * hundreds of thousands of partitions. Partitions are emitted as {@code [null, b1), [b1, b2), ...,
 * [bn, null)}, so every row belongs to exactly one partition, including rows inserted after
 * planning.
 *
 * <p>Uncaught exceptions thrown during planning (including {@link SQLException}s) propagate to Beam
 * for standard work-item retry, matching {@link RangeBoundaryDoFn}. If the layout reports no
 * storage and {@link BoundaryQuery#nonEmptyProbeSql()} detects rows in the table, planning throws
 * {@link IllegalStateException} rather than reading the table as a single partition by mistake.
 */
final class PlanPhysicalPartitionsDoFn extends DoFn<TableIdentifier, Range>
    implements Serializable {

  private static final Logger logger = LoggerFactory.getLogger(PlanPhysicalPartitionsDoFn.class);

  /** Rows fetched per round trip while streaming boundary points. */
  @VisibleForTesting static final int FETCH_SIZE = 10_000;

  private final DataSourceProvider dataSourceProvider;
  private final UniformSplitterDBAdapter dbAdapter;
  private final ImmutableMap<TableIdentifier, TableSplitSpecification> specifications;

  private final Counter tablesPlanned =
      Metrics.counter(PlanPhysicalPartitionsDoFn.class, "physical_partition_tables_planned");
  private final Counter partitionsPlanned =
      Metrics.counter(PlanPhysicalPartitionsDoFn.class, "physical_partitions_planned");
  // Incremented right before rethrowing, so this appears in Beam attempted metrics.
  private final Counter planningErrors =
      Metrics.counter(PlanPhysicalPartitionsDoFn.class, "physical_partition_planning_errors");

  private transient DataSourceManager dataSourceManager;

  PlanPhysicalPartitionsDoFn(
      DataSourceProvider dataSourceProvider,
      UniformSplitterDBAdapter dbAdapter,
      ImmutableList<TableSplitSpecification> tableSplitSpecifications) {
    this.dataSourceProvider =
        Preconditions.checkNotNull(dataSourceProvider, "dataSourceProvider cannot be null");
    this.dbAdapter = Preconditions.checkNotNull(dbAdapter, "dbAdapter cannot be null");
    Preconditions.checkNotNull(tableSplitSpecifications, "tableSplitSpecifications cannot be null");
    this.specifications =
        tableSplitSpecifications.stream()
            .peek(
                spec -> {
                  Preconditions.checkArgument(
                      spec.partitionStrategy() == PartitionStrategy.PHYSICAL_PARTITION
                          && spec.partitionMetadata() instanceof PhysicalPartitionMetadata,
                      "Table %s does not use PHYSICAL_PARTITION with PhysicalPartitionMetadata:"
                          + " strategy=%s, metadata=%s",
                      spec.tableIdentifier(),
                      spec.partitionStrategy(),
                      spec.partitionMetadata());
                  // Fail fast at pipeline construction time if the dialect does not support
                  // physical partition boundary queries for this specification.
                  Preconditions.checkNotNull(
                      dbAdapter.getPhysicalPartitionBoundaryQuery(spec),
                      "getPhysicalPartitionBoundaryQuery returned null for table %s",
                      spec.tableIdentifier());
                })
            .collect(
                ImmutableMap.toImmutableMap(
                    TableSplitSpecification::tableIdentifier, spec -> spec));
  }

  @StartBundle
  public void startBundle() {
    this.dataSourceManager =
        DataSourceManagerImpl.builder().setDataSourceProvider(dataSourceProvider).build();
  }

  @FinishBundle
  public void finishBundle() {
    closeDataSourceManager();
  }

  @Teardown
  public void tearDown() {
    closeDataSourceManager();
  }

  private void closeDataSourceManager() {
    if (dataSourceManager != null) {
      dataSourceManager.closeAll();
      dataSourceManager = null;
    }
  }

  @ProcessElement
  public void processElement(@Element TableIdentifier tableIdentifier, OutputReceiver<Range> out)
      throws SQLException {
    TableSplitSpecification spec = specifications.get(tableIdentifier);
    Preconditions.checkState(
        spec != null, "Got unknown table %s for physical partition planning", tableIdentifier);
    PhysicalPartitionMetadata metadata =
        (PhysicalPartitionMetadata)
            Preconditions.checkNotNull(
                spec.partitionMetadata(),
                "PhysicalPartitionMetadata missing for table %s",
                tableIdentifier);
    BoundaryQuery query = dbAdapter.getPhysicalPartitionBoundaryQuery(spec);
    DataSource dataSource = dataSourceManager.getDatasource(tableIdentifier.dataSourceId());
    long startMillis = System.currentTimeMillis();
    try (Connection connection = dataSource.getConnection()) {
      long partitions = planPartitions(connection, tableIdentifier, query, out::output);
      tablesPlanned.inc();
      partitionsPlanned.inc(partitions);
      if (partitions > metadata.target().maxPartitions()) {
        logger.warn(
            "RWUPT - planned {} physical partitions for table {}, exceeding cap of {}.",
            partitions,
            tableIdentifier,
            metadata.target().maxPartitions());
      }
      logger.info(
          "RWUPT - planned {} physical partitions for table {} in {} ms.",
          partitions,
          tableIdentifier,
          System.currentTimeMillis() - startMillis);
    } catch (SQLException e) {
      planningErrors.inc();
      logger.error(
          "RWUPT - error planning physical partitions for table {}. Query: {}, Probe: {},"
              + " sqlState: {}, errorCode: {}",
          tableIdentifier,
          query.sql(),
          query.nonEmptyProbeSql(),
          e.getSQLState(),
          e.getErrorCode(),
          e);
      throw e;
    } catch (IllegalStateException e) {
      planningErrors.inc();
      logger.error(
          "RWUPT - invalid physical partition layout for table {}. Query: {}, Probe: {}",
          tableIdentifier,
          query.sql(),
          query.nonEmptyProbeSql(),
          e);
      throw e;
    }
  }

  /** Receives planned physical partition ranges. */
  @VisibleForTesting
  interface PartitionReceiver {
    void accept(Range partition);
  }

  /**
   * Runs the boundary query and streams the table's physical partitions.
   *
   * @return number of partitions emitted.
   */
  @VisibleForTesting
  static long planPartitions(
      Connection connection,
      TableIdentifier tableIdentifier,
      BoundaryQuery query,
      PartitionReceiver receiver)
      throws SQLException {
    long index = 0;
    @Nullable String start = null;
    @Nullable Long totalBytes = null;
    boolean originalAutoCommit = connection.getAutoCommit();
    if (originalAutoCommit) {
      // Disable auto-commit so JDBC drivers such as PostgreSQL honor setFetchSize for cursor
      // streaming instead of buffering the entire ResultSet in memory.
      connection.setAutoCommit(false);
    }
    try {
      try (PreparedStatement statement =
          connection.prepareStatement(
              query.sql(), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
        statement.setFetchSize(FETCH_SIZE);
        for (int i = 0; i < query.bindValues().size(); i++) {
          statement.setObject(i + 1, query.bindValues().get(i));
        }
        try (ResultSet resultSet = statement.executeQuery()) {
          while (resultSet.next()) {
            if (totalBytes == null) {
              long total = resultSet.getLong(2);
              totalBytes = resultSet.wasNull() ? 0L : total;
            }
            String splitPoint = resultSet.getString(1);
            if (splitPoint == null || splitPoint.equals(start)) {
              continue;
            }
            Preconditions.checkState(
                totalBytes > 0,
                "Layout of table %s returned split points but no storage size",
                tableIdentifier);
            receiver.accept(
                Range.forPhysicalPartition(tableIdentifier, start, splitPoint, index++));
            start = splitPoint;
          }
        }
      }
      if ((totalBytes == null || totalBytes <= 0) && query.nonEmptyProbeSql() != null) {
        checkTableIsEmpty(connection, tableIdentifier, query.nonEmptyProbeSql());
      }
      receiver.accept(Range.forPhysicalPartition(tableIdentifier, start, null, index++));
      return index;
    } finally {
      if (originalAutoCommit) {
        try {
          connection.setAutoCommit(true);
        } catch (SQLException e) {
          logger.warn(
              "RWUPT - failed to restore auto-commit on connection for table {}",
              tableIdentifier,
              e);
        }
      }
    }
  }

  /**
   * When the layout shows no storage for the table, verify the table has no rows so a non-empty
   * table is never silently read as a single partition by mistake.
   */
  private static void checkTableIsEmpty(
      Connection connection, TableIdentifier tableIdentifier, String nonEmptyProbeSql)
      throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(nonEmptyProbeSql)) {
      statement.setMaxRows(1);
      try (ResultSet resultSet = statement.executeQuery()) {
        if (resultSet.next()) {
          throw new IllegalStateException(
              String.format(
                  "The layout of table %s shows no storage, but the table has rows. Not reading it"
                      + " as a single partition.",
                  tableIdentifier));
        }
      }
    }
  }
}
