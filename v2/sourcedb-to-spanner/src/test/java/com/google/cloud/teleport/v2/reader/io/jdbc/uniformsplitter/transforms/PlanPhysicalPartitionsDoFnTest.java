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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.DataSourceProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.DataSourceProviderImpl;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.MySqlVersion;
import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.InOrder;
import org.mockito.Mockito;

/** Unit tests for {@link PlanPhysicalPartitionsDoFn}. */
@RunWith(JUnit4.class)
public class PlanPhysicalPartitionsDoFnTest {

  private static final TableIdentifier TABLE =
      TableIdentifier.builder().setDataSourceId("ds").setTableName("T").build();

  /** Probe queries for an empty and a non-empty table, in Derby. */
  private static final String EMPTY_PROBE = "SELECT 1 FROM SYSIBM.SYSDUMMY1 WHERE 1 = 0";

  private static final String NON_EMPTY_PROBE = "SELECT 1 FROM SYSIBM.SYSDUMMY1";

  private static TableSplitSpecification physicalSpec(long maxPartitions) {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("APP").setTableName("T").build();
    PhysicalPartitionTarget target =
        PhysicalPartitionTarget.builder()
            .setMinPartitionBytes(1024L * 1024L)
            .setTargetPartitionBytes(32L * 1024L * 1024L)
            .setMaxPartitionBytes(256L * 1024L * 1024L)
            .setMaxPartitions(maxPartitions)
            .build();
    return TableSplitSpecification.builder()
        .setTableIdentifier(TABLE)
        .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
        .setPartitionMetadata(PhysicalPartitionMetadata.create(table, target))
        .build();
  }

  @Test
  public void testPlanPartitions_streamsContiguousPartitions() throws SQLException {
    List<Range> partitions =
        plan(
            "SELECT * FROM (VALUES ('B', 300), ('D', 300), ('F', 300)) AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(partitions)
        .containsExactly(
            Range.forPhysicalPartition(TABLE, null, "B", 0),
            Range.forPhysicalPartition(TABLE, "B", "D", 1),
            Range.forPhysicalPartition(TABLE, "D", "F", 2),
            Range.forPhysicalPartition(TABLE, "F", null, 3))
        .inOrder();
  }

  @Test
  public void testPlanPartitions_bindsValues() throws SQLException {
    List<Range> partitions = new ArrayList<>();
    try (Connection connection = TransformTestUtils.getConnection()) {
      PlanPhysicalPartitionsDoFn.planPartitions(
          connection,
          TABLE,
          BoundaryQuery.create(
              "SELECT * FROM (VALUES ('B', 300), ('D', 300)) AS V(SPLIT, TOTAL)"
                  + " WHERE SPLIT > CAST(? AS VARCHAR(10)) AND TOTAL = ?",
              ImmutableList.of("A", 300),
              EMPTY_PROBE),
          partitions::add);
    }

    assertThat(partitions).hasSize(3);
  }

  @Test
  public void testPlanPartitions_skipsNullAndRepeatedSplitPoints() throws SQLException {
    List<Range> partitions =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 300), ('B', 300), ('B', 300),"
                + " ('D', 300)) AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(partitions)
        .containsExactly(
            Range.forPhysicalPartition(TABLE, null, "B", 0),
            Range.forPhysicalPartition(TABLE, "B", "D", 1),
            Range.forPhysicalPartition(TABLE, "D", null, 2))
        .inOrder();
  }

  @Test
  public void testPlanPartitions_smallTableIsOnePartition() throws SQLException {
    // Storage present, but less than one partition: no split points.
    List<Range> partitions =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 8192)) AS V(SPLIT, TOTAL)",
            NON_EMPTY_PROBE);

    assertThat(partitions).containsExactly(Range.forPhysicalPartition(TABLE, null, null, 0));
  }

  @Test
  public void testPlanPartitions_noStorageAndNoRowsIsOnePartition() throws SQLException {
    List<Range> partitions =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), CAST(NULL AS BIGINT)))"
                + " AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(partitions).containsExactly(Range.forPhysicalPartition(TABLE, null, null, 0));
  }

  @Test
  public void testPlanPartitions_noStorageWithNullProbeSkipsProbe() throws SQLException {
    List<Range> partitions =
        plan("SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 0)) AS V(SPLIT, TOTAL)", null);

    assertThat(partitions).containsExactly(Range.forPhysicalPartition(TABLE, null, null, 0));
  }

  @Test
  public void testPlanPartitions_noStorageButRowsFails() {
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                plan(
                    "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 0)) AS V(SPLIT, TOTAL)",
                    NON_EMPTY_PROBE));

    assertThat(e).hasMessageThat().contains("shows no storage, but the table has rows");
  }

  @Test
  public void testPlanPartitions_noRowsFromLayoutQueryIsCheckedLikeNoStorage() {
    assertThrows(
        IllegalStateException.class,
        () ->
            plan(
                "SELECT * FROM (VALUES ('B', 300)) AS V(SPLIT, TOTAL) WHERE 1 = 0",
                NON_EMPTY_PROBE));
  }

  @Test
  public void testPlanPartitions_splitPointsWithNoStorageSizeFailsFastWithoutEmitting()
      throws SQLException {
    List<Range> emitted = new ArrayList<>();
    try (Connection connection = TransformTestUtils.getConnection()) {
      IllegalStateException e =
          assertThrows(
              IllegalStateException.class,
              () ->
                  PlanPhysicalPartitionsDoFn.planPartitions(
                      connection,
                      TABLE,
                      BoundaryQuery.create(
                          "SELECT * FROM (VALUES ('B', 0), ('D', 0)) AS V(SPLIT, TOTAL)",
                          ImmutableList.of(),
                          EMPTY_PROBE),
                      emitted::add));
      assertThat(e).hasMessageThat().contains("returned split points but no storage size");
    }
    assertThat(emitted).isEmpty();
  }

  @Test
  public void testProcessElement_emitsPartitionsAndClosesLifecycle() throws Exception {
    TableSplitSpecification spec = physicalSpec(1L); // cap=1 exercises warning branch
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    when(adapter.getPhysicalPartitionBoundaryQuery(spec))
        .thenReturn(
            BoundaryQuery.create(
                "SELECT * FROM (VALUES ('B', 300), ('D', 300)) AS V(SPLIT, TOTAL)",
                ImmutableList.of(),
                EMPTY_PROBE));
    DataSource mockDataSource = mock(DataSource.class);
    when(mockDataSource.getConnection()).thenReturn(TransformTestUtils.getConnection());
    DataSourceProvider provider =
        DataSourceProviderImpl.builder().addDataSource("ds", v -> mockDataSource).build();

    PlanPhysicalPartitionsDoFn doFn =
        new PlanPhysicalPartitionsDoFn(provider, adapter, ImmutableList.of(spec));
    doFn.startBundle();
    @SuppressWarnings("unchecked")
    OutputReceiver<Range> out = mock(OutputReceiver.class);

    doFn.processElement(TABLE, out);

    verify(out).output(Range.forPhysicalPartition(TABLE, null, "B", 0));
    verify(out).output(Range.forPhysicalPartition(TABLE, "B", "D", 1));
    verify(out).output(Range.forPhysicalPartition(TABLE, "D", null, 2));

    TableIdentifier unknownTable =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("UNKNOWN").build();
    assertThrows(IllegalStateException.class, () -> doFn.processElement(unknownTable, out));

    doFn.finishBundle();
    doFn.tearDown();
  }

  @Test
  public void testPlanPartitions_disablesAndRestoresAutoCommit() throws SQLException {
    try (Connection realConnection = TransformTestUtils.getConnection()) {
      assertThat(realConnection.getAutoCommit()).isTrue();
      Connection spyConnection = Mockito.spy(realConnection);
      List<Range> partitions = new ArrayList<>();

      PlanPhysicalPartitionsDoFn.planPartitions(
          spyConnection,
          TABLE,
          BoundaryQuery.create(
              "SELECT * FROM (VALUES ('B', 300)) AS V(SPLIT, TOTAL)",
              ImmutableList.of(),
              EMPTY_PROBE),
          partitions::add);

      assertThat(partitions).hasSize(2);
      assertThat(realConnection.getAutoCommit()).isTrue();
      InOrder inOrder = Mockito.inOrder(spyConnection);
      inOrder.verify(spyConnection).setAutoCommit(false);
      inOrder.verify(spyConnection).setAutoCommit(true);
    }
  }

  @Test
  public void testProcessElement_propagatesSqlException() throws Exception {
    TableSplitSpecification spec = physicalSpec(100L);
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    when(adapter.getPhysicalPartitionBoundaryQuery(spec))
        .thenReturn(BoundaryQuery.ofSql("SELECT 1"));
    DataSource mockDataSource = mock(DataSource.class);
    when(mockDataSource.getConnection())
        .thenThrow(new SQLTransientConnectionException("busy"))
        .thenThrow(new SQLSyntaxErrorException("bad sql"));
    DataSourceProvider provider =
        DataSourceProviderImpl.builder().addDataSource("ds", v -> mockDataSource).build();

    PlanPhysicalPartitionsDoFn doFn =
        new PlanPhysicalPartitionsDoFn(provider, adapter, ImmutableList.of(spec));
    doFn.startBundle();
    @SuppressWarnings("unchecked")
    OutputReceiver<Range> out = mock(OutputReceiver.class);

    assertThrows(SQLTransientConnectionException.class, () -> doFn.processElement(TABLE, out));
    assertThrows(SQLSyntaxErrorException.class, () -> doFn.processElement(TABLE, out));
    doFn.finishBundle();
  }

  @Test
  public void testConstructor_validatesBoundaryQuerySupportAtLaunchTime() {
    TableSplitSpecification spec = physicalSpec(100L);
    DataSourceProvider provider = mock(DataSourceProvider.class);

    // Dialect without physical partition support fails fast at pipeline construction time.
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            new PlanPhysicalPartitionsDoFn(
                provider, new MysqlDialectAdapter(MySqlVersion.DEFAULT), ImmutableList.of(spec)));

    // Adapter returning null BoundaryQuery fails fast at pipeline construction time.
    UniformSplitterDBAdapter nullQueryAdapter = mock(UniformSplitterDBAdapter.class);
    when(nullQueryAdapter.getPhysicalPartitionBoundaryQuery(spec)).thenReturn(null);
    assertThrows(
        NullPointerException.class,
        () -> new PlanPhysicalPartitionsDoFn(provider, nullQueryAdapter, ImmutableList.of(spec)));
  }

  @Test
  public void testRejectsPrimaryKeyTables() {
    TableSplitSpecification primaryKeySpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setApproxRowCount(10L)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .setColumnTypeName("INT")
                        .build()))
            .build();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new PlanPhysicalPartitionsDoFn(
                mock(DataSourceProvider.class),
                new MysqlDialectAdapter(MySqlVersion.DEFAULT),
                ImmutableList.of(primaryKeySpec)));
  }

  private static List<Range> plan(String sql, String probe) throws SQLException {
    List<Range> partitions = new ArrayList<>();
    try (Connection connection = TransformTestUtils.getConnection()) {
      long count =
          PlanPhysicalPartitionsDoFn.planPartitions(
              connection,
              TABLE,
              BoundaryQuery.create(sql, ImmutableList.of(), probe),
              partitions::add);
      assertThat(count).isEqualTo(partitions.size());
    }
    return partitions;
  }
}
