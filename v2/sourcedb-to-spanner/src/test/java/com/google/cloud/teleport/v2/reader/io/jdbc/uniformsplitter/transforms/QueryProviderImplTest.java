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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundarySplitterFactory;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.MySqlVersion;
import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class QueryProviderImplTest {

  private static TableSplitSpecification primaryKeySpec(TableIdentifier tableId) {
    return TableSplitSpecification.builder()
        .setTableIdentifier(tableId)
        .setPartitionColumns(
            ImmutableList.of(
                PartitionColumn.builder()
                    .setColumnTypeName("dummy")
                    .setColumnName("col1")
                    .setColumnClass(Integer.class)
                    .build()))
        .setApproxRowCount(100L)
        .build();
  }

  private static TableSplitSpecification physicalPartitionSpec(TableIdentifier tableId) {
    return TableSplitSpecification.builder()
        .setTableIdentifier(tableId)
        .setApproxRowCount(100L)
        .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
        .setPartitionMetadata(
            PhysicalPartitionMetadata.create(
                PhysicalPartitionTable.builder()
                    .setOwner("HR")
                    .setTableName(tableId.tableName())
                    .build(),
                PhysicalPartitionTarget.builder()
                    .setMinPartitionBytes(1024L * 1024)
                    .setTargetPartitionBytes(32L * 1024 * 1024)
                    .setMaxPartitionBytes(256L * 1024 * 1024)
                    .build()))
        .build();
  }

  @Test
  public void testGetQuery_precomputesPrimaryKeyQueriesAtBuildTime() throws Exception {
    TableIdentifier knownTable =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("knownTable")
            .build();
    String query = "SELECT * FROM knownTable";
    TableSplitSpecification spec = primaryKeySpec(knownTable);

    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    when(mockAdapter.getReadQuery(spec, null)).thenReturn(query);

    QueryProviderImpl queryProvider =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(spec), mockAdapter)
            .build();

    Range knownTableRange =
        Range.<Integer>builder()
            .setColumnTypeName("dummy")
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .setTableIdentifier(knownTable)
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(10)
            .setEnd(25)
            .setIsLast(false)
            .build();

    assertThat(queryProvider.getQuery(knownTableRange)).isEqualTo(query);
    assertThat(queryProvider.getQuery(knownTableRange)).isEqualTo(query);
    verify(mockAdapter, times(1)).getReadQuery(spec, null);
    assertThat(queryProvider.queryMap()).containsEntry(knownTable, query);
    assertThat(queryProvider.dynamicSpecMap()).isEmpty();
    assertThat(queryProvider.dbAdapter()).isNull();
  }

  @Test
  public void testGetQuery_delegatesPhysicalPartitionToAdapter() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("\"partitionTable\"")
            .build();
    TableSplitSpecification spec = physicalPartitionSpec(tableId);
    Range validationProbe = Range.forPhysicalPartition(tableId, null, null, 0);
    Range partition = Range.forPhysicalPartition(tableId, "A", "B", 1);

    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    String expected =
        "SELECT * FROM \"partitionTable\" WHERE ROWID >= CHARTOROWID(?) AND ROWID <"
            + " CHARTOROWID(?)";
    when(mockAdapter.getReadQuery(spec, validationProbe))
        .thenReturn("SELECT * FROM \"partitionTable\"");
    when(mockAdapter.getReadQuery(spec, partition)).thenReturn(expected);

    QueryProviderImpl queryProvider =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(spec), mockAdapter)
            .build();

    assertThat(queryProvider.getQuery(partition)).isEqualTo(expected);
    assertThat(queryProvider.queryMap()).isEmpty();
    assertThat(queryProvider.dynamicSpecMap()).containsEntry(tableId, spec);
    assertThat(queryProvider.dbAdapter()).isSameInstanceAs(mockAdapter);
  }

  @Test
  public void testBuilder_failsFastWhenAdapterDoesNotSupportStrategy() {
    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("partitionTable")
            .build();
    TableSplitSpecification spec = physicalPartitionSpec(tableId);
    MysqlDialectAdapter mysqlAdapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);

    assertThrows(
        UnsupportedOperationException.class,
        () ->
            QueryProviderImpl.builder()
                .setTableSplitSpecifications(ImmutableList.of(spec), mysqlAdapter)
                .build());
  }

  @Test
  public void testBuilder_rejectsMultipleSetTableSplitSpecificationsCalls() {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("t1").build();
    TableSplitSpecification spec = primaryKeySpec(tableId);
    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    when(mockAdapter.getReadQuery(spec, null)).thenReturn("SELECT * FROM t1");

    QueryProviderImpl.Builder builder =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(spec), mockAdapter);

    assertThrows(
        IllegalStateException.class,
        () -> builder.setTableSplitSpecifications(ImmutableList.of(spec), mockAdapter));
  }

  @Test
  public void testBuilder_rejectsDuplicateTableAcrossStrategies() {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("t1").build();
    TableSplitSpecification pkSpec = primaryKeySpec(tableId);
    TableSplitSpecification physicalSpec = physicalPartitionSpec(tableId);
    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    when(mockAdapter.getReadQuery(pkSpec, null)).thenReturn("SELECT * FROM t1");
    when(mockAdapter.getReadQuery(physicalSpec, Range.forPhysicalPartition(tableId, null, null, 0)))
        .thenReturn("SELECT * FROM t1");

    assertThrows(
        IllegalStateException.class,
        () ->
            QueryProviderImpl.builder()
                .setTableSplitSpecifications(ImmutableList.of(pkSpec, physicalSpec), mockAdapter)
                .build());
  }

  @Test
  public void testToString_isConcise() {
    TableIdentifier pkTableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("pk_table").build();
    TableIdentifier physicalTableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("phys_table").build();
    TableSplitSpecification pkSpec = primaryKeySpec(pkTableId);
    TableSplitSpecification physicalSpec = physicalPartitionSpec(physicalTableId);
    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    when(mockAdapter.getReadQuery(pkSpec, null)).thenReturn("SELECT * FROM pk_table");
    when(mockAdapter.getReadQuery(
            physicalSpec, Range.forPhysicalPartition(physicalTableId, null, null, 0)))
        .thenReturn("SELECT * FROM phys_table");

    QueryProviderImpl pkOnlyProvider =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(pkSpec), mockAdapter)
            .build();
    assertThat(pkOnlyProvider.toString())
        .isEqualTo("QueryProviderImpl{queryMap=" + pkOnlyProvider.queryMap() + "}");

    QueryProviderImpl mixedProvider =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(pkSpec, physicalSpec), mockAdapter)
            .build();
    assertThat(mixedProvider.toString()).contains("SELECT * FROM pk_table");
    assertThat(mixedProvider.toString()).contains("dynamicTables=");
    assertThat(mixedProvider.toString()).contains("PHYSICAL_PARTITION");
    assertThat(mixedProvider.toString()).doesNotContain("PhysicalPartitionTarget");
    assertThat(mixedProvider.toString()).doesNotContain("dbAdapter");
  }

  @Test
  public void testGetQuery_throwsOnUnknownTable() throws Exception {
    TableIdentifier knownTable =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("knownTable")
            .build();
    TableSplitSpecification spec = primaryKeySpec(knownTable);
    UniformSplitterDBAdapter mockAdapter = mock(UniformSplitterDBAdapter.class);
    when(mockAdapter.getReadQuery(spec, null)).thenReturn("SELECT * FROM knownTable");

    QueryProviderImpl queryProvider =
        QueryProviderImpl.builder()
            .setTableSplitSpecifications(ImmutableList.of(spec), mockAdapter)
            .build();

    Range unknownTableRange =
        Range.<Integer>builder()
            .setColumnTypeName("dummy")
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .setTableIdentifier(
                TableIdentifier.builder()
                    .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
                    .setTableName("unknownTable")
                    .build())
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(10)
            .setEnd(25)
            .setIsLast(false)
            .build();

    assertThrows(RuntimeException.class, () -> queryProvider.getQuery(unknownTableRange));
  }
}
