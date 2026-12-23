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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundarySplitterFactory;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.collect.ImmutableList;
import java.sql.PreparedStatement;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link UniformSplitterAdapterUtils}. */
@RunWith(JUnit4.class)
public class UniformSplitterAdapterUtilsTest {

  private static final TableIdentifier TABLE_ID =
      TableIdentifier.builder().setDataSourceId("ds").setTableName("\"T\"").build();

  private static final PartitionColumn ID_COL =
      PartitionColumn.builder()
          .setColumnName("ID")
          .setColumnClass(Long.class)
          .setColumnTypeName("NUMBER")
          .build();

  private static TableSplitSpecification primaryKeySpec() {
    return TableSplitSpecification.builder()
        .setTableIdentifier(TABLE_ID)
        .setPartitionColumns(ImmutableList.of(ID_COL))
        .setApproxRowCount(100L)
        .build();
  }

  private static TableSplitSpecification physicalPartitionSpec() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("O").setTableName("T").build();
    PhysicalPartitionTarget target =
        PhysicalPartitionTarget.builder()
            .setMinPartitionBytes(1024L * 1024)
            .setTargetPartitionBytes(32L * 1024 * 1024)
            .setMaxPartitionBytes(256L * 1024 * 1024)
            .build();
    return TableSplitSpecification.builder()
        .setTableIdentifier(TABLE_ID)
        .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
        .setPartitionMetadata(PhysicalPartitionMetadata.create(table, target))
        .build();
  }

  private static Range primaryKeyRange() {
    return Range.<Long>builder()
        .setTableIdentifier(TABLE_ID)
        .setColName("ID")
        .setColClass(Long.class)
        .setColumnTypeName("NUMBER")
        .setStart(1L)
        .setEnd(10L)
        .setIsLast(true)
        .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
        .build();
  }

  @Test
  public void testGetPrimaryKeyPartitionColumns() {
    TableSplitSpecification pkSpec = primaryKeySpec();
    TableSplitSpecification physicalSpec = physicalPartitionSpec();
    Range pkRange = primaryKeyRange();
    Range physicalRange = Range.forPhysicalPartition(TABLE_ID, "A", "B", 0);

    assertThat(UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(pkSpec, null))
        .containsExactly("ID");
    assertThat(UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(pkSpec, pkRange))
        .containsExactly("ID");
    assertThrows(
        IllegalArgumentException.class,
        () -> UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(pkSpec, physicalRange));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(physicalSpec, physicalRange));
  }

  @Test
  public void testRequirePrimaryKeyBoundaryColumn() {
    TableSplitSpecification pkSpec = primaryKeySpec();
    TableSplitSpecification physicalSpec = physicalPartitionSpec();

    assertThat(UniformSplitterAdapterUtils.requirePrimaryKeyBoundaryColumn(pkSpec, ID_COL))
        .isEqualTo(ID_COL);
    assertThrows(
        IllegalArgumentException.class,
        () -> UniformSplitterAdapterUtils.requirePrimaryKeyBoundaryColumn(pkSpec, null));
    assertThrows(
        UnsupportedOperationException.class,
        () -> UniformSplitterAdapterUtils.requirePrimaryKeyBoundaryColumn(physicalSpec, null));
  }

  @Test
  public void testSetPrimaryKeyRangeParameters() throws Exception {
    TableSplitSpecification pkSpec = primaryKeySpec();
    TableSplitSpecification physicalSpec = physicalPartitionSpec();
    Range pkRange = primaryKeyRange();
    Range physicalRange = Range.forPhysicalPartition(TABLE_ID, "A", "B", 0);
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    when(adapter.toQueryParameter(1L, ID_COL)).thenReturn("one");
    when(adapter.toQueryParameter(10L, ID_COL)).thenReturn("ten");
    PreparedStatement preparedStatement = mock(PreparedStatement.class);

    UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
        adapter, pkSpec, pkRange, preparedStatement);

    verify(preparedStatement).setObject(1, true);
    verify(preparedStatement).setObject(2, "one");
    verify(preparedStatement).setObject(3, "ten");
    verify(preparedStatement).setObject(4, true);
    verify(preparedStatement).setObject(5, "ten");

    assertThrows(
        IllegalArgumentException.class,
        () ->
            UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
                adapter, pkSpec, physicalRange, preparedStatement));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
                adapter, physicalSpec, physicalRange, preparedStatement));
  }
}
