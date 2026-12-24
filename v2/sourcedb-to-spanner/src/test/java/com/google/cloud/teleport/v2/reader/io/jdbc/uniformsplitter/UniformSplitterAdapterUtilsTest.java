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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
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

/** Unit tests for {@link UniformSplitterAdapterUtils} and {@link UniformSplitterDBAdapter}. */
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

  private static final PartitionColumn ID2_COL =
      PartitionColumn.builder()
          .setColumnName("ID2")
          .setColumnClass(Long.class)
          .setColumnTypeName("NUMBER")
          .build();

  private static final PartitionColumn ID3_COL =
      PartitionColumn.builder()
          .setColumnName("ID3")
          .setColumnClass(Long.class)
          .setColumnTypeName("NUMBER")
          .build();

  private static TableSplitSpecification primaryKeySpec() {
    return primaryKeySpec(ImmutableList.of(ID_COL));
  }

  private static TableSplitSpecification primaryKeySpec(ImmutableList<PartitionColumn> columns) {
    return TableSplitSpecification.builder()
        .setTableIdentifier(TABLE_ID)
        .setPartitionColumns(columns)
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
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    TableSplitSpecification pkSpec = primaryKeySpec();
    TableSplitSpecification noPkSpec = primaryKeySpec(ImmutableList.of());
    TableSplitSpecification physicalSpec = physicalPartitionSpec();
    Range pkRange = primaryKeyRange();
    Range physicalRange = Range.forPhysicalPartition(TABLE_ID, "A", "B", 0);

    assertThat(UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(adapter, pkSpec, null))
        .containsExactly("ID");
    assertThat(UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(adapter, pkSpec, pkRange))
        .containsExactly("ID");
    assertThat(UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(adapter, noPkSpec, null))
        .isEmpty();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(
                adapter, pkSpec, physicalRange));
    UnsupportedOperationException unsupported =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(
                    adapter, physicalSpec, physicalRange));
    assertThat(unsupported).hasMessageThat().contains("PHYSICAL_PARTITION");
    assertThat(unsupported).hasMessageThat().contains(TABLE_ID.toString());
    assertThat(unsupported).hasMessageThat().contains(adapter.getClass().getSimpleName());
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

  @Test
  public void testSetPrimaryKeyRangeParameters_compositeRangeWithTrailingExtraColumns()
      throws Exception {
    TableSplitSpecification compositeSpec =
        primaryKeySpec(ImmutableList.of(ID_COL, ID2_COL, ID3_COL));
    Range childRange =
        Range.<Long>builder()
            .setTableIdentifier(TABLE_ID)
            .setColName("ID2")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(100L)
            .setEnd(200L)
            .setIsLast(true)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();
    Range compositeRange =
        Range.<Long>builder()
            .setTableIdentifier(TABLE_ID)
            .setColName("ID")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(1L)
            .setEnd(2L)
            .setIsLast(false)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build()
            .withChildRange(childRange, null);
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    when(adapter.toQueryParameter(1L, ID_COL)).thenReturn("p1-start");
    when(adapter.toQueryParameter(2L, ID_COL)).thenReturn("p1-end");
    when(adapter.toQueryParameter(100L, ID2_COL)).thenReturn("p2-start");
    when(adapter.toQueryParameter(200L, ID2_COL)).thenReturn("p2-end");
    PreparedStatement preparedStatement = mock(PreparedStatement.class);

    UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
        adapter, compositeSpec, compositeRange, preparedStatement);

    // First partition column (ID)
    verify(preparedStatement).setObject(1, true);
    verify(preparedStatement).setObject(2, "p1-start");
    verify(preparedStatement).setObject(3, "p1-end");
    verify(preparedStatement).setObject(4, false);
    verify(preparedStatement).setObject(5, "p1-end");
    // Second partition column (ID2)
    verify(preparedStatement).setObject(6, true);
    verify(preparedStatement).setObject(7, "p2-start");
    verify(preparedStatement).setObject(8, "p2-end");
    verify(preparedStatement).setObject(9, true);
    verify(preparedStatement).setObject(10, "p2-end");
    // Trailing unused partition column (ID3)
    verify(preparedStatement).setObject(11, false);
    verify(preparedStatement).setObject(12, null);
    verify(preparedStatement).setObject(13, null);
    verify(preparedStatement).setObject(14, false);
    verify(preparedStatement).setObject(15, null);
  }

  @Test
  public void testSetPrimaryKeyRangeParameters_rejectsRangeDeeperThanPartitionColumns() {
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class);
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    TableSplitSpecification noPkSpec = primaryKeySpec(ImmutableList.of());
    Range singleColRange = primaryKeyRange();

    // Table with no primary-key partition columns cannot bind a primary-key range.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
                adapter, noPkSpec, singleColRange, preparedStatement));

    // Composite range deeper than spec's single partition column.
    Range nonSplittableParent =
        Range.<Long>builder()
            .setTableIdentifier(TABLE_ID)
            .setColName("ID")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(1L)
            .setEnd(2L)
            .setIsLast(false)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();
    Range childRange =
        Range.<Long>builder()
            .setTableIdentifier(TABLE_ID)
            .setColName("ID2")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(100L)
            .setEnd(200L)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();
    Range twoLevelRange = nonSplittableParent.withChildRange(childRange, null);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
                adapter, primaryKeySpec(), twoLevelRange, preparedStatement));
  }

  @Test
  public void testDefaultAdapterMethods() throws Exception {
    UniformSplitterDBAdapter adapter = mock(UniformSplitterDBAdapter.class, CALLS_REAL_METHODS);
    TableSplitSpecification pkSpec = primaryKeySpec();
    TableSplitSpecification physicalSpec = physicalPartitionSpec();
    Range pkRange = primaryKeyRange();
    Range physicalRange = Range.forPhysicalPartition(TABLE_ID, "A", "B", 0);

    // Default getPhysicalPartitionBoundaryQuery
    assertThrows(
        IllegalArgumentException.class, () -> adapter.getPhysicalPartitionBoundaryQuery(pkSpec));
    UnsupportedOperationException boundaryUnsupported =
        assertThrows(
            UnsupportedOperationException.class,
            () -> adapter.getPhysicalPartitionBoundaryQuery(physicalSpec));
    assertThat(boundaryUnsupported).hasMessageThat().contains("PHYSICAL_PARTITION");
    assertThat(boundaryUnsupported).hasMessageThat().contains(TABLE_ID.toString());

    // Default setRangeQueryParameters
    doReturn("one").when(adapter).toQueryParameter(1L, ID_COL);
    doReturn("ten").when(adapter).toQueryParameter(10L, ID_COL);
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(pkSpec, pkRange, preparedStatement);
    verify(preparedStatement).setObject(1, true);
    verify(preparedStatement).setObject(2, "one");
    verify(preparedStatement).setObject(3, "ten");
    verify(preparedStatement).setObject(4, true);
    verify(preparedStatement).setObject(5, "ten");

    assertThrows(
        UnsupportedOperationException.class,
        () -> adapter.setRangeQueryParameters(physicalSpec, physicalRange, preparedStatement));
  }
}
