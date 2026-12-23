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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.util.SerializableUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for physical partition ranges ({@link Range#forPhysicalPartition}) and their
 * specifications.
 */
@RunWith(JUnit4.class)
public class PhysicalPartitionRangeTest {

  private static final TableIdentifier TABLE =
      TableIdentifier.builder().setDataSourceId("ds").setTableName("\"T\"").build();

  @Test
  public void testForPhysicalPartition() {
    Range first = Range.forPhysicalPartition(TABLE, null, "B", 0);
    Range middle = Range.forPhysicalPartition(TABLE, "B", "D", 1);
    Range last = Range.forPhysicalPartition(TABLE, "D", null, 2);
    Range only = Range.forPhysicalPartition(TABLE, null, null, 0);

    assertThat(first.isPhysicalPartition()).isTrue();
    assertThat(first.tableIdentifier()).isEqualTo(TABLE);
    assertThat(first.start()).isNull();
    assertThat(first.end()).isEqualTo("B");
    assertThat(first.isFirst()).isTrue();
    assertThat(first.isLast()).isFalse();
    assertThat(middle.isFirst()).isFalse();
    assertThat(middle.isLast()).isFalse();
    assertThat(last.isFirst()).isFalse();
    assertThat(last.isLast()).isTrue();
    assertThat(only.isFirst()).isTrue();
    assertThat(only.isLast()).isTrue();
    assertThat(first.colName()).isEqualTo(PartitionColumn.PHYSICAL_PARTITION_COLUMN_NAME);
    assertThat(first.hasChildRange()).isFalse();
    assertThat(first.isUncounted()).isTrue();
  }

  @Test
  public void testPhysicalPartitionIsNeverSplit() {
    assertThat(Range.forPhysicalPartition(TABLE, "A", "Z", 0).isSplittable(null)).isFalse();
    assertThat(Range.forPhysicalPartition(TABLE, null, null, 0).isSplittable(null)).isFalse();
  }

  @Test
  public void testPhysicalPartitionIsNeverMerged() {
    Range first = Range.forPhysicalPartition(TABLE, null, "B", 0);
    Range second = Range.forPhysicalPartition(TABLE, "B", "D", 1);
    Range pkRange =
        Range.<Integer>builder()
            .setTableIdentifier(TABLE)
            .setColName("col1")
            .setColClass(Integer.class)
            .setColumnTypeName("dummy")
            .setStart(1)
            .setEnd(2)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build();

    assertThat(first.isMergable(second)).isFalse();
    assertThat(second.isMergable(first)).isFalse();
    assertThat(first.isMergable(pkRange)).isFalse();
    assertThat(pkRange.isMergable(first)).isFalse();
    assertThrows(IllegalArgumentException.class, () -> first.mergeRange(second, null));

    assertThat(first.boundary().isMergable(second.boundary())).isFalse();
    assertThat(second.boundary().isMergable(first.boundary())).isFalse();
    assertThat(pkRange.boundary().isMergable(first.boundary())).isFalse();
    assertThrows(IllegalArgumentException.class, () -> first.boundary().merge(second.boundary()));
  }

  @Test
  public void testPrimaryKeyRangeIsNotPhysicalPartition() {
    Range range =
        Range.<Integer>builder()
            .setTableIdentifier(TABLE)
            .setColName("col1")
            .setColClass(Integer.class)
            .setColumnTypeName("dummy")
            .setStart(1)
            .setEnd(2)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build();

    assertThat(range.isPhysicalPartition()).isFalse();
  }

  @Test
  public void testPhysicalPartitionsSortByIndex() {
    List<Range> partitions = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      partitions.add(
          Range.forPhysicalPartition(
              TABLE, i == 0 ? null : "S" + i, i == 11 ? null : "S" + (i + 1), i));
    }
    List<Range> shuffled = new ArrayList<>(partitions);
    Collections.reverse(shuffled);

    Collections.sort(shuffled);

    assertThat(shuffled).containsExactlyElementsIn(partitions).inOrder();
  }

  @Test
  public void testSerializationKeepsEquality() {
    Range partition = Range.forPhysicalPartition(TABLE, "B", "D", 1);

    Range copy = SerializableUtils.clone(partition);

    assertThat(copy).isEqualTo(partition);
    assertThat(copy.hashCode()).isEqualTo(partition.hashCode());
    assertThat(copy.isPhysicalPartition()).isTrue();
  }

  @Test
  public void testNegativeIndexThrows() {
    assertThrows(
        IllegalArgumentException.class, () -> Range.forPhysicalPartition(TABLE, null, null, -1));
  }

  @Test
  public void testPhysicalPartitionColumnNeedsNoCollation() {
    PartitionColumn column = PartitionColumn.physicalPartitionColumn();

    assertThat(column.isPhysicalPartitionColumn()).isTrue();
    assertThat(column.stringCollation()).isNull();
    // A real string column with the same type name still requires collation.
    assertThrows(
        IllegalStateException.class,
        () ->
            PartitionColumn.builder()
                .setColumnName("name")
                .setColumnClass(String.class)
                .setColumnTypeName(PartitionColumn.PHYSICAL_PARTITION_COLUMN_TYPE)
                .build());
  }

  private static PhysicalPartitionTarget sampleSourceTarget() {
    return PhysicalPartitionTarget.builder()
        .setMinPartitionBytes(1024L * 1024)
        .setTargetPartitionBytes(32L * 1024 * 1024)
        .setMaxPartitionBytes(256L * 1024 * 1024)
        .build();
  }

  @Test
  public void testTableSplitSpecification_physicalPartition() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder()
            .setOwner("HR")
            .setTableName("T")
            .setApproxTableBytes(42L)
            .build();
    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(table, sampleSourceTarget());

    // Non-primary-key tables do not need partitionColumns or approxRowCount.
    TableSplitSpecification spec =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();

    assertThat(spec.isPrimaryKeyPartitioning()).isFalse();
    assertThat(spec.partitionStrategy()).isEqualTo(PartitionStrategy.PHYSICAL_PARTITION);
    assertThat(spec.partitionColumns()).isEmpty();
    assertThat(spec.approxRowCount()).isEqualTo(0L);
    assertThat(spec.partitionMetadata()).isEqualTo(metadata);

    PhysicalPartitionMetadata customMetadata =
        PhysicalPartitionMetadata.create(table, sampleSourceTarget().withPipelineLimits(16L));
    TableSplitSpecification specWithTarget =
        spec.toBuilder().setPartitionMetadata(customMetadata).build();
    assertThat(specWithTarget.partitionMetadata()).isEqualTo(customMetadata);

    TableSplitSpecification specWithExplicitFields =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .setPartitionColumns(ImmutableList.of())
            .setApproxRowCount(100L)
            .build();
    assertThat(specWithExplicitFields.partitionColumns()).isEmpty();
    assertThat(specWithExplicitFields.approxRowCount()).isEqualTo(100L);
  }

  @Test
  public void testTableSplitSpecification_defaultsToPrimaryKey() {
    TableSplitSpecification spec = primaryKeySpecBuilder().build();

    assertThat(spec.partitionStrategy()).isEqualTo(PartitionStrategy.PRIMARY_KEY);
    assertThat(spec.isPrimaryKeyPartitioning()).isTrue();
    assertThat(spec.partitionMetadata()).isNull();
  }

  @Test
  public void testTableSplitSpecification_validation() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("T").build();
    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(table, sampleSourceTarget());
    PartitionMetadata mismatchedMetadata = () -> PartitionStrategy.PRIMARY_KEY;
    Range initialRange =
        Range.<Long>builder()
            .setTableIdentifier(TABLE)
            .setColName("ID")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(1L)
            .setEnd(10L)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();

    // Non-primary-key tables need matching partition metadata and can't have an initial range.
    assertThrows(
        IllegalStateException.class,
        () ->
            primaryKeySpecBuilder()
                .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
                .setPartitionMetadata(mismatchedMetadata)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
                .setPartitionMetadata(metadata)
                .setInitialRange(initialRange)
                .build());
    // Primary-key tables need partition columns, approxRowCount, and can't have partition metadata.
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setPartitionColumns(
                    ImmutableList.of(
                        PartitionColumn.builder()
                            .setColumnName("ID")
                            .setColumnClass(Long.class)
                            .setColumnTypeName("NUMBER")
                            .build()))
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> primaryKeySpecBuilder().setPartitionMetadata(metadata).build());
  }

  private static TableSplitSpecification.Builder primaryKeySpecBuilder() {
    return TableSplitSpecification.builder()
        .setTableIdentifier(TABLE)
        .setApproxRowCount(100L)
        .setPartitionColumns(
            ImmutableList.of(
                PartitionColumn.builder()
                    .setColumnName("ID")
                    .setColumnClass(Long.class)
                    .setColumnTypeName("NUMBER")
                    .build()));
  }
}
