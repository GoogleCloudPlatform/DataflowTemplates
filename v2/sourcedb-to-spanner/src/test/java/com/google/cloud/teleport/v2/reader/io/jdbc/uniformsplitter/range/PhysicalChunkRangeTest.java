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

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalchunk.PhysicalChunkTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalchunk.PhysicalChunkTarget;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.util.SerializableUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for physical chunk ranges ({@link Range#forPhysicalChunk}) and their specifications. */
@RunWith(JUnit4.class)
public class PhysicalChunkRangeTest {

  private static final TableIdentifier TABLE =
      TableIdentifier.builder().setDataSourceId("ds").setTableName("\"T\"").build();

  @Test
  public void testForPhysicalChunk() {
    Range first = Range.forPhysicalChunk(TABLE, null, "B", 0);
    Range middle = Range.forPhysicalChunk(TABLE, "B", "D", 1);
    Range last = Range.forPhysicalChunk(TABLE, "D", null, 2);
    Range only = Range.forPhysicalChunk(TABLE, null, null, 0);

    assertThat(first.isPhysicalChunk()).isTrue();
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
    assertThat(first.colName()).isEqualTo(PartitionColumn.PHYSICAL_CHUNK_COLUMN_NAME);
    assertThat(first.hasChildRange()).isFalse();
    assertThat(first.isUncounted()).isTrue();
  }

  @Test
  public void testPhysicalChunkIsNeverSplit() {
    assertThat(Range.forPhysicalChunk(TABLE, "A", "Z", 0).isSplittable(null)).isFalse();
    assertThat(Range.forPhysicalChunk(TABLE, null, null, 0).isSplittable(null)).isFalse();
  }

  @Test
  public void testColumnRangeIsNotPhysicalChunk() {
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

    assertThat(range.isPhysicalChunk()).isFalse();
  }

  @Test
  public void testChunksSortByIndex() {
    List<Range> chunks = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      chunks.add(
          Range.forPhysicalChunk(
              TABLE, i == 0 ? null : "S" + i, i == 11 ? null : "S" + (i + 1), i));
    }
    List<Range> shuffled = new ArrayList<>(chunks);
    Collections.reverse(shuffled);

    Collections.sort(shuffled);

    assertThat(shuffled).containsExactlyElementsIn(chunks).inOrder();
  }

  @Test
  public void testSerializationKeepsEquality() {
    Range chunk = Range.forPhysicalChunk(TABLE, "B", "D", 1);

    Range copy = SerializableUtils.clone(chunk);

    assertThat(copy).isEqualTo(chunk);
    assertThat(copy.hashCode()).isEqualTo(chunk.hashCode());
    assertThat(copy.isPhysicalChunk()).isTrue();
  }

  @Test
  public void testNegativeIndexThrows() {
    assertThrows(
        IllegalArgumentException.class, () -> Range.forPhysicalChunk(TABLE, null, null, -1));
  }

  @Test
  public void testPhysicalChunkColumnNeedsNoCollation() {
    PartitionColumn column = PartitionColumn.physicalChunkColumn();

    assertThat(column.isPhysicalChunkColumn()).isTrue();
    assertThat(column.stringCollation()).isNull();
    // A string column that is not the chunk column still needs a collation.
    assertThrows(
        IllegalStateException.class,
        () ->
            PartitionColumn.builder()
                .setColumnName("name")
                .setColumnClass(String.class)
                .setColumnTypeName(PartitionColumn.PHYSICAL_CHUNK_COLUMN_TYPE)
                .build());
  }

  @Test
  public void testTableSplitSpecification_physicalChunk() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("T").setApproxBytes(42L).build();

    // Physical chunk tables do not need partition columns.
    TableSplitSpecification spec =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setApproxRowCount(100L)
            .setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK)
            .setPhysicalChunkTable(table)
            .build();

    assertThat(spec.isPhysicalChunk()).isTrue();
    assertThat(spec.partitionColumns()).isEmpty();
    assertThat(spec.physicalChunkTable()).isEqualTo(table);
    assertThat(spec.physicalChunkTarget()).isEqualTo(PhysicalChunkTarget.withNumPartitions(null));

    PhysicalChunkTarget customTarget = PhysicalChunkTarget.withNumPartitions(16L);
    TableSplitSpecification specWithTarget =
        spec.toBuilder().setPhysicalChunkTarget(customTarget).build();
    assertThat(specWithTarget.physicalChunkTarget()).isEqualTo(customTarget);
  }

  @Test
  public void testTableSplitSpecification_defaultsToColumnRange() {
    TableSplitSpecification spec = columnRangeSpecBuilder().build();

    assertThat(spec.splitStrategy()).isEqualTo(SplitStrategy.COLUMN_RANGE);
    assertThat(spec.isPhysicalChunk()).isFalse();
    assertThat(spec.physicalChunkTable()).isNull();
    assertThat(spec.physicalChunkTarget()).isNull();
  }

  @Test
  public void testTableSplitSpecification_validation() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("T").build();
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

    // Physical chunk tables need what discovery found and can't have an initial range.
    assertThrows(
        IllegalStateException.class,
        () -> columnRangeSpecBuilder().setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK).build());
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK)
                .setPhysicalChunkTable(table)
                .setInitialRange(initialRange)
                .build());
    // Column range tables need partition columns and can't have physical chunk details.
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> columnRangeSpecBuilder().setPhysicalChunkTable(table).build());
    assertThrows(
        IllegalStateException.class,
        () ->
            columnRangeSpecBuilder()
                .setPhysicalChunkTarget(PhysicalChunkTarget.withNumPartitions(null))
                .build());
  }

  private static TableSplitSpecification.Builder columnRangeSpecBuilder() {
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
