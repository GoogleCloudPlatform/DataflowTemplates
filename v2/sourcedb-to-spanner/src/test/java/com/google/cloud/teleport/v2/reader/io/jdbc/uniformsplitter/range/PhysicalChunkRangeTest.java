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

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalchunk.PhysicalChunkMetadata;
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
  public void testPhysicalChunkIsNeverMerged() {
    Range first = Range.forPhysicalChunk(TABLE, null, "B", 0);
    Range second = Range.forPhysicalChunk(TABLE, "B", "D", 1);
    Range columnRange =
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
    assertThat(first.isMergable(columnRange)).isFalse();
    assertThat(columnRange.isMergable(first)).isFalse();
    assertThrows(IllegalArgumentException.class, () -> first.mergeRange(second, null));

    assertThat(first.boundary().isMergable(second.boundary())).isFalse();
    assertThat(second.boundary().isMergable(first.boundary())).isFalse();
    assertThat(columnRange.boundary().isMergable(first.boundary())).isFalse();
    assertThrows(IllegalArgumentException.class, () -> first.boundary().merge(second.boundary()));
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
    // A real string column with the same type name still requires collation.
    assertThrows(
        IllegalStateException.class,
        () ->
            PartitionColumn.builder()
                .setColumnName("name")
                .setColumnClass(String.class)
                .setColumnTypeName(PartitionColumn.PHYSICAL_CHUNK_COLUMN_TYPE)
                .build());
  }

  private static PhysicalChunkTarget sampleSourceTarget() {
    return PhysicalChunkTarget.builder()
        .setMinChunkBytes(1024L * 1024)
        .setTargetChunkBytes(32L * 1024 * 1024)
        .setMaxChunkBytes(256L * 1024 * 1024)
        .build();
  }

  @Test
  public void testTableSplitSpecification_physicalChunk() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("T").setApproxBytes(42L).build();
    PhysicalChunkMetadata metadata = PhysicalChunkMetadata.create(table, sampleSourceTarget());

    // Non-column-range tables do not need partitionColumns or approxRowCount.
    TableSplitSpecification spec =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK)
            .setSplitMetadata(metadata)
            .build();

    assertThat(spec.isColumnRange()).isFalse();
    assertThat(spec.splitStrategy()).isEqualTo(SplitStrategy.PHYSICAL_CHUNK);
    assertThat(spec.partitionColumns()).isEmpty();
    assertThat(spec.approxRowCount()).isEqualTo(0L);
    assertThat(spec.splitMetadata()).isEqualTo(metadata);

    PhysicalChunkMetadata customMetadata =
        PhysicalChunkMetadata.create(table, sampleSourceTarget().withPipelineLimits(16L));
    TableSplitSpecification specWithTarget =
        spec.toBuilder().setSplitMetadata(customMetadata).build();
    assertThat(specWithTarget.splitMetadata()).isEqualTo(customMetadata);

    TableSplitSpecification specWithExplicitFields =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK)
            .setSplitMetadata(metadata)
            .setPartitionColumns(ImmutableList.of())
            .setApproxRowCount(100L)
            .build();
    assertThat(specWithExplicitFields.partitionColumns()).isEmpty();
    assertThat(specWithExplicitFields.approxRowCount()).isEqualTo(100L);
  }

  @Test
  public void testTableSplitSpecification_defaultsToColumnRange() {
    TableSplitSpecification spec = columnRangeSpecBuilder().build();

    assertThat(spec.splitStrategy()).isEqualTo(SplitStrategy.COLUMN_RANGE);
    assertThat(spec.isColumnRange()).isTrue();
    assertThat(spec.splitMetadata()).isNull();
  }

  @Test
  public void testTableSplitSpecification_validation() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("T").build();
    PhysicalChunkMetadata metadata = PhysicalChunkMetadata.create(table, sampleSourceTarget());
    SplitMetadata mismatchedMetadata = () -> SplitStrategy.COLUMN_RANGE;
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

    // Non-column-range tables need matching split metadata and can't have an initial range.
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
                .setSplitMetadata(mismatchedMetadata)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            TableSplitSpecification.builder()
                .setTableIdentifier(TABLE)
                .setApproxRowCount(100L)
                .setSplitStrategy(SplitStrategy.PHYSICAL_CHUNK)
                .setSplitMetadata(metadata)
                .setInitialRange(initialRange)
                .build());
    // Column range tables need partition columns, approxRowCount, and can't have split metadata.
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
        () -> columnRangeSpecBuilder().setSplitMetadata(metadata).build());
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
