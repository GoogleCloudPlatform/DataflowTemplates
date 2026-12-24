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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.DialectAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

/**
 * Tests for {@link PhysicalPartitionTarget}, {@link PhysicalPartitionMetadata}, and adapter
 * defaults.
 */
@RunWith(JUnit4.class)
public class PhysicalPartitionTargetTest {

  private static final long MB = 1024L * 1024;
  private static final long TB = 1024L * 1024 * MB;

  private static PhysicalPartitionTarget sampleSourceTarget() {
    return PhysicalPartitionTarget.builder()
        .setMinPartitionBytes(MB)
        .setTargetPartitionBytes(32 * MB)
        .setMaxPartitionBytes(256 * MB)
        .build();
  }

  @Test
  public void testPipelineDefaultsAndExplicitSourceSizes() {
    PhysicalPartitionTarget target = sampleSourceTarget();

    assertThat(target.targetPartitionBytes()).isEqualTo(32 * MB);
    assertThat(target.minPartitionBytes()).isEqualTo(MB);
    assertThat(target.maxPartitionBytes()).isEqualTo(256 * MB);
    assertThat(target.maxPartitions()).isEqualTo(PhysicalPartitionTarget.DEFAULT_MAX_PARTITIONS);
    assertThat(target.numPartitionsHint()).isNull();
  }

  @Test
  public void testSourceSizesAreRequired() {
    assertThrows(IllegalStateException.class, () -> PhysicalPartitionTarget.builder().build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalPartitionTarget.builder()
                .setMinPartitionBytes(MB)
                .setTargetPartitionBytes(32 * MB)
                .build());
  }

  @Test
  public void testNonPositiveNumPartitionsHintIsUnset() {
    PhysicalPartitionTarget base = sampleSourceTarget();
    assertThat(base.withPipelineLimits(0L).numPartitionsHint()).isNull();
    assertThat(base.withPipelineLimits(-1L).numPartitionsHint()).isNull();
    assertThat(base.withPipelineLimits(7L).numPartitionsHint()).isEqualTo(7L);
  }

  @Test
  public void testPartitionBytes_targetPartitionSize() {
    PhysicalPartitionTarget target = sampleSourceTarget();

    // Small and empty tables keep the target partition size (a table under 32 MB is one
    // partition).
    assertThat(target.partitionBytes(0L)).isEqualTo(32 * MB);
    assertThat(target.partitionBytes(10 * MB)).isEqualTo(32 * MB);
    // Up to about 16 TB, the target partition size gives at most 500,000 partitions.
    assertThat(target.partitionBytes(10 * TB)).isEqualTo(32 * MB);
  }

  @Test
  public void testPartitionBytes_capGrowsPartitionsOfLargeTables() {
    PhysicalPartitionTarget target = sampleSourceTarget();

    long partitionBytes = target.partitionBytes(20 * TB);

    // 20 TB / 500,000, about 42 MB.
    assertThat(partitionBytes).isEqualTo((20 * TB + 499_999) / 500_000);
    assertThat((20 * TB + partitionBytes - 1) / partitionBytes).isAtMost(500_000L);
  }

  @Test
  public void testPartitionBytes_capWinsOverMaxPartitionSize() {
    PhysicalPartitionTarget target = sampleSourceTarget();

    long partitionBytes = target.partitionBytes(200 * TB);

    assertThat(partitionBytes).isGreaterThan(256 * MB);
    assertThat((200 * TB + partitionBytes - 1) / partitionBytes).isAtMost(500_000L);
  }

  @Test
  public void testPartitionBytes_numPartitionsHintWithinLimits() {
    PhysicalPartitionTarget base = sampleSourceTarget();
    // 10 GB in 40 partitions: 256 MB partitions.
    assertThat(base.withPipelineLimits(40L).partitionBytes(10L * 1024 * MB)).isEqualTo(256 * MB);
    // 1 TB in 10 partitions would be 100 GB partitions: kept at the 256 MB maximum.
    assertThat(base.withPipelineLimits(10L).partitionBytes(TB)).isEqualTo(256 * MB);
    // 10 MB in 1,000 partitions would be 10 KB partitions: kept at the 1 MB minimum.
    assertThat(base.withPipelineLimits(1000L).partitionBytes(10 * MB)).isEqualTo(MB);
    // 1 GB in 64 partitions: 16 MB partitions.
    assertThat(base.withPipelineLimits(64L).partitionBytes(1024 * MB)).isEqualTo(16 * MB);
  }

  @Test
  public void testPartitionBytes_largeTotalTableBytesDoesNotOverflow() {
    PhysicalPartitionTarget target = sampleSourceTarget();

    long partitionBytes = target.partitionBytes(Long.MAX_VALUE);
    long expected = Long.MAX_VALUE / 500_000L + (Long.MAX_VALUE % 500_000L == 0 ? 0 : 1);
    assertThat(partitionBytes).isEqualTo(expected);
    assertThat(target.withPipelineLimits(2L).partitionBytes(Long.MAX_VALUE)).isEqualTo(expected);
  }

  @Test
  public void testWithPipelineLimits_keepsSourceSizesAndAppliesPipelineCapAndHint() {
    PhysicalPartitionTarget sourceDefaults =
        PhysicalPartitionTarget.builder()
            .setMinPartitionBytes(2 * MB)
            .setTargetPartitionBytes(16 * MB)
            .setMaxPartitionBytes(128 * MB)
            .setMaxPartitions(10L)
            .build();

    PhysicalPartitionTarget withHint = sourceDefaults.withPipelineLimits(64L);
    assertThat(withHint.minPartitionBytes()).isEqualTo(2 * MB);
    assertThat(withHint.targetPartitionBytes()).isEqualTo(16 * MB);
    assertThat(withHint.maxPartitionBytes()).isEqualTo(128 * MB);
    assertThat(withHint.maxPartitions()).isEqualTo(PhysicalPartitionTarget.DEFAULT_MAX_PARTITIONS);
    assertThat(withHint.numPartitionsHint()).isEqualTo(64L);

    PhysicalPartitionTarget withoutHint = sourceDefaults.withPipelineLimits(0L);
    assertThat(withoutHint.maxPartitions())
        .isEqualTo(PhysicalPartitionTarget.DEFAULT_MAX_PARTITIONS);
    assertThat(withoutHint.numPartitionsHint()).isNull();

    PhysicalPartitionTarget withNullHint = sourceDefaults.withPipelineLimits(null);
    assertThat(withNullHint.maxPartitions())
        .isEqualTo(PhysicalPartitionTarget.DEFAULT_MAX_PARTITIONS);
    assertThat(withNullHint.numPartitionsHint()).isNull();
  }

  @Test
  public void testPhysicalPartitionMetadata_withMaxPartitionsHint() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder()
            .setOwner("O")
            .setTableName("T")
            .setApproxTableBytes(1024L)
            .build();
    assertThat(table.approxTableBytes()).isEqualTo(1024L);
    PhysicalPartitionTarget sourceDefaults =
        PhysicalPartitionTarget.builder()
            .setMinPartitionBytes(2 * MB)
            .setTargetPartitionBytes(16 * MB)
            .setMaxPartitionBytes(128 * MB)
            .setMaxPartitions(10L)
            .build();
    PhysicalPartitionMetadata metadata = PhysicalPartitionMetadata.create(table, sourceDefaults);
    assertThat(metadata.partitionStrategy()).isEqualTo(PartitionStrategy.PHYSICAL_PARTITION);
    assertThat(metadata.table()).isEqualTo(table);
    assertThat(metadata.target()).isEqualTo(sourceDefaults);

    PhysicalPartitionMetadata updated = metadata.withMaxPartitionsHint(32L);
    assertThat(updated.table()).isEqualTo(table);
    assertThat(updated.target().targetPartitionBytes()).isEqualTo(16 * MB);
    assertThat(updated.target().maxPartitions())
        .isEqualTo(PhysicalPartitionTarget.DEFAULT_MAX_PARTITIONS);
    assertThat(updated.target().numPartitionsHint()).isEqualTo(32L);

    PartitionMetadata customMetadata = () -> PartitionStrategy.PHYSICAL_PARTITION;
    assertThat(customMetadata.withMaxPartitionsHint(10L)).isSameInstanceAs(customMetadata);
  }

  @Test
  public void testAdapterDiscoveryDefault() throws Exception {
    DialectAdapter adapter = Mockito.mock(DialectAdapter.class, Mockito.CALLS_REAL_METHODS);

    assertThat(
            adapter.discoverPartitionMetadata(
                null, JdbcSchemaReference.builder().setDbName("db").build(), ImmutableList.of("T")))
        .isEmpty();
  }

  @Test
  public void testBuilderValidation() {
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalPartitionTarget.builder()
                .setMinPartitionBytes(0L)
                .setTargetPartitionBytes(32 * MB)
                .setMaxPartitionBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalPartitionTarget.builder()
                .setMinPartitionBytes(MB)
                .setTargetPartitionBytes(512 * MB)
                .setMaxPartitionBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalPartitionTarget.builder()
                .setMinPartitionBytes(64 * MB)
                .setTargetPartitionBytes(32 * MB)
                .setMaxPartitionBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> sampleSourceTarget().toBuilder().setMaxPartitions(0L).build());
    assertThrows(
        IllegalStateException.class,
        () -> sampleSourceTarget().toBuilder().setNumPartitionsHint(0L).build());
  }
}
