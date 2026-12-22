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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalchunk;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.DialectAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.SplitMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.SplitStrategy;
import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

/** Tests for {@link PhysicalChunkTarget}, {@link PhysicalChunkMetadata}, and adapter defaults. */
@RunWith(JUnit4.class)
public class PhysicalChunkTargetTest {

  private static final long MB = 1024L * 1024;
  private static final long TB = 1024L * 1024 * MB;

  private static PhysicalChunkTarget sampleSourceTarget() {
    return PhysicalChunkTarget.builder()
        .setMinChunkBytes(MB)
        .setTargetChunkBytes(32 * MB)
        .setMaxChunkBytes(256 * MB)
        .build();
  }

  @Test
  public void testPipelineDefaultsAndExplicitSourceSizes() {
    PhysicalChunkTarget target = sampleSourceTarget();

    assertThat(target.targetChunkBytes()).isEqualTo(32 * MB);
    assertThat(target.minChunkBytes()).isEqualTo(MB);
    assertThat(target.maxChunkBytes()).isEqualTo(256 * MB);
    assertThat(target.maxChunks()).isEqualTo(PhysicalChunkTarget.DEFAULT_MAX_CHUNKS);
    assertThat(target.numPartitions()).isNull();
  }

  @Test
  public void testSourceSizesAreRequired() {
    assertThrows(IllegalStateException.class, () -> PhysicalChunkTarget.builder().build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalChunkTarget.builder()
                .setMinChunkBytes(MB)
                .setTargetChunkBytes(32 * MB)
                .build());
  }

  @Test
  public void testNonPositiveNumPartitionsIsUnset() {
    PhysicalChunkTarget base = sampleSourceTarget();
    assertThat(base.withPipelineLimits(0L).numPartitions()).isNull();
    assertThat(base.withPipelineLimits(-1L).numPartitions()).isNull();
    assertThat(base.withPipelineLimits(7L).numPartitions()).isEqualTo(7L);
  }

  @Test
  public void testChunkBytes_targetChunkSize() {
    PhysicalChunkTarget target = sampleSourceTarget();

    // Small and empty tables keep the target chunk size (a table under 32 MB is one chunk).
    assertThat(target.chunkBytes(0L)).isEqualTo(32 * MB);
    assertThat(target.chunkBytes(10 * MB)).isEqualTo(32 * MB);
    // Up to about 16 TB, the target chunk size gives at most 500,000 chunks.
    assertThat(target.chunkBytes(10 * TB)).isEqualTo(32 * MB);
  }

  @Test
  public void testChunkBytes_capGrowsChunksOfLargeTables() {
    PhysicalChunkTarget target = sampleSourceTarget();

    long chunkBytes = target.chunkBytes(20 * TB);

    // 20 TB / 500,000, about 42 MB.
    assertThat(chunkBytes).isEqualTo((20 * TB + 499_999) / 500_000);
    assertThat((20 * TB + chunkBytes - 1) / chunkBytes).isAtMost(500_000L);
  }

  @Test
  public void testChunkBytes_capWinsOverMaxChunkSize() {
    PhysicalChunkTarget target = sampleSourceTarget();

    long chunkBytes = target.chunkBytes(200 * TB);

    assertThat(chunkBytes).isGreaterThan(256 * MB);
    assertThat((200 * TB + chunkBytes - 1) / chunkBytes).isAtMost(500_000L);
  }

  @Test
  public void testChunkBytes_numPartitionsIsAHintWithinLimits() {
    PhysicalChunkTarget base = sampleSourceTarget();
    // 10 GB in 40 partitions: 256 MB chunks.
    assertThat(base.withPipelineLimits(40L).chunkBytes(10L * 1024 * MB)).isEqualTo(256 * MB);
    // 1 TB in 10 partitions would be 100 GB chunks: kept at the 256 MB maximum.
    assertThat(base.withPipelineLimits(10L).chunkBytes(TB)).isEqualTo(256 * MB);
    // 10 MB in 1,000 partitions would be 10 KB chunks: kept at the 1 MB minimum.
    assertThat(base.withPipelineLimits(1000L).chunkBytes(10 * MB)).isEqualTo(MB);
    // 1 GB in 64 partitions: 16 MB chunks.
    assertThat(base.withPipelineLimits(64L).chunkBytes(1024 * MB)).isEqualTo(16 * MB);
  }

  @Test
  public void testChunkBytes_largeTotalBytesDoesNotOverflow() {
    PhysicalChunkTarget target = sampleSourceTarget();

    long chunkBytes = target.chunkBytes(Long.MAX_VALUE);
    long expected = Long.MAX_VALUE / 500_000L + (Long.MAX_VALUE % 500_000L == 0 ? 0 : 1);
    assertThat(chunkBytes).isEqualTo(expected);
    assertThat(target.withPipelineLimits(2L).chunkBytes(Long.MAX_VALUE)).isEqualTo(expected);
  }

  @Test
  public void testWithPipelineLimits_keepsSourceSizesAndAppliesPipelineCapAndHint() {
    PhysicalChunkTarget sourceDefaults =
        PhysicalChunkTarget.builder()
            .setMinChunkBytes(2 * MB)
            .setTargetChunkBytes(16 * MB)
            .setMaxChunkBytes(128 * MB)
            .setMaxChunks(10L)
            .build();

    PhysicalChunkTarget withHint = sourceDefaults.withPipelineLimits(64L);
    assertThat(withHint.minChunkBytes()).isEqualTo(2 * MB);
    assertThat(withHint.targetChunkBytes()).isEqualTo(16 * MB);
    assertThat(withHint.maxChunkBytes()).isEqualTo(128 * MB);
    assertThat(withHint.maxChunks()).isEqualTo(PhysicalChunkTarget.DEFAULT_MAX_CHUNKS);
    assertThat(withHint.numPartitions()).isEqualTo(64L);

    PhysicalChunkTarget withoutHint = sourceDefaults.withPipelineLimits(0L);
    assertThat(withoutHint.maxChunks()).isEqualTo(PhysicalChunkTarget.DEFAULT_MAX_CHUNKS);
    assertThat(withoutHint.numPartitions()).isNull();

    PhysicalChunkTarget withNullHint = sourceDefaults.withPipelineLimits(null);
    assertThat(withNullHint.maxChunks()).isEqualTo(PhysicalChunkTarget.DEFAULT_MAX_CHUNKS);
    assertThat(withNullHint.numPartitions()).isNull();
  }

  @Test
  public void testPhysicalChunkMetadata_withMaxPartitionsHint() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("O").setTableName("T").setApproxBytes(1024L).build();
    PhysicalChunkTarget sourceDefaults =
        PhysicalChunkTarget.builder()
            .setMinChunkBytes(2 * MB)
            .setTargetChunkBytes(16 * MB)
            .setMaxChunkBytes(128 * MB)
            .setMaxChunks(10L)
            .build();
    PhysicalChunkMetadata metadata = PhysicalChunkMetadata.create(table, sourceDefaults);
    assertThat(metadata.splitStrategy()).isEqualTo(SplitStrategy.PHYSICAL_CHUNK);
    assertThat(metadata.table()).isEqualTo(table);
    assertThat(metadata.target()).isEqualTo(sourceDefaults);

    PhysicalChunkMetadata updated = metadata.withMaxPartitionsHint(32L);
    assertThat(updated.table()).isEqualTo(table);
    assertThat(updated.target().targetChunkBytes()).isEqualTo(16 * MB);
    assertThat(updated.target().maxChunks()).isEqualTo(PhysicalChunkTarget.DEFAULT_MAX_CHUNKS);
    assertThat(updated.target().numPartitions()).isEqualTo(32L);

    SplitMetadata customMetadata = () -> SplitStrategy.PHYSICAL_CHUNK;
    assertThat(customMetadata.withMaxPartitionsHint(10L)).isSameInstanceAs(customMetadata);
  }

  @Test
  public void testAdapterDiscoveryDefault() throws Exception {
    DialectAdapter adapter = Mockito.mock(DialectAdapter.class, Mockito.CALLS_REAL_METHODS);

    assertThat(
            adapter.discoverSplitMetadata(
                null, JdbcSchemaReference.builder().setDbName("db").build(), ImmutableList.of("T")))
        .isEmpty();
  }

  @Test
  public void testBuilderValidation() {
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalChunkTarget.builder()
                .setMinChunkBytes(0L)
                .setTargetChunkBytes(32 * MB)
                .setMaxChunkBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalChunkTarget.builder()
                .setMinChunkBytes(MB)
                .setTargetChunkBytes(512 * MB)
                .setMaxChunkBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            PhysicalChunkTarget.builder()
                .setMinChunkBytes(64 * MB)
                .setTargetChunkBytes(32 * MB)
                .setMaxChunkBytes(256 * MB)
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> sampleSourceTarget().toBuilder().setMaxChunks(0L).build());
    assertThrows(
        IllegalStateException.class,
        () -> sampleSourceTarget().toBuilder().setNumPartitions(0L).build());
  }
}
