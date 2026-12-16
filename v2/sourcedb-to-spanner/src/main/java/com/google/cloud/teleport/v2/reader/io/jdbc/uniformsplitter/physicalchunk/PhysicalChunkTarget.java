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

import com.google.auto.value.AutoValue;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import javax.annotation.Nullable;

/**
 * Sizing rules for the physical chunks of a table.
 *
 * <p>The chunk size is computed from the table's real allocated size ({@code totalBytes}), as in
 * {@link #chunkBytes(long)}:
 *
 * <pre>
 *   target = numPartitions set ? CEIL(totalBytes / numPartitions) : targetChunkBytes
 *   chunk  = MAX( MIN( MAX(target, minChunkBytes), maxChunkBytes ), CEIL(totalBytes / maxChunks) )
 * </pre>
 *
 * <p>{@code numPartitions} is a hint, as on the primary key path: it sets the target count, which
 * is then kept within the minimum and maximum chunk size. The {@code maxChunks} cap wins over the
 * maximum chunk size, so a table never gets more than {@code maxChunks} chunks.
 */
@AutoValue
public abstract class PhysicalChunkTarget implements Serializable {

  /** 32 MB: about 16 to 18 seconds of reading per chunk. */
  public static final long DEFAULT_TARGET_CHUNK_BYTES = 32L * 1024 * 1024;

  /** 1 MB: below this, reads lose the benefit of large sequential reads. */
  public static final long DEFAULT_MIN_CHUNK_BYTES = 1024L * 1024;

  /** 256 MB: about 2 minutes of reading per chunk, well under the default undo retention. */
  public static final long DEFAULT_MAX_CHUNK_BYTES = 256L * 1024 * 1024;

  /** Guardrail on the number of chunks (work items) per table. */
  public static final long DEFAULT_MAX_CHUNKS = 500_000L;

  public abstract long targetChunkBytes();

  public abstract long minChunkBytes();

  public abstract long maxChunkBytes();

  public abstract long maxChunks();

  /** The user's numPartitions for the table, if set. A hint for the number of chunks. */
  @Nullable
  public abstract Long numPartitions();

  /**
   * Chunk size in bytes for a table with {@code totalBytes} of allocated storage. Dialect adapters
   * that compute the size inside their layout query must follow the same rules.
   */
  public long chunkBytes(long totalBytes) {
    long total = Math.max(0L, totalBytes);
    long target = (numPartitions() != null) ? ceilDiv(total, numPartitions()) : targetChunkBytes();
    long clamped = Math.min(Math.max(target, minChunkBytes()), maxChunkBytes());
    return Math.max(Math.max(clamped, ceilDiv(total, maxChunks())), 1L);
  }

  private static long ceilDiv(long a, long b) {
    return a / b + (a % b == 0 ? 0 : 1);
  }

  /** Default sizing, with an optional numPartitions hint ({@code null} or not positive: unset). */
  public static PhysicalChunkTarget withNumPartitions(@Nullable Long numPartitions) {
    return builder()
        .setNumPartitions((numPartitions != null && numPartitions > 0) ? numPartitions : null)
        .build();
  }

  /**
   * Returns a copy of these source chunk sizes with the pipeline's chunk cap ({@link
   * #DEFAULT_MAX_CHUNKS}) and the given {@code numPartitions} hint ({@code null} or not positive:
   * unset).
   */
  public PhysicalChunkTarget withPipelineLimits(@Nullable Long numPartitions) {
    return toBuilder()
        .setMaxChunks(DEFAULT_MAX_CHUNKS)
        .setNumPartitions((numPartitions != null && numPartitions > 0) ? numPartitions : null)
        .build();
  }

  public abstract Builder toBuilder();

  public static Builder builder() {
    return new AutoValue_PhysicalChunkTarget.Builder()
        .setTargetChunkBytes(DEFAULT_TARGET_CHUNK_BYTES)
        .setMinChunkBytes(DEFAULT_MIN_CHUNK_BYTES)
        .setMaxChunkBytes(DEFAULT_MAX_CHUNK_BYTES)
        .setMaxChunks(DEFAULT_MAX_CHUNKS)
        .setNumPartitions(null);
  }

  /** Builder for {@link PhysicalChunkTarget}. */
  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setTargetChunkBytes(long value);

    public abstract Builder setMinChunkBytes(long value);

    public abstract Builder setMaxChunkBytes(long value);

    public abstract Builder setMaxChunks(long value);

    public abstract Builder setNumPartitions(@Nullable Long value);

    abstract PhysicalChunkTarget autoBuild();

    public PhysicalChunkTarget build() {
      PhysicalChunkTarget target = autoBuild();
      Preconditions.checkState(
          target.minChunkBytes() > 0
              && target.minChunkBytes() <= target.targetChunkBytes()
              && target.targetChunkBytes() <= target.maxChunkBytes(),
          "Physical chunk sizes must satisfy 0 < min <= target <= max: %s",
          target);
      Preconditions.checkState(target.maxChunks() > 0, "maxChunks must be positive: %s", target);
      Preconditions.checkState(
          target.numPartitions() == null || target.numPartitions() > 0,
          "numPartitions must be positive if set: %s",
          target);
      return target;
    }
  }
}
