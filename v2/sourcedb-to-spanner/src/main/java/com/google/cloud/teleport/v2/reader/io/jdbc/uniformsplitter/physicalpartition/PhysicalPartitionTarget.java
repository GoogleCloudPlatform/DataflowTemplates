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

import com.google.auto.value.AutoValue;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import javax.annotation.Nullable;

/**
 * Sizing rules for the physical partitions of a table.
 *
 * <p>Partition size bounds ({@link #minPartitionBytes()}, {@link #targetPartitionBytes()}, {@link
 * #maxPartitionBytes()}) are defined by each source dialect adapter (because optimal read sizes and
 * long-query limits depend on the source database). The partition cap ({@link
 * #DEFAULT_MAX_PARTITIONS}) and optional {@link #numPartitionsHint()} belong to the pipeline and
 * are applied via {@link #withPipelineLimits(Long)}.
 *
 * <p>The partition size is computed from the table's real allocated size ({@code totalTableBytes}),
 * as in {@link #partitionBytes(long)}:
 *
 * <pre>
 *   target    = numPartitionsHint set ? CEIL(totalTableBytes / numPartitionsHint)
 *                                     : targetPartitionBytes
 *   partition = MAX(
 *                 MIN(MAX(target, minPartitionBytes), maxPartitionBytes),
 *                 CEIL(totalTableBytes / maxPartitions))
 * </pre>
 *
 * <p>{@code numPartitionsHint} is a hint, as on the primary key path: it sets the target count,
 * which is then kept within the minimum and maximum partition size. The {@code maxPartitions} cap
 * wins over the maximum partition size, so a table never gets more than {@code maxPartitions}
 * partitions.
 */
@AutoValue
public abstract class PhysicalPartitionTarget implements Serializable {

  /** Pipeline guardrail on the number of physical partitions (work items) per table. */
  public static final long DEFAULT_MAX_PARTITIONS = 500_000L;

  public abstract long targetPartitionBytes();

  public abstract long minPartitionBytes();

  public abstract long maxPartitionBytes();

  /** Guardrail cap on the total number of physical partitions per table. */
  public abstract long maxPartitions();

  /** The user's numPartitions for the table, if set. A hint for the number of partitions. */
  @Nullable
  public abstract Long numPartitionsHint();

  /**
   * Partition size in bytes for a table with {@code totalTableBytes} of allocated storage. Dialect
   * adapters that compute the size inside their layout query must follow the same rules.
   */
  public long partitionBytes(long totalTableBytes) {
    long total = Math.max(0L, totalTableBytes);
    long target =
        (numPartitionsHint() != null)
            ? ceilDiv(total, numPartitionsHint())
            : targetPartitionBytes();
    long clamped = Math.min(Math.max(target, minPartitionBytes()), maxPartitionBytes());
    return Math.max(Math.max(clamped, ceilDiv(total, maxPartitions())), 1L);
  }

  private static long ceilDiv(long a, long b) {
    return a / b + (a % b == 0 ? 0 : 1);
  }

  /**
   * Returns a copy of these source partition sizes with the pipeline's partition cap ({@link
   * #DEFAULT_MAX_PARTITIONS}) and the given {@code numPartitionsHint} ({@code null} or not
   * positive: unset).
   */
  public PhysicalPartitionTarget withPipelineLimits(@Nullable Long numPartitionsHint) {
    return toBuilder()
        .setMaxPartitions(DEFAULT_MAX_PARTITIONS)
        .setNumPartitionsHint(
            (numPartitionsHint != null && numPartitionsHint > 0) ? numPartitionsHint : null)
        .build();
  }

  public abstract Builder toBuilder();

  /**
   * Returns a builder with pipeline defaults ({@link #DEFAULT_MAX_PARTITIONS} and unset {@code
   * numPartitionsHint}). Callers must explicitly set source-specific {@code minPartitionBytes},
   * {@code targetPartitionBytes}, and {@code maxPartitionBytes}.
   */
  public static Builder builder() {
    return new AutoValue_PhysicalPartitionTarget.Builder()
        .setMaxPartitions(DEFAULT_MAX_PARTITIONS)
        .setNumPartitionsHint(null);
  }

  /** Builder for {@link PhysicalPartitionTarget}. */
  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setTargetPartitionBytes(long value);

    public abstract Builder setMinPartitionBytes(long value);

    public abstract Builder setMaxPartitionBytes(long value);

    public abstract Builder setMaxPartitions(long value);

    public abstract Builder setNumPartitionsHint(@Nullable Long value);

    abstract PhysicalPartitionTarget autoBuild();

    public PhysicalPartitionTarget build() {
      PhysicalPartitionTarget target = autoBuild();
      Preconditions.checkState(
          target.minPartitionBytes() > 0
              && target.minPartitionBytes() <= target.targetPartitionBytes()
              && target.targetPartitionBytes() <= target.maxPartitionBytes(),
          "Physical partition sizes must satisfy 0 < min <= target <= max: %s",
          target);
      Preconditions.checkState(
          target.maxPartitions() > 0, "maxPartitions must be positive: %s", target);
      Preconditions.checkState(
          target.numPartitionsHint() == null || target.numPartitionsHint() > 0,
          "numPartitionsHint must be positive if set: %s",
          target);
      return target;
    }
  }
}
