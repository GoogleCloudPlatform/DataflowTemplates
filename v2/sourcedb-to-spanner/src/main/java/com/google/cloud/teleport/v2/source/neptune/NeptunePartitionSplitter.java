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
package com.google.cloud.teleport.v2.source.neptune;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import java.io.Serializable;
import javax.annotation.Nullable;

/**
 * Generates logical ID-range partitions for parallel reading of Neptune Property Graph vertices and
 * edges.
 *
 * <p>Neptune stores vertex and edge IDs as UTF-8 strings (often UUIDs or alphanumeric keys). When
 * {@code numPartitions <= 1}, a single unbounded full-scan partition is returned. When {@code
 * numPartitions > 1}, the printable ASCII ID keyspace is partitioned into contiguous half-open
 * ranges {@code [startIdInclusive, endIdExclusive)} so Dataflow workers can scan slices in parallel
 * without overlap or gaps.
 */
public final class NeptunePartitionSplitter {

  private static final int MIN_PRINTABLE_ASCII = 33; // '!'
  private static final int MAX_PRINTABLE_ASCII = 126; // '~'

  private NeptunePartitionSplitter() {}

  /** Represents a single key-range partition over string IDs. */
  @AutoValue
  public abstract static class NeptunePartition implements Serializable {

    public abstract int partitionIndex();

    public abstract int totalPartitions();

    @Nullable
    public abstract String startIdInclusive();

    @Nullable
    public abstract String endIdExclusive();

    public static NeptunePartition create(
        int partitionIndex,
        int totalPartitions,
        @Nullable String startIdInclusive,
        @Nullable String endIdExclusive) {
      return new AutoValue_NeptunePartitionSplitter_NeptunePartition(
          partitionIndex, totalPartitions, startIdInclusive, endIdExclusive);
    }
  }

  /** Splits the Neptune ID space into {@code numPartitions} non-overlapping contiguous ranges. */
  public static ImmutableList<NeptunePartition> split(@Nullable Integer numPartitions) {
    if (numPartitions == null || numPartitions <= 1) {
      return ImmutableList.of(NeptunePartition.create(0, 1, null, null));
    }

    int effectivePartitions =
        Math.min(numPartitions, (MAX_PRINTABLE_ASCII - MIN_PRINTABLE_ASCII) + 1);
    ImmutableList.Builder<NeptunePartition> partitions = ImmutableList.builder();
    double step = (double) (MAX_PRINTABLE_ASCII - MIN_PRINTABLE_ASCII + 1) / effectivePartitions;

    String previousBoundary = null;
    for (int i = 0; i < effectivePartitions; i++) {
      String nextBoundary =
          (i == effectivePartitions - 1)
              ? null
              : String.valueOf((char) (MIN_PRINTABLE_ASCII + (int) Math.round((i + 1) * step)));
      partitions.add(
          NeptunePartition.create(i, effectivePartitions, previousBoundary, nextBoundary));
      previousBoundary = nextBoundary;
    }
    return partitions.build();
  }
}
