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
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import javax.annotation.Nullable;

/**
 * {@link PartitionMetadata} for tables read with {@link PartitionStrategy#PHYSICAL_PARTITION}.
 * Combines what discovery found about the table ({@link #table()}) with its partition sizing rules
 * ({@link #target()}).
 */
@AutoValue
public abstract class PhysicalPartitionMetadata implements PartitionMetadata {

  /** What discovery found about the table. */
  public abstract PhysicalPartitionTable table();

  /** Partition sizing rules for the table (source defaults combined with pipeline limits). */
  public abstract PhysicalPartitionTarget target();

  @Override
  public PartitionStrategy partitionStrategy() {
    return PartitionStrategy.PHYSICAL_PARTITION;
  }

  @Override
  public PhysicalPartitionMetadata withMaxPartitionsHint(@Nullable Long maxPartitions) {
    return create(table(), target().withPipelineLimits(maxPartitions));
  }

  public static PhysicalPartitionMetadata create(
      PhysicalPartitionTable table, PhysicalPartitionTarget target) {
    return new AutoValue_PhysicalPartitionMetadata(table, target);
  }
}
