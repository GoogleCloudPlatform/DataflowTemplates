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

import java.io.Serializable;
import javax.annotation.Nullable;

/**
 * Strategy-specific metadata discovered for a table that uses a {@link PartitionStrategy} other
 * than the default {@link PartitionStrategy#PRIMARY_KEY}.
 *
 * <p>Attached to {@link TableSplitSpecification#partitionMetadata()} during discovery and consumed
 * by the dialect adapter when planning and reading partitions.
 */
public interface PartitionMetadata extends Serializable {

  /** The partitioning strategy this metadata belongs to. */
  PartitionStrategy partitionStrategy();

  /**
   * Returns a copy of this metadata with the pipeline's per-table {@code maxPartitions} hint
   * applied, if applicable to this strategy.
   */
  default PartitionMetadata withMaxPartitionsHint(@Nullable Long maxPartitions) {
    return this;
  }
}
