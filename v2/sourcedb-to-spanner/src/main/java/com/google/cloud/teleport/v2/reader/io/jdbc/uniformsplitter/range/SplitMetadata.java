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
 * Strategy-specific metadata discovered for a table that uses a {@link SplitStrategy} other than
 * the default {@link SplitStrategy#COLUMN_RANGE}.
 *
 * <p>Attached to {@link TableSplitSpecification#splitMetadata()} during discovery and consumed by
 * the dialect adapter when planning and reading ranges.
 */
public interface SplitMetadata extends Serializable {

  /** The splitting strategy this metadata belongs to. */
  SplitStrategy splitStrategy();

  /**
   * Returns a copy of this metadata with the pipeline's per-table {@code maxPartitions} hint
   * applied, if applicable to this strategy.
   */
  default SplitMetadata withMaxPartitionsHint(@Nullable Long maxPartitions) {
    return this;
  }
}
