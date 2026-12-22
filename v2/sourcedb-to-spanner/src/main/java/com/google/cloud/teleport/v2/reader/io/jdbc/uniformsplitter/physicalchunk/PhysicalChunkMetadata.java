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
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.SplitMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.SplitStrategy;
import javax.annotation.Nullable;

/**
 * {@link SplitMetadata} for tables read with {@link SplitStrategy#PHYSICAL_CHUNK}. Combines what
 * discovery found about the table ({@link #table()}) with its chunk sizing rules ({@link
 * #target()}).
 */
@AutoValue
public abstract class PhysicalChunkMetadata implements SplitMetadata {

  /** What discovery found about the table. */
  public abstract PhysicalChunkTable table();

  /** Chunk sizing rules for the table (source defaults combined with pipeline limits). */
  public abstract PhysicalChunkTarget target();

  @Override
  public SplitStrategy splitStrategy() {
    return SplitStrategy.PHYSICAL_CHUNK;
  }

  @Override
  public PhysicalChunkMetadata withMaxPartitionsHint(@Nullable Long maxPartitions) {
    return create(table(), target().withPipelineLimits(maxPartitions));
  }

  public static PhysicalChunkMetadata create(PhysicalChunkTable table, PhysicalChunkTarget target) {
    return new AutoValue_PhysicalChunkMetadata(table, target);
  }
}
