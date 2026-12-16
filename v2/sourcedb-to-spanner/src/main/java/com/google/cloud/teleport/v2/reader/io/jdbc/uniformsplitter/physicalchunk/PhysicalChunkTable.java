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
import java.io.Serializable;

/**
 * What discovery found about a table that can be read by physical chunks. Passed back to the
 * dialect adapter when its chunks are planned.
 */
@AutoValue
public abstract class PhysicalChunkTable implements Serializable {

  /** Owner (schema) of the table, exactly as stored in the database's metadata (not quoted). */
  public abstract String owner();

  /** Name of the table, exactly as stored in the database's metadata (not quoted). */
  public abstract String tableName();

  /** Approximate size of the table's data in bytes from statistics, or 0 if unknown. */
  public abstract long approxBytes();

  public static Builder builder() {
    return new AutoValue_PhysicalChunkTable.Builder().setApproxBytes(0L);
  }

  /** Builder for {@link PhysicalChunkTable}. */
  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setOwner(String value);

    public abstract Builder setTableName(String value);

    public abstract Builder setApproxBytes(long value);

    public abstract PhysicalChunkTable build();
  }
}
