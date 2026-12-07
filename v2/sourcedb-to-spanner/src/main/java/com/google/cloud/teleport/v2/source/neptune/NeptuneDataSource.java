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
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import java.io.Serializable;
import javax.annotation.Nullable;

/** Serializable data source descriptor for an Amazon Neptune Property Graph cluster. */
@AutoValue
public abstract class NeptuneDataSource implements Serializable {

  public abstract NeptuneConnectionConfig connectionConfig();

  @Nullable
  public abstract Integer numPartitions();

  public abstract int fetchSize();

  public abstract int maxConnections();

  public static Builder builder() {
    return new AutoValue_NeptuneDataSource.Builder()
        .setFetchSize(NeptuneConfigDefaults.DEFAULT_FETCH_SIZE)
        .setMaxConnections(NeptuneConfigDefaults.DEFAULT_MAX_CONNECTIONS);
  }

  public static NeptuneDataSource fromConfig(
      NeptuneConnectionConfig config,
      @Nullable Integer numPartitions,
      @Nullable Integer fetchSizeOverride,
      @Nullable Integer maxConnectionsOverride) {
    int resolvedFetchSize =
        (fetchSizeOverride != null && fetchSizeOverride > 0)
            ? fetchSizeOverride
            : (config.getFetchSize() > 0
                ? config.getFetchSize()
                : NeptuneConfigDefaults.DEFAULT_FETCH_SIZE);
    int resolvedMaxConnections =
        (maxConnectionsOverride != null && maxConnectionsOverride > 0)
            ? maxConnectionsOverride
            : (config.getMaxConnections() > 0
                ? config.getMaxConnections()
                : NeptuneConfigDefaults.DEFAULT_MAX_CONNECTIONS);
    return builder()
        .setConnectionConfig(config)
        .setNumPartitions(numPartitions)
        .setFetchSize(resolvedFetchSize)
        .setMaxConnections(resolvedMaxConnections)
        .build();
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setConnectionConfig(NeptuneConnectionConfig value);

    public abstract Builder setNumPartitions(@Nullable Integer value);

    public abstract Builder setFetchSize(int value);

    public abstract Builder setMaxConnections(int value);

    public abstract NeptuneDataSource build();
  }
}
