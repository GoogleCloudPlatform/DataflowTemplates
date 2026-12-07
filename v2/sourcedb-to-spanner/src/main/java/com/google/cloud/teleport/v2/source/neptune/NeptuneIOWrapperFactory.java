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
import com.google.cloud.teleport.v2.reader.IoWrapperFactory;
import com.google.cloud.teleport.v2.reader.io.IoWrapper;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.SourceConnectionConfig;
import com.google.common.base.Preconditions;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.beam.sdk.transforms.Wait.OnSignal;

/** {@link IoWrapperFactory} for creating {@link NeptuneIoWrapper} instances per migration level. */
@AutoValue
public abstract class NeptuneIOWrapperFactory implements IoWrapperFactory {

  public abstract NeptuneDataSource neptuneDataSource();

  public abstract Ddl spannerDdl();

  public abstract ISchemaMapper schemaMapper();

  public static NeptuneIOWrapperFactory fromConfig(
      SourceConnectionConfig sourceConnectionConfig,
      @Nullable Integer numPartitions,
      @Nullable Integer fetchSize,
      @Nullable Integer maxConnections,
      Ddl spannerDdl,
      ISchemaMapper schemaMapper) {
    Preconditions.checkArgument(
        sourceConnectionConfig instanceof NeptuneConnectionConfig,
        "Expected NeptuneConnectionConfig but got: %s",
        sourceConnectionConfig == null ? "null" : sourceConnectionConfig.getClass().getName());
    NeptuneDataSource dataSource =
        NeptuneDataSource.fromConfig(
            (NeptuneConnectionConfig) sourceConnectionConfig,
            numPartitions,
            fetchSize,
            maxConnections);
    return new AutoValue_NeptuneIOWrapperFactory(dataSource, spannerDdl, schemaMapper);
  }

  @Override
  public IoWrapper getIOWrapper(List<String> sourceTables, @Nullable OnSignal<?> waitOnSignal) {
    return new NeptuneIoWrapper(
        neptuneDataSource(), sourceTables, spannerDdl(), schemaMapper(), waitOnSignal);
  }
}
