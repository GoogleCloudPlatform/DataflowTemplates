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

import com.google.cloud.teleport.v2.options.SourceDbToSpannerOptions;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapping;
import com.google.cloud.teleport.v2.source.ISrcToSpSourceConnector;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.SourceConnectionConfig;
import com.google.cloud.teleport.v2.spanner.migrations.spanner.SpannerSchema;
import com.google.cloud.teleport.v2.templates.DbConfigContainerDefaultImpl;
import com.google.cloud.teleport.v2.templates.PipelineController;
import com.google.common.collect.ImmutableMap;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;

/** Amazon Neptune Property Graph implementation of {@link ISrcToSpSourceConnector}. */
public class NeptuneSrcToSpSourceConnector implements ISrcToSpSourceConnector {

  @Override
  public String getSourceType() {
    return Constants.NEPTUNE_SOURCE_TYPE;
  }

  @Override
  public String getDlqSourceType() {
    // TODO - fix the DLQ handling to remove this workaround (same as Cassandra).
    return Constants.MYSQL_SOURCE_TYPE;
  }

  /** Returns the Neptune Property Graph datatype mapping to unified Avro types. */
  public ImmutableMap<String, UnifiedTypeMapping> getTypeMapping() {
    return NeptuneMappingsProvider.getMapping();
  }

  @Override
  public PipelineResult executeMigration(
      SourceDbToSpannerOptions options,
      SourceConnectionConfig sourceConnectionConfig,
      Pipeline pipeline,
      SpannerConfig spannerConfig) {
    Ddl ddl = SpannerSchema.getInformationSchemaAsDdl(spannerConfig);
    ISchemaMapper schemaMapper = PipelineController.getSchemaMapper(options, ddl);
    return PipelineController.executeMigrationForDbConfigContainer(
        options,
        pipeline,
        spannerConfig,
        new DbConfigContainerDefaultImpl(
            NeptuneIOWrapperFactory.fromConfig(
                sourceConnectionConfig,
                options.getNumPartitions(),
                options.getFetchSize(),
                options.getMaxConnections(),
                ddl,
                schemaMapper)),
        ddl);
  }
}
