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
package com.google.cloud.teleport.v2.source.jdbc;

import com.google.cloud.teleport.v2.options.SourceDbToSpannerOptions;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.JdbcIOWrapperConfig;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.SQLDialect;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMappingsProvider;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapping;
import com.google.cloud.teleport.v2.source.ISrcToSpSourceConnector;
import com.google.cloud.teleport.v2.spanner.migrations.shard.Shard;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.JdbcShardConfig;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.SourceConnectionConfig;
import com.google.cloud.teleport.v2.templates.DbConfigContainer;
import com.google.cloud.teleport.v2.templates.PipelineController;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Abstract class for JDBC source connectors. Handles sharded vs single instance migration. */
public abstract class AbstractJdbcSrcToSpSourceConnector implements ISrcToSpSourceConnector {

  private static final Logger LOG =
      LoggerFactory.getLogger(AbstractJdbcSrcToSpSourceConnector.class);

  @Override
  public PipelineResult executeMigration(
      SourceDbToSpannerOptions options,
      SourceConnectionConfig sourceConnectionConfig,
      Pipeline pipeline,
      SpannerConfig spannerConfig) {
    Preconditions.checkArgument(
        (sourceConnectionConfig instanceof JdbcShardConfig),
        "Source config is not type of JdbcShardConfig.");
    DbConfigContainer dbConfigContainer;
    List<Shard> shards = ((JdbcShardConfig) sourceConnectionConfig).getShardConfigs();
    if (shards.size() > 1) {
      // TODO
      // Merge logical shards into 1 physical shard
      // Populate completion per shard
      // Take connection properties map
      // Write to common DLQ ?
      SQLDialect sqlDialect = SQLDialect.valueOf(options.getSourceDbDialect());

      LOG.info(
          "running migration for {} shards: {}",
          shards.stream().count(),
          shards.stream().map(Shard::getHost).collect(Collectors.toList()));
      dbConfigContainer = new ShardedJdbcDbConfigContainer(shards, sqlDialect, options);
    } else {
      dbConfigContainer = new SingleInstanceJdbcDbConfigContainer(options, shards.get(0));
    }
    return PipelineController.executeMigrationForDbConfigContainer(
        options, pipeline, spannerConfig, dbConfigContainer);
  }

  /** Gets the JDBC value mappings provider. */
  public abstract JdbcValueMappingsProvider getJdbcValueMappingsProvider();

  /** Gets the JDBC IO wrapper configuration builder with source-specific defaults. */
  public abstract JdbcIOWrapperConfig.Builder getJdbcIOWrapperConfigBuilder();

  /**
   * Gets the JDBC IO wrapper configuration builder with source-specific defaults for a shard
   * namespace.
   */
  public JdbcIOWrapperConfig.Builder getJdbcIOWrapperConfigBuilder(String namespace) {
    return getJdbcIOWrapperConfigBuilder();
  }

  // TODO(vardhanvthigle): Standardize for Css.
  /** Gets the SourceSchemaReference. */
  public abstract SourceSchemaReference getSourceSchemaReference(String dbName, String namespace);

  /** Gets the JDBC URL with source-specific properties added. */
  public abstract String getJdbcUrl(
      String host,
      int port,
      String dbName,
      String connectionProperties,
      String namespace,
      Integer fetchSize);

  /** Gets the type mapping for the source database. */
  public abstract ImmutableMap<String, UnifiedTypeMapping> getTypeMapping();
}
