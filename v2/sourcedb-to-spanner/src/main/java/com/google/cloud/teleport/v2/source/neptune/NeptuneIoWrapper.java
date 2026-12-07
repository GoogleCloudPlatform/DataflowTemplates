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

import com.google.cloud.teleport.v2.reader.io.IoWrapper;
import com.google.cloud.teleport.v2.reader.io.datasource.DataSource;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SchemaDiscovery;
import com.google.cloud.teleport.v2.reader.io.schema.SchemaDiscoveryImpl;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchema;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableReference;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.Wait.OnSignal;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** {@link IoWrapper} implementation for Amazon Neptune Property Graph sources. */
public final class NeptuneIoWrapper implements IoWrapper {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneIoWrapper.class);

  private final SourceSchema sourceSchema;
  private final ImmutableMap<
          ImmutableList<SourceTableReference>, PTransform<PBegin, PCollection<SourceRow>>>
      tableReaders;

  public NeptuneIoWrapper(
      NeptuneDataSource neptuneDataSource,
      List<String> sourceTables,
      Ddl spannerDdl,
      ISchemaMapper schemaMapper,
      @Nullable OnSignal<?> waitOnSignal) {
    this(
        neptuneDataSource,
        sourceTables,
        spannerDdl,
        schemaMapper,
        waitOnSignal,
        new SchemaDiscoveryImpl(
            new NeptuneSchemaDiscovery(),
            NeptuneConfigDefaults.DEFAULT_NEPTUNE_SCHEMA_DISCOVERY_BACKOFF));
  }

  NeptuneIoWrapper(
      NeptuneDataSource neptuneDataSource,
      List<String> sourceTables,
      Ddl spannerDdl,
      ISchemaMapper schemaMapper,
      @Nullable OnSignal<?> waitOnSignal,
      SchemaDiscovery schemaDiscovery) {
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    DataSource dataSource = DataSource.ofNeptune(neptuneDataSource);
    SourceSchemaReference schemaReference =
        SourceSchemaReference.ofNeptune(
            NeptuneSchemaReference.builder()
                .setGraphName(config.getGraphName())
                .setHost(config.getHost())
                .setPort(config.getPort())
                .build());

    ImmutableList<String> discoveredLabels =
        schemaDiscovery.discoverTables(dataSource, schemaReference);
    ImmutableSet<String> existingLabels = ImmutableSet.copyOf(discoveredLabels);

    ImmutableList<String> tablesToRead =
        sourceTables.isEmpty()
            ? discoveredLabels
            : sourceTables.stream()
                .filter(existingLabels::contains)
                .collect(ImmutableList.toImmutableList());

    LOG.info(
        "Neptune IO Wrapper: requestedTables={}, discoveredLabels={}, tablesToRead={}",
        sourceTables,
        discoveredLabels,
        tablesToRead);

    SourceSchema.Builder sourceSchemaBuilder =
        SourceSchema.builder().setSchemaReference(schemaReference);
    ImmutableMap.Builder<
            ImmutableList<SourceTableReference>, PTransform<PBegin, PCollection<SourceRow>>>
        readersBuilder = ImmutableMap.builder();

    for (String tableName : tablesToRead) {
      NeptuneTableSpec tableSpec =
          NeptuneSchemaDiscovery.buildHybridTableSpec(tableName, spannerDdl, schemaMapper, config);
      sourceSchemaBuilder.addTableSchema(tableSpec.sourceTableSchema());

      SourceTableReference tableReference =
          SourceTableReference.builder()
              .setSourceSchemaReference(schemaReference)
              .setSourceTableName(tableName)
              .setSourceTableSchemaUUID(tableSpec.sourceTableSchema().tableSchemaUUID())
              .build();
      readersBuilder.put(
          ImmutableList.of(tableReference),
          new NeptuneTableReaderTransform(
              neptuneDataSource, schemaReference, tableSpec, waitOnSignal));
    }

    this.sourceSchema = sourceSchemaBuilder.build();
    this.tableReaders = readersBuilder.build();
  }

  @Override
  public ImmutableMap<
          ImmutableList<SourceTableReference>, PTransform<PBegin, PCollection<SourceRow>>>
      getTableReaders() {
    return tableReaders;
  }

  @Override
  public ImmutableList<SourceSchema> discoverTableSchema() {
    return ImmutableList.of(sourceSchema);
  }
}
