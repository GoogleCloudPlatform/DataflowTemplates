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
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchema;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableReference;
import com.google.cloud.teleport.v2.source.neptune.NeptuneSchemaDiscovery.DiscoveredExportMetadata;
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

/** {@link IoWrapper} implementation for AWS {@code neptune-export} CSV datasets. */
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
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    SourceSchemaReference schemaReference =
        SourceSchemaReference.ofNeptune(
            NeptuneSchemaReference.builder()
                .setGraphName(config.getGraphName())
                .setExportDirectory(config.getExportDirectory())
                .build());

    NeptuneSchemaDiscovery schemaDiscovery = new NeptuneSchemaDiscovery();
    DiscoveredExportMetadata exportMetadata =
        schemaDiscovery.discoverExportMetadata(neptuneDataSource);
    ImmutableList<String> discoveredLabels = exportMetadata.allLabels();
    ImmutableSet<String> existingLabels = ImmutableSet.copyOf(discoveredLabels);

    ImmutableList<String> tablesToRead =
        sourceTables.isEmpty()
            ? discoveredLabels
            : sourceTables.stream()
                .filter(existingLabels::contains)
                .collect(ImmutableList.toImmutableList());

    LOG.info(
        "Neptune CSV IO Wrapper: requestedTables={}, discoveredLabels={}, tablesToRead={}",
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
          NeptuneSchemaDiscovery.buildHybridTableSpec(
              tableName, spannerDdl, schemaMapper, neptuneDataSource, exportMetadata);
      sourceSchemaBuilder.addTableSchema(tableSpec.sourceTableSchema());

      SourceTableReference tableReference =
          SourceTableReference.builder()
              .setSourceSchemaReference(schemaReference)
              .setSourceTableName(tableName)
              .setSourceTableSchemaUUID(tableSpec.sourceTableSchema().tableSchemaUUID())
              .build();
      readersBuilder.put(
          ImmutableList.of(tableReference),
          new NeptuneCsvTableReaderTransform(schemaReference, tableSpec, waitOnSignal));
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
