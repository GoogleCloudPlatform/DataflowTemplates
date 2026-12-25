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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.reader.io.datasource.DataSource;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.schema.RetriableSchemaDiscovery;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.source.neptune.NeptuneCsvParser.ColumnRole;
import com.google.cloud.teleport.v2.source.neptune.NeptuneCsvParser.CsvColumnHeader;
import com.google.cloud.teleport.v2.source.neptune.NeptuneTableSpec.EntityKind;
import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.IndexColumn;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.EmptyMatchTreatment;
import org.apache.beam.sdk.io.fs.MatchResult;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Schema discovery implementation for AWS {@code neptune-export} CSV datasets.
 *
 * <p>Reads {@code config.json} (when present in the export directory) or inspects CSV files under
 * {@code nodes/} and {@code edges/} to discover labels, and constructs static per-label {@link
 * SourceTableSchema} objects using the DDL-driven hybrid schema model.
 */
public final class NeptuneSchemaDiscovery implements RetriableSchemaDiscovery {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneSchemaDiscovery.class);
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  /** Holds discovered vertex and edge label sets from a {@code neptune-export} dataset. */
  public static final class DiscoveredExportMetadata {
    private final Set<String> vertexLabels;
    private final Set<String> edgeLabels;

    public DiscoveredExportMetadata(Set<String> vertexLabels, Set<String> edgeLabels) {
      this.vertexLabels = vertexLabels;
      this.edgeLabels = edgeLabels;
    }

    public Set<String> vertexLabels() {
      return vertexLabels;
    }

    public Set<String> edgeLabels() {
      return edgeLabels;
    }

    public ImmutableList<String> allLabels() {
      Set<String> all = new TreeSet<>(vertexLabels);
      all.addAll(edgeLabels);
      return ImmutableList.copyOf(all);
    }
  }

  /** Discovers vertex and edge labels from {@code config.json} and/or CSV files in GCS/local FS. */
  public DiscoveredExportMetadata discoverExportMetadata(NeptuneDataSource neptuneDataSource) {
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    Set<String> vertexLabels = new TreeSet<>();
    Set<String> edgeLabels = new TreeSet<>();

    if (config.getVertexLabels() != null) {
      vertexLabels.addAll(config.getVertexLabels());
    }
    if (config.getEdgeLabels() != null) {
      edgeLabels.addAll(config.getEdgeLabels());
    }
    if (config.getSchemalessNodeTableName() != null
        && !config.getSchemalessNodeTableName().isBlank()) {
      vertexLabels.add(config.getSchemalessNodeTableName());
    }
    if (config.getSchemalessEdgeTableName() != null
        && !config.getSchemalessEdgeTableName().isBlank()) {
      edgeLabels.add(config.getSchemalessEdgeTableName());
    }

    boolean loadedFromConfigJson =
        tryReadExportConfigJson(neptuneDataSource.configJsonPath(), vertexLabels, edgeLabels);

    if (!loadedFromConfigJson) {
      discoverLabelsFromCsvGlob(neptuneDataSource.nodesGlob(), vertexLabels);
      discoverLabelsFromCsvGlob(neptuneDataSource.edgesGlob(), edgeLabels);
    }

    LOG.info(
        "Discovered Neptune export metadata (fromConfigJson={}): vertexLabels={}, edgeLabels={}",
        loadedFromConfigJson,
        vertexLabels,
        edgeLabels);
    return new DiscoveredExportMetadata(vertexLabels, edgeLabels);
  }

  @Override
  public ImmutableList<String> discoverTables(
      DataSource dataSource, SourceSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    return discoverExportMetadata(dataSource.neptune()).allLabels();
  }

  @Override
  public ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      DataSource dataSource,
      SourceSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    NeptuneDataSource neptuneDataSource = dataSource.neptune();
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    ImmutableMap.Builder<String, ImmutableMap<String, SourceColumnType>> result =
        ImmutableMap.builder();

    // Parse schemas from config.json when available.
    Map<String, Map<String, SourceColumnType>> configSchemas =
        readSchemasFromConfigJson(neptuneDataSource.configJsonPath(), config);
    for (String table : tables) {
      Map<String, SourceColumnType> cols = configSchemas.get(table);
      if (cols != null && !cols.isEmpty()) {
        result.put(table, ImmutableMap.copyOf(cols));
      } else {
        Map<String, SourceColumnType> minimal = new LinkedHashMap<>();
        minimal.put(config.getIdColumnName(), new SourceColumnType("STRING", null, null));
        result.put(table, ImmutableMap.copyOf(minimal));
      }
    }
    return result.build();
  }

  @Override
  public ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      DataSource dataSource,
      SourceSchemaReference sourceSchemaReference,
      ImmutableList<String> tables) {
    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    for (String table : tables) {
      result.put(table, ImmutableList.of());
    }
    return result.build();
  }

  /**
   * Builds a {@link NeptuneTableSpec} using the DDL-driven hybrid schema model for a {@code
   * neptune-export} CSV dataset.
   */
  public static NeptuneTableSpec buildHybridTableSpec(
      String sourceTableName,
      Ddl spannerDdl,
      ISchemaMapper schemaMapper,
      NeptuneDataSource neptuneDataSource,
      @Nullable DiscoveredExportMetadata exportMetadata) {
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    String spannerTableName = schemaMapper.getSpannerTableName("", sourceTableName);
    Table spannerTable = spannerDdl.table(spannerTableName);
    if (spannerTable == null) {
      throw new IllegalArgumentException(
          String.format(
              "Target Spanner table '%s' (mapped from Neptune label '%s') not found in DDL.",
              spannerTableName, sourceTableName));
    }

    SourceTableSchema.Builder schemaBuilder =
        SourceTableSchema.builder(new UnifiedTypeMapper(NeptuneMappingsProvider.getMapping()))
            .setTableName(sourceTableName);

    String resolvedIdCol = config.getIdColumnName();
    String resolvedFromCol = null;
    String resolvedToCol = null;
    String resolvedLabelCol = null;
    String resolvedOverflowCol = null;

    for (Column spannerCol : spannerTable.columns()) {
      if (spannerCol.isGenerated()) {
        continue;
      }
      if (!schemaMapper.colExistsAtSource("", spannerTableName, spannerCol.name())) {
        continue;
      }
      String sourceColName;
      try {
        sourceColName = schemaMapper.getSourceColumnName("", spannerTableName, spannerCol.name());
      } catch (NoSuchElementException e) {
        continue;
      }
      if (sourceColName == null || sourceColName.isEmpty()) {
        continue;
      }

      String neptuneType =
          NeptuneMappingsProvider.spannerTypeToNeptuneSourceType(spannerCol.type());
      schemaBuilder.addSourceColumnNameToSourceColumnType(
          sourceColName, new SourceColumnType(neptuneType, new Long[] {}, new Long[] {}));

      if (sourceColName.equalsIgnoreCase(config.getIdColumnName())) {
        resolvedIdCol = sourceColName;
      } else if (sourceColName.equalsIgnoreCase(config.getFromIdColumnName())) {
        resolvedFromCol = sourceColName;
      } else if (sourceColName.equalsIgnoreCase(config.getToIdColumnName())) {
        resolvedToCol = sourceColName;
      } else if (sourceColName.equalsIgnoreCase(config.getLabelColumnName())) {
        resolvedLabelCol = sourceColName;
      } else if (sourceColName.equalsIgnoreCase(config.getOverflowPropertiesColumnName())
          && isOverflowCompatibleType(spannerCol.type())) {
        resolvedOverflowCol = sourceColName;
      }
    }

    ImmutableList.Builder<String> pkCols = ImmutableList.builder();
    for (IndexColumn pk : spannerTable.primaryKeys()) {
      if (schemaMapper.colExistsAtSource("", spannerTableName, pk.name())) {
        try {
          pkCols.add(schemaMapper.getSourceColumnName("", spannerTableName, pk.name()));
        } catch (NoSuchElementException ignored) {
          // Synthetic or shard PK column not present in source.
        }
      }
    }
    schemaBuilder.setPrimaryKeyColumns(pkCols.build());

    boolean isSchemalessNode =
        config.getSchemalessNodeTableName() != null
            && !config.getSchemalessNodeTableName().isBlank()
            && sourceTableName.equals(config.getSchemalessNodeTableName());
    boolean isSchemalessEdge =
        config.getSchemalessEdgeTableName() != null
            && !config.getSchemalessEdgeTableName().isBlank()
            && sourceTableName.equals(config.getSchemalessEdgeTableName());

    EntityKind entityKind;
    if (isSchemalessNode) {
      entityKind = EntityKind.VERTEX;
    } else if (isSchemalessEdge) {
      entityKind = EntityKind.EDGE;
    } else {
      entityKind =
          resolveEntityKind(sourceTableName, config, exportMetadata, resolvedFromCol, resolvedToCol);
    }
    String csvGlob =
        (entityKind == EntityKind.EDGE)
            ? neptuneDataSource.edgesGlob()
            : neptuneDataSource.nodesGlob();

    boolean isSchemaless = isSchemalessNode || isSchemalessEdge;
    boolean lowercaseLabels =
        config.getLowercaseLabels() != null ? config.getLowercaseLabels() : isSchemaless;
    boolean lowercaseOverflowKeys =
        config.getLowercaseOverflowPropertyKeys() != null
            ? config.getLowercaseOverflowPropertyKeys()
            : isSchemaless;

    return NeptuneTableSpec.builder()
        .setSourceTableName(sourceTableName)
        .setEntityKind(entityKind)
        .setCsvFileGlob(csvGlob)
        .setIdColumnName(resolvedIdCol)
        .setFromIdColumnName(resolvedFromCol)
        .setToIdColumnName(resolvedToCol)
        .setLabelColumnName(resolvedLabelCol)
        .setOverflowPropertiesColumnName(resolvedOverflowCol)
        .setMatchAllLabels(isSchemaless)
        .setLowercaseLabels(lowercaseLabels)
        .setLowercaseOverflowPropertyKeys(lowercaseOverflowKeys)
        .setSourceTableSchema(schemaBuilder.build())
        .build();
  }

  static EntityKind resolveEntityKind(
      String sourceTableName,
      NeptuneConnectionConfig config,
      @Nullable DiscoveredExportMetadata exportMetadata,
      @Nullable String resolvedFromCol,
      @Nullable String resolvedToCol) {
    if (config.getEdgeLabels() != null && config.getEdgeLabels().contains(sourceTableName)) {
      return EntityKind.EDGE;
    }
    if (config.getVertexLabels() != null && config.getVertexLabels().contains(sourceTableName)) {
      return EntityKind.VERTEX;
    }
    if (exportMetadata != null) {
      if (exportMetadata.edgeLabels().contains(sourceTableName)) {
        return EntityKind.EDGE;
      }
      if (exportMetadata.vertexLabels().contains(sourceTableName)) {
        return EntityKind.VERTEX;
      }
    }
    if (resolvedFromCol != null && resolvedToCol != null) {
      return EntityKind.EDGE;
    }
    return EntityKind.VERTEX;
  }

  private static boolean tryReadExportConfigJson(
      @Nullable String configJsonPath, Set<String> vertexLabels, Set<String> edgeLabels) {
    if (configJsonPath == null || configJsonPath.isBlank()) {
      return false;
    }
    try {
      Metadata metadata = FileSystems.matchSingleFileSpec(configJsonPath);
      try (ReadableByteChannel channel = FileSystems.open(metadata.resourceId());
          InputStream is = Channels.newInputStream(channel)) {
        JsonNode root = OBJECT_MAPPER.readTree(is);
        boolean foundAny = false;
        if (root.has("nodes") && root.get("nodes").isArray()) {
          for (JsonNode node : root.get("nodes")) {
            if (node.has("label")) {
              addSplitLabels(vertexLabels, node.get("label").asText());
              foundAny = true;
            }
          }
        }
        if (root.has("edges") && root.get("edges").isArray()) {
          for (JsonNode edge : root.get("edges")) {
            if (edge.has("label")) {
              addSplitLabels(edgeLabels, edge.get("label").asText());
              foundAny = true;
            }
          }
        }
        return foundAny;
      }
    } catch (FileNotFoundException e) {
      LOG.info(
          "No neptune-export config.json found at {}; falling back to CSV scan.", configJsonPath);
      return false;
    } catch (IOException e) {
      LOG.warn(
          "Could not read neptune-export config.json at {}: {}", configJsonPath, e.getMessage());
      return false;
    }
  }

  private static Map<String, Map<String, SourceColumnType>> readSchemasFromConfigJson(
      @Nullable String configJsonPath, NeptuneConnectionConfig config) {
    Map<String, Map<String, SourceColumnType>> schemas = new LinkedHashMap<>();
    if (configJsonPath == null || configJsonPath.isBlank()) {
      return schemas;
    }
    try {
      Metadata metadata = FileSystems.matchSingleFileSpec(configJsonPath);
      try (ReadableByteChannel channel = FileSystems.open(metadata.resourceId());
          InputStream is = Channels.newInputStream(channel)) {
        JsonNode root = OBJECT_MAPPER.readTree(is);
        collectConfigJsonSection(root.get("nodes"), false, config, schemas);
        collectConfigJsonSection(root.get("edges"), true, config, schemas);
      }
    } catch (IOException e) {
      LOG.debug("Skipping config.json schema read from {}: {}", configJsonPath, e.getMessage());
    }
    return schemas;
  }

  private static void collectConfigJsonSection(
      @Nullable JsonNode section,
      boolean isEdge,
      NeptuneConnectionConfig config,
      Map<String, Map<String, SourceColumnType>> schemas) {
    if (section == null || !section.isArray()) {
      return;
    }
    for (JsonNode entry : section) {
      if (!entry.has("label")) {
        continue;
      }
      String label = entry.get("label").asText();
      Map<String, SourceColumnType> cols = new LinkedHashMap<>();
      cols.put(config.getIdColumnName(), new SourceColumnType("STRING", null, null));
      if (isEdge) {
        cols.put(config.getFromIdColumnName(), new SourceColumnType("STRING", null, null));
        cols.put(config.getToIdColumnName(), new SourceColumnType("STRING", null, null));
      }
      JsonNode props = entry.get("properties");
      if (props != null && props.isArray()) {
        for (JsonNode prop : props) {
          String propName = prop.path("property").asText("");
          String dataType = prop.path("dataType").asText("String").toUpperCase();
          boolean isMulti = prop.path("isMultiValue").asBoolean(false);
          if (isMulti && !dataType.endsWith("[]")) {
            dataType = dataType + "[]";
          }
          if (!propName.isEmpty() && !propName.equalsIgnoreCase(config.getIdColumnName())) {
            cols.put(propName, new SourceColumnType(dataType, null, null));
          }
        }
      }
      schemas.put(label, cols);
    }
  }

  private static void discoverLabelsFromCsvGlob(@Nullable String glob, Set<String> targetLabels) {
    if (glob == null || glob.isBlank()) {
      return;
    }
    try {
      MatchResult match = FileSystems.match(glob, EmptyMatchTreatment.ALLOW);
      for (Metadata fileMeta : match.metadata()) {
        extractLabelsFromCsvFile(fileMeta.resourceId(), targetLabels);
      }
    } catch (IOException e) {
      LOG.warn("Failed matching Neptune CSV glob {}: {}", glob, e.getMessage());
    }
  }

  private static void extractLabelsFromCsvFile(ResourceId resourceId, Set<String> targetLabels) {
    try (ReadableByteChannel channel = FileSystems.open(resourceId);
        BufferedReader reader =
            new BufferedReader(Channels.newReader(channel, StandardCharsets.UTF_8))) {
      List<String> rawHeader = NeptuneCsvParser.readNextRecord(reader);
      if (rawHeader == null) {
        return;
      }
      List<CsvColumnHeader> headers = NeptuneCsvParser.parseHeaders(rawHeader);
      int labelColIdx = -1;
      for (int i = 0; i < headers.size(); i++) {
        if (headers.get(i).role() == ColumnRole.SYSTEM_LABEL) {
          labelColIdx = i;
          break;
        }
      }
      if (labelColIdx < 0) {
        return;
      }
      // Sample up to 20 rows from the file to collect labels.
      for (int r = 0; r < 20; r++) {
        List<String> row = NeptuneCsvParser.readNextRecord(reader);
        if (row == null) {
          break;
        }
        if (labelColIdx < row.size()) {
          addSplitLabels(targetLabels, row.get(labelColIdx));
        }
      }
    } catch (IOException e) {
      LOG.warn("Error inspecting Neptune CSV file {}: {}", resourceId, e.getMessage());
    }
  }

  private static boolean isOverflowCompatibleType(Type type) {
    switch (type.getCode()) {
      case JSON:
      case PG_JSONB:
      case STRING:
      case PG_VARCHAR:
      case PG_TEXT:
        return true;
      default:
        return false;
    }
  }

  static void addSplitLabels(Set<String> target, @Nullable String rawLabel) {
    if (rawLabel == null || rawLabel.isBlank()) {
      return;
    }
    for (String part : rawLabel.split("::|;")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        target.add(trimmed);
      }
    }
  }
}
