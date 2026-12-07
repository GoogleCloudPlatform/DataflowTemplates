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

import com.google.cloud.teleport.v2.reader.io.datasource.DataSource;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.schema.RetriableSchemaDiscovery;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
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
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Schema discovery implementation for Amazon Neptune Property Graph.
 *
 * <p>Supports two complementary mechanisms:
 *
 * <ul>
 *   <li><b>Live label discovery</b> via Gremlin ({@code g.V().label().dedup()} and {@code
 *       g.E().label().dedup()}).
 *   <li><b>DDL-driven hybrid schema projection</b> ({@link #buildHybridTableSpec}), which derives a
 *       static per-label {@link SourceTableSchema} from the target Spanner {@link Ddl} (GoogleSQL
 *       or PostgreSQL) and routes any extra/schemaless Neptune properties into an optional JSON
 *       overflow column.
 * </ul>
 */
public final class NeptuneSchemaDiscovery implements RetriableSchemaDiscovery {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneSchemaDiscovery.class);

  @Override
  public ImmutableList<String> discoverTables(
      DataSource dataSource, SourceSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    NeptuneDataSource neptuneDataSource = dataSource.neptune();
    NeptuneConnectionConfig config = neptuneDataSource.connectionConfig();
    Set<String> labels = new TreeSet<>();

    if (config.getVertexLabels() != null) {
      labels.addAll(config.getVertexLabels());
    }
    if (config.getEdgeLabels() != null) {
      labels.addAll(config.getEdgeLabels());
    }

    Cluster cluster = null;
    try {
      cluster = NeptuneGremlinClientFactory.buildCluster(neptuneDataSource);
      try (GraphTraversalSource g = NeptuneGremlinClientFactory.createTraversalSource(cluster)) {
        for (String rawLabel : g.V().label().dedup().toList()) {
          addSplitLabels(labels, rawLabel);
        }
        for (String rawLabel : g.E().label().dedup().toList()) {
          addSplitLabels(labels, rawLabel);
        }
      }
    } catch (Exception e) {
      LOG.error("Failed to discover Neptune labels from {}", sourceSchemaReference.getName(), e);
      throw new RetriableSchemaDiscoveryException(e);
    } finally {
      if (cluster != null) {
        cluster.close();
      }
    }

    return ImmutableList.copyOf(labels);
  }

  /**
   * Samples Neptune properties for each requested label to infer a schema when Spanner DDL is not
   * supplied.
   */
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

    Cluster cluster = null;
    try {
      cluster = NeptuneGremlinClientFactory.buildCluster(neptuneDataSource);
      try (GraphTraversalSource g = NeptuneGremlinClientFactory.createTraversalSource(cluster)) {
        for (String label : tables) {
          Map<String, SourceColumnType> columns = new LinkedHashMap<>();
          columns.put(config.getIdColumnName(), new SourceColumnType("STRING", null, null));

          boolean isEdge = config.getEdgeLabels().contains(label);
          List<Map<Object, Object>> samples;
          if (isEdge) {
            columns.put(config.getFromIdColumnName(), new SourceColumnType("STRING", null, null));
            columns.put(config.getToIdColumnName(), new SourceColumnType("STRING", null, null));
            samples =
                g.E()
                    .hasLabel(label)
                    .limit(NeptuneConfigDefaults.DEFAULT_SAMPLE_SIZE_FOR_DISCOVERY)
                    .valueMap()
                    .toList();
          } else {
            samples =
                g.V()
                    .hasLabel(label)
                    .limit(NeptuneConfigDefaults.DEFAULT_SAMPLE_SIZE_FOR_DISCOVERY)
                    .valueMap()
                    .toList();
            if (samples.isEmpty()) {
              List<Map<Object, Object>> edgeSamples =
                  g.E()
                      .hasLabel(label)
                      .limit(NeptuneConfigDefaults.DEFAULT_SAMPLE_SIZE_FOR_DISCOVERY)
                      .valueMap()
                      .toList();
              if (!edgeSamples.isEmpty()) {
                columns.put(
                    config.getFromIdColumnName(), new SourceColumnType("STRING", null, null));
                columns.put(config.getToIdColumnName(), new SourceColumnType("STRING", null, null));
                samples = edgeSamples;
              }
            }
          }

          for (Map<Object, Object> props : samples) {
            for (Map.Entry<Object, Object> entry : props.entrySet()) {
              String key = String.valueOf(entry.getKey());
              if (!isValidAvroFieldName(key)) {
                continue;
              }
              String inferred = inferNeptuneType(entry.getValue());
              SourceColumnType existing = columns.get(key);
              if (existing == null) {
                columns.put(key, new SourceColumnType(inferred, null, null));
              } else if (!existing.getName().equals(inferred)) {
                // Mixed runtime types for the same property fall back to JSON.
                columns.put(key, new SourceColumnType("JSON", null, null));
              }
            }
          }
          result.put(label, ImmutableMap.copyOf(columns));
        }
      }
    } catch (Exception e) {
      LOG.error("Failed to sample Neptune schema for tables {}", tables, e);
      throw new RetriableSchemaDiscoveryException(e);
    } finally {
      if (cluster != null) {
        cluster.close();
      }
    }

    return result.build();
  }

  @Override
  public ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      DataSource dataSource,
      SourceSchemaReference sourceSchemaReference,
      ImmutableList<String> tables) {
    // Neptune does not expose relational catalog indexes; partitioning uses the ~id primary key.
    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    for (String table : tables) {
      result.put(table, ImmutableList.of());
    }
    return result.build();
  }

  /**
   * Builds a {@link NeptuneTableSpec} using the DDL-driven hybrid schema model.
   *
   * <p>Every non-generated Spanner column mapped from the source becomes a strongly-typed field in
   * the static Avro {@link SourceTableSchema}. If the Spanner table contains the configured
   * overflow JSON/JSONB/STRING column (default {@code properties}), any additional schemaless
   * Neptune properties are packed into that column.
   */
  public static NeptuneTableSpec buildHybridTableSpec(
      String sourceTableName,
      Ddl spannerDdl,
      ISchemaMapper schemaMapper,
      NeptuneConnectionConfig config) {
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
          // Synthetic or shard PK column not present in Neptune.
        }
      }
    }
    schemaBuilder.setPrimaryKeyColumns(pkCols.build());

    EntityKind entityKind =
        resolveEntityKind(sourceTableName, config, resolvedFromCol, resolvedToCol);

    return NeptuneTableSpec.builder()
        .setSourceTableName(sourceTableName)
        .setEntityKind(entityKind)
        .setIdColumnName(resolvedIdCol)
        .setFromIdColumnName(resolvedFromCol)
        .setToIdColumnName(resolvedToCol)
        .setLabelColumnName(resolvedLabelCol)
        .setOverflowPropertiesColumnName(resolvedOverflowCol)
        .setSourceTableSchema(schemaBuilder.build())
        .build();
  }

  static EntityKind resolveEntityKind(
      String sourceTableName,
      NeptuneConnectionConfig config,
      @Nullable String resolvedFromCol,
      @Nullable String resolvedToCol) {
    if (config.getEdgeLabels() != null && config.getEdgeLabels().contains(sourceTableName)) {
      return EntityKind.EDGE;
    }
    if (config.getVertexLabels() != null && config.getVertexLabels().contains(sourceTableName)) {
      return EntityKind.VERTEX;
    }
    if (resolvedFromCol != null && resolvedToCol != null) {
      return EntityKind.EDGE;
    }
    return EntityKind.VERTEX;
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
    // Neptune multi-label vertices use "::" (Gremlin) or ";" (CSV/openCypher) delimiters.
    for (String part : rawLabel.split("::|;")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        target.add(trimmed);
      }
    }
  }

  private static boolean isValidAvroFieldName(String name) {
    return name != null && name.matches("[A-Za-z_][A-Za-z0-9_]*");
  }

  private static String inferNeptuneType(@Nullable Object value) {
    if (value == null) {
      return "STRING";
    }
    if (value instanceof Collection<?>) {
      Collection<?> coll = (Collection<?>) value;
      if (coll.isEmpty()) {
        return "STRING[]";
      }
      if (coll.size() == 1) {
        return inferScalarType(coll.iterator().next());
      }
      String elemType = inferScalarType(coll.iterator().next());
      return elemType.endsWith("[]") ? "LIST" : elemType + "[]";
    }
    return inferScalarType(value);
  }

  private static String inferScalarType(@Nullable Object value) {
    if (value == null) {
      return "STRING";
    }
    if (value instanceof Boolean) {
      return "BOOL";
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      return "LONG";
    }
    if (value instanceof Float) {
      return "FLOAT";
    }
    if (value instanceof Double) {
      return "DOUBLE";
    }
    if (value instanceof Date || value instanceof Instant) {
      return "DATETIME";
    }
    if (value instanceof LocalDate) {
      return "LOCALDATE";
    }
    if (value instanceof byte[] || value instanceof ByteBuffer) {
      return "BYTES";
    }
    if (value instanceof UUID) {
      return "UUID";
    }
    if (value instanceof Map<?, ?> || value instanceof Collection<?>) {
      return "JSON";
    }
    return "STRING";
  }
}
