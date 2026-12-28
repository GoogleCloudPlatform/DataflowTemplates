/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter;

import com.google.cloud.teleport.v2.reader.io.datasource.DataSource;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMappingsProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.schema.RetriableSchemaDiscovery;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference.Kind;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Map;

/**
 * Interface to support various dialects of JDBC databases.
 *
 * <p><b>Note:</b>As a prt of M2 effort, this interface will expose more mehtods than just extending
 * {@link RetriableSchemaDiscovery}.
 */
public interface DialectAdapter extends RetriableSchemaDiscovery, UniformSplitterDBAdapter {

  /**
   * Set the login timeout and other connectivity properties for the datasource. //TODO- see how to
   * move this to the connector. Dialect adaptor need not have a reference to the datasource.
   *
   * @param dataSource The datasource.
   * @param connectivityTimeoutMilliSeconds The timeout in milliseconds.
   */
  default void setDataSourceLoginTimeout(
      javax.sql.DataSource dataSource, long connectivityTimeoutMilliSeconds) {}

  /**
   * Discover Tables to migrate. This method could be used to auto infer tables to migrate if not
   * passed via options.
   *
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @return The list of table names for the given database.
   * @throws SchemaDiscoveryException - Fatal exception during Schema Discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema Discovery.
   *     <p><b>Note:</b>
   *     <p>The Implementations must log every exception and generate metrics as appropriate.
   */
  default ImmutableList<String> discoverTables(
      DataSource dataSource, SourceSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Preconditions.checkArgument(sourceSchemaReference.getKind() == Kind.JDBC);
    return discoverTables(dataSource.jdbc(), sourceSchemaReference.jdbc());
  }

  ImmutableList<String> discoverTables(
      javax.sql.DataSource dataSource, JdbcSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException;

  /**
   * Discover the schema of tables to migrate.
   *
   * @param dataSource Provider for JDBC connection.
   * @param schemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate.
   * @return The discovered schema.
   * @throws SchemaDiscoveryException - Fatal exception during Schema Discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema Discovery.
   *     <p><b>Note:</b>
   *     <p>The Implementations must log every exception and generate metrics as appropriate.
   */
  default ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      DataSource dataSource, SourceSchemaReference schemaReference, ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Preconditions.checkArgument(schemaReference.getKind() == Kind.JDBC);
    return discoverTableSchema(dataSource.jdbc(), schemaReference.jdbc(), tables);
  }

  ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference schemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException;

  /**
   * Discover the indexes of tables to migrate.
   *
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate.
   * @return The discovered indexes.
   * @throws SchemaDiscoveryException - Fatal exception during Schema Discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema Discovery.
   *     <p><b>Note:</b>
   *     <p>The Implementations must log every exception and generate metrics as appropriate.
   */
  default ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      DataSource dataSource,
      SourceSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Preconditions.checkArgument(sourceSchemaReference.getKind() == Kind.JDBC);
    return discoverTableIndexes(dataSource.jdbc(), sourceSchemaReference.jdbc(), tables);
  }

  ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException;

  /**
   * Discover tables that should use a non-default {@link
   * com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy} (for
   * example physical partitions instead of primary key ranges). Tables not present in the returned
   * map keep {@link
   * com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy#PRIMARY_KEY}.
   * The default returns an empty map so dialects that only support primary-key partitioning behave
   * as before.
   *
   * <p>Implementations should return a non-null map containing only eligible tables, throw a {@link
   * SchemaDiscoveryException} naming any missing permission if a strategy applies but cannot be
   * queried, and throw a {@link RetriableSchemaDiscoveryException} on transient errors.
   *
   * <p>Callers pass all {@code tables} in a single unbatched call (unlike {@link
   * #discoverTableSchema} and {@link #discoverTableIndexes}), so implementations must handle large
   * table lists without hitting SQL {@code IN}-clause limits (for example, by querying schema
   * metadata once and filtering in Java, or batching internally).
   *
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate (passed unbatched).
   * @return non-null partition metadata for eligible tables, keyed by table name as given in {@code
   *     tables}.
   */
  default ImmutableMap<String, PartitionMetadata> discoverPartitionMetadata(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    return ImmutableMap.of();
  }

  default long estimateRowSize(
      SourceTableSchema sourceTableSchema, JdbcValueMappingsProvider jdbcValueMappingsProvider) {
    return estimateRowSize(
        sourceTableSchema.sourceColumnNameToSourceColumnType(), jdbcValueMappingsProvider);
  }

  default long estimateRowSize(
      Map<String, SourceColumnType> sourceColumnNameToSourceColumnType,
      JdbcValueMappingsProvider jdbcValueMappingsProvider) {
    return sourceColumnNameToSourceColumnType.values().stream()
        .mapToLong(jdbcValueMappingsProvider::estimateColumnSize)
        .sum();
  }

  /**
   * Utility function that generates a parameterized IN clause string: "(?, ?, ..., ?)".
   *
   * @param size number of placeholders.
   * @return the IN clause string.
   */
  static String generateInClause(int size) {
    Preconditions.checkArgument(size > 0, "size must be greater than 0");
    StringBuilder sb = new StringBuilder("(");
    for (int i = 0; i < size; i++) {
      sb.append("?");
      if (i < size - 1) {
        sb.append(",");
      }
    }
    sb.append(")");
    return sb.toString();
  }
}
