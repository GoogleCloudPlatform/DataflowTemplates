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
package com.google.cloud.teleport.v2.source.postgres.reader.io.jdbc.dialectadapter.postgresql;

import static com.google.cloud.teleport.v2.reader.io.jdbc.JdbcCommonConstants.BIT_TYPE;
import static com.google.cloud.teleport.v2.reader.io.jdbc.JdbcCommonConstants.UUID_TYPE;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.CHARSET_REPLACEMENT_TAG;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.COLLATION_REPLACEMENT_TAG;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.RETURN_TYPE_REPLACEMENT_TAG;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.replaceTagsAndSanitize;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.resourceAsString;

import com.google.cloud.teleport.v2.constants.MetricCounters;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.DialectAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcSourceRowMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterAdapterUtils;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationOrderRow;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.transforms.ReadWithUniformPartitions;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.commons.dbcp2.BasicDataSource;
import org.postgresql.util.PGobject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adapter for PostgreSQL dialect of JDBC databases. */
public class PostgreSQLDialectAdapter implements DialectAdapter {

  public enum PostgreSQLVersion {
    DEFAULT,
  }

  private static final Logger logger = LoggerFactory.getLogger(PostgreSQLDialectAdapter.class);

  private static final int VARCHAR_MAX_LENGTH = 65535;

  /**
   * Overrides for PostgreSQL types that cannot be safely inferred from their {@code pg_type}
   * category.
   */
  private static final ImmutableMap<String, SourceColumnIndexInfo.IndexType> INDEX_TYPE_MAPPING =
      ImmutableMap.<String, SourceColumnIndexInfo.IndexType>builder()
          // Integer Types
          .put("INT2", SourceColumnIndexInfo.IndexType.NUMERIC)
          .put("INT4", SourceColumnIndexInfo.IndexType.NUMERIC)
          .put("INT8", SourceColumnIndexInfo.IndexType.NUMERIC)
          // Floating Point / Decimal Types
          .put("NUMERIC", SourceColumnIndexInfo.IndexType.DECIMAL)
          .put("FLOAT4", SourceColumnIndexInfo.IndexType.FLOAT)
          .put("FLOAT8", SourceColumnIndexInfo.IndexType.DOUBLE)
          // String Types
          .put("VARCHAR", SourceColumnIndexInfo.IndexType.STRING)
          .put("TEXT", SourceColumnIndexInfo.IndexType.STRING)
          // Date/Time Types
          .put("TIMESTAMP", SourceColumnIndexInfo.IndexType.TIME_STAMP)
          .put("TIMESTAMPTZ", SourceColumnIndexInfo.IndexType.TIME_STAMP)
          .put("DATE", SourceColumnIndexInfo.IndexType.DATE)
          .put("TIME", SourceColumnIndexInfo.IndexType.LOCAL_TIME)
          .put("TIMETZ", SourceColumnIndexInfo.IndexType.OFFSET_TIME)
          // Other
          .put(UUID_TYPE.toUpperCase(), SourceColumnIndexInfo.IndexType.BINARY)
          .put(BIT_TYPE.toUpperCase(), SourceColumnIndexInfo.IndexType.BIT)
          .build();

  private static final ImmutableSet<String> CUSTOM_BOUNDARY_QUERY_TYPES =
      ImmutableSet.of(UUID_TYPE.toUpperCase(), BIT_TYPE.toUpperCase());

  // SQLState / Error codes
  // Ref: <a href="https://www.postgresql.org/docs/current/errcodes-appendix.html"></a>
  private static final String SQL_STATE_ER_QUERY_CANCELLED = "57014";
  private static final String SQL_STATE_ER_LOCK_TIMEOUT = "55P03";
  private static final Set<String> TIMEOUT_SQL_STATES =
      Sets.newHashSet(SQL_STATE_ER_QUERY_CANCELLED, SQL_STATE_ER_LOCK_TIMEOUT);

  // Errors
  private final Counter schemaDiscoveryErrors =
      Metrics.counter(JdbcSourceRowMapper.class, MetricCounters.READER_SCHEMA_DISCOVERY_ERRORS);

  // Collations
  private static final String COLLATIONS_QUERY_RESOURCE_PATH =
      "sql/postgresql_collation_order_query.sql";

  private static final String PAD_SPACE_RETURN_TYPE = "CHAR(5)";
  private static final String NO_PAD_SPACE_RETURN_TYPE = "TEXT";

  private final PostgreSQLVersion version;
  private final Set<ColumnKey> customBoundaryQueryColumnKeys = ConcurrentHashMap.newKeySet();

  // Stores parent tables so we can append 'ONLY' to their extraction queries and avoid duplicates.
  private final Set<String> parentTables = ConcurrentHashMap.newKeySet();

  // Stores ordered list of columns for each table to construct the SELECT query
  private final Map<String, List<String>> tableColumns = new ConcurrentHashMap<>();
  // Stores which columns are of type MONEY and need casting
  private final Set<ColumnKey> moneyColumnKeys = ConcurrentHashMap.newKeySet();

  public PostgreSQLDialectAdapter(PostgreSQLVersion version) {
    this.version = version;
  }

  @Override
  public void setDataSourceLoginTimeout(
      DataSource dataSource, long connectivityTimeoutMilliSeconds) {
    if (dataSource instanceof BasicDataSource) {
      BasicDataSource basicDataSource = (BasicDataSource) dataSource;
      basicDataSource.setMaxWaitMillis(connectivityTimeoutMilliSeconds);
      String connectivityTimeout = String.valueOf(connectivityTimeoutMilliSeconds / 1000);
      setConnectionProperty(basicDataSource, "loginTimeout", connectivityTimeout);
      setConnectionProperty(basicDataSource, "connectTimeout", connectivityTimeout);
      setConnectionProperty(basicDataSource, "socketTimeout", connectivityTimeout);
    }
  }

  private void setConnectionProperty(BasicDataSource dataSource, String property, String value) {
    String url = dataSource.getUrl();
    if (!url.contains(property)) {
      dataSource.addConnectionProperty(property, value);
      logger.info("Set {} = {}  for schema discovery of {}", property, value, dataSource);
    } else {
      logger.warn(
          "Property {} already set in URL {}. Not overriding with {} for schema discovery.",
          property,
          url,
          value);
    }
  }

  /**
   * Discover Tables to migrate. This method could be used to auto infer tables to migrate if not
   * passed via options. You could try this in <a
   * href="https://www.db-fiddle.com/f/kWijwWoQLf1obsovToWiV2/0">db-fiddle</a>.
   *
   * @param dataSource Provider for JDBC connection.
   * @return The list of table names for the given database.
   * @throws SchemaDiscoveryException - Fatal exception during Schema Discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema Discovery.
   *     <p><b>Note:</b>
   *     <p>This Implementation logs every exception and generate metrics as appropriate.
   */
  @Override
  public ImmutableList<String> discoverTables(
      DataSource dataSource, JdbcSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    logger.info("Discovering tables for DataSource: {}", dataSource);

    final String query =
        "SELECT table_name"
            + " FROM information_schema.tables"
            + " WHERE table_type = 'BASE TABLE'"
            + "  AND table_catalog = ?"
            + "  AND table_schema = ?";

    ImmutableList.Builder<String> tablesBuilder = ImmutableList.builder();
    try (Connection conn = dataSource.getConnection();
        PreparedStatement stmt = conn.prepareStatement(query)) {

      discoverAndCacheParentTables(conn);

      stmt.setString(1, sourceSchemaReference.dbName());
      stmt.setString(2, sourceSchemaReference.namespace());
      try (ResultSet rs = stmt.executeQuery()) {
        while (rs.next()) {
          tablesBuilder.add(rs.getString("table_name"));
        }
        ImmutableList<String> tables = tablesBuilder.build();
        logger.info("Discovered tables for DataSource: {}, tables: {}", dataSource, tables);
        return tables;
      }
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          "Transient connection error while discovering table list for datasource={}",
          dataSource,
          e);
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          "Non Transient connection error while discovering table list for datasource={}",
          dataSource,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error("Sql exception while discovering table list for datasource={}", dataSource, e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }
  }

  /**
   * Discover the schema of tables to migrate. You could try this in <a
   * href="https://www.db-fiddle.com/f/vYbnwUtfoXaKHkV7PMKxa/1">db-fiddle</a>.
   *
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate.
   * @return source table schema.
   * @throws SchemaDiscoveryException - Fatal exception during Schema discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema discovery.
   */
  @Override
  public ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    if (tables.isEmpty()) {
      return ImmutableMap.of();
    }
    logger.info(
        "Discovering table schema for Datasource: {}, JdbcSchemaReference: {}, tables: {}",
        dataSource,
        sourceSchemaReference,
        tables);

    final String query =
        "SELECT table_name,"
            + "  column_name,"
            + "  data_type,"
            + "  character_maximum_length,"
            + "  numeric_precision,"
            + "  numeric_scale"
            + " FROM information_schema.columns"
            + " WHERE table_catalog = ?"
            + "  AND table_schema = ?"
            + "  AND table_name IN "
            + DialectAdapter.generateInClause(tables.size())
            + " ORDER BY table_name, ordinal_position";

    Map<String, ImmutableMap.Builder<String, SourceColumnType>> builders = new HashMap<>();
    tables.forEach(
        table -> {
          builders.put(table, ImmutableMap.builder());
          String baseTableName = extractBaseTableName(table);
          tableColumns.remove(baseTableName);
          String cleanTableName = ColumnKey.clean(baseTableName);
          moneyColumnKeys.removeIf(k -> k.tableName.equals(cleanTableName));
        });

    try (Connection conn = dataSource.getConnection();
        PreparedStatement statement = conn.prepareStatement(query)) {
      statement.setFetchSize(1000);
      statement.setString(1, sourceSchemaReference.dbName());
      statement.setString(2, sourceSchemaReference.namespace());
      for (int i = 0; i < tables.size(); i++) {
        statement.setString(i + 3, tables.get(i));
      }
      logger.info("Executing query " + query + ": " + statement);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          final String tableName = resultSet.getString("table_name");
          final String columnName = resultSet.getString("column_name");
          final String columnType = resultSet.getString("data_type");

          tableColumns.computeIfAbsent(tableName, k -> new ArrayList<>()).add(columnName);
          if ("money".equalsIgnoreCase(columnType)) {
            moneyColumnKeys.add(new ColumnKey(tableName, columnName));
          }

          if (CUSTOM_BOUNDARY_QUERY_TYPES.contains(columnType.toUpperCase())) {
            logger.info(
                "Discovered {} column '{}' in table '{}'; bypassing MIN()/MAX() with optimized subqueries for boundaries",
                columnType,
                columnName,
                tableName);
            customBoundaryQueryColumnKeys.add(new ColumnKey(tableName, columnName));
          }
          final long characterMaximumLength = resultSet.getLong("character_maximum_length");
          boolean typeHasMaximumCharacterLength = !resultSet.wasNull();
          final long numericPrecision = resultSet.getLong("numeric_precision");
          boolean typeHasPrecision = !resultSet.wasNull();
          final long numericScale = resultSet.getLong("numeric_scale");
          boolean typeHasScale = !resultSet.wasNull();
          SourceColumnType sourceColumnType;
          if (typeHasMaximumCharacterLength) {
            sourceColumnType =
                new SourceColumnType(columnType, new Long[] {characterMaximumLength}, null);
          } else if (typeHasPrecision && typeHasScale) {
            sourceColumnType =
                new SourceColumnType(columnType, new Long[] {numericPrecision, numericScale}, null);
          } else if (typeHasPrecision) {
            sourceColumnType =
                new SourceColumnType(columnType, new Long[] {numericPrecision}, null);
          } else {
            sourceColumnType = new SourceColumnType(columnType, new Long[] {}, null);
          }
          if (builders.containsKey(tableName)) {
            builders.get(tableName).put(columnName, sourceColumnType);
          }
        }
      }
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          "Transient connection error while discovering table schema for datasource={} db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          "Non Transient connection error while discovering table schema for datasource={}, db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error(
          "Sql exception while discovering table schema for datasource={} db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }

    ImmutableMap.Builder<String, ImmutableMap<String, SourceColumnType>> result =
        ImmutableMap.builder();
    builders.forEach((table, builder) -> result.put(table, builder.build()));

    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> tableSchema = result.build();
    logger.info(
        "Discovered table schema for Datasource: {}, JdbcSchemaReference: {}, tables: {}",
        dataSource,
        sourceSchemaReference,
        tables);

    return tableSchema;
  }

  /**
   * Discover the indexes of tables to migrate. You can try this in <a
   * href="https://www.db-fiddle.com/f/kTanXYXoM2VgCjSf6NZHjD/6">db-fiddle</a>.
   *
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate.
   * @return The discovered indexes.
   * @throws SchemaDiscoveryException - Fatal exception during Schema Discovery.
   * @throws RetriableSchemaDiscoveryException - Retriable exception during Schema Discovery.
   */
  @Override
  public ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    if (tables.isEmpty()) {
      return ImmutableMap.of();
    }
    logger.info(
        "Discovering Indexes for DataSource: {}, JdbcSchemaReference: {}, Tables: {}",
        dataSource,
        sourceSchemaReference,
        tables);

    // https://www.db-fiddle.com/f/eUSGErdEWNQL8FhMj99Kb7/0
    final String query =
        "SELECT ixs.tablename AS table_name,"
            + "  a.attname AS column_name,"
            + "  ixs.indexname AS index_name,"
            + "  ix.indisunique AS is_unique,"
            + "  ix.indisprimary AS is_primary,"
            + "("
            + "SELECT SUM(pc.reltuples)"
            + " FROM pg_catalog.pg_class pc"
            + "  WHERE pc.oid IN ("
            + "  SELECT inhrelid FROM pg_catalog.pg_inherits WHERE inhparent = c.oid"
            + "  UNION"
            + "  SELECT c.oid"
            + " )"
            + ") AS cardinality,"
            + "  a.attnum AS ordinal_position,"
            + "  t.typname AS type_name,"
            + "  information_schema._pg_char_max_length(a.atttypid, a.atttypmod) AS type_length,"
            + "  ico.collation_name AS collation,"
            + "  ico.pad_attribute AS pad,"
            + "  pg_encoding_to_char(d.encoding) AS charset,"
            + "  isc.numeric_scale AS numeric_scale,"
            + "  isc.datetime_precision AS datetime_precision"
            + " FROM pg_catalog.pg_indexes ixs"
            + "  JOIN pg_catalog.pg_namespace n ON n.nspname = ixs.schemaname"
            + "  JOIN pg_catalog.pg_class c ON c.relname = ixs.indexname AND c.relnamespace = n.oid"
            + "  JOIN pg_catalog.pg_index ix ON c.oid = ix.indexrelid"
            + "  JOIN pg_catalog.pg_attribute a ON c.oid = a.attrelid"
            + "  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid"
            + "  LEFT OUTER JOIN pg_catalog.pg_collation co ON co.oid = ix.indcollation[a.attnum - 1]"
            + "  LEFT OUTER JOIN information_schema.collations ico ON ico.collation_name = co.collname"
            + "  LEFT OUTER JOIN pg_catalog.pg_database d ON d.datname = current_database()"
            + "  LEFT OUTER JOIN information_schema.columns isc ON isc.table_schema = ixs.schemaname AND isc.table_name = ixs.tablename AND isc.column_name = a.attname"
            + " WHERE ixs.schemaname = ?"
            + "  AND ixs.tablename IN "
            + DialectAdapter.generateInClause(tables.size())
            + " ORDER BY ix.indexrelid, ordinal_position ASC;";

    Map<String, ImmutableList.Builder<SourceColumnIndexInfo>> builders = new HashMap<>();
    tables.forEach(table -> builders.put(table, ImmutableList.builder()));

    try (Connection conn = dataSource.getConnection();
        PreparedStatement statement = conn.prepareStatement(query)) {
      statement.setFetchSize(1000);
      statement.setString(1, sourceSchemaReference.namespace());
      for (int i = 0; i < tables.size(); i++) {
        statement.setString(i + 2, tables.get(i));
      }
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          final String tableName = resultSet.getString("table_name");
          final String typeName =
              Objects.requireNonNull(resultSet.getString("type_name"), "type_name is null");
          final String columnName = resultSet.getString("column_name");
          if (CUSTOM_BOUNDARY_QUERY_TYPES.contains(typeName.toUpperCase())) {
            customBoundaryQueryColumnKeys.add(new ColumnKey(tableName, columnName));
          }
          SourceColumnIndexInfo.IndexType indexType =
              INDEX_TYPE_MAPPING.getOrDefault(
                  typeName.toUpperCase(), SourceColumnIndexInfo.IndexType.OTHER);
          SourceColumnIndexInfo.Builder indexBuilder =
              SourceColumnIndexInfo.builder()
                  .setColumnName(columnName)
                  .setIndexName(resultSet.getString("index_name"))
                  .setIsUnique(resultSet.getBoolean("is_unique"))
                  .setIsPrimary(resultSet.getBoolean("is_primary"))
                  .setCardinality(resultSet.getLong("cardinality"))
                  .setOrdinalPosition(resultSet.getLong("ordinal_position"))
                  .setColumnTypeName(typeName)
                  .setIndexType(indexType);

          switch (indexType) {
            case FLOAT -> indexBuilder.setDecimalStepSize(new BigDecimal("0.00001"));
            case DOUBLE -> indexBuilder.setDecimalStepSize(new BigDecimal("0.0000000001"));
            case DECIMAL -> {
              long numericScale = resultSet.getLong("numeric_scale");
              indexBuilder.setNumericScale(resultSet.wasNull() ? 0 : (int) numericScale);
            }
            case DURATION, TIME_STAMP, LOCAL_TIME, OFFSET_TIME -> {
              long datetimePrecision = resultSet.getLong("datetime_precision");
              // Postgres default precision for time is microseconds (6)
              indexBuilder.setDatetimePrecision(resultSet.wasNull() ? 6 : (int) datetimePrecision);
            }
            default -> {}
          }

          String collation = resultSet.getString("collation");
          if (collation != null) {
            String charset = resultSet.getString("charset");
            Integer typeLength = resultSet.getInt("type_length");
            if (resultSet.wasNull()) {
              typeLength = null;
            }
            // Collation PAD SPACE is not supported in Postgresql
            // (https://www.postgresql.org/docs/current/infoschema-collations.html)
            // The only way to have blank space padding is for specific types with fixed length
            // (https://www.postgresql.org/docs/current/datatype-character.html)
            boolean shouldPadSpace = isBlankPaddedType(typeName, typeLength);
            indexBuilder.setCollationReference(
                CollationReference.builder()
                    .setDbCharacterSet(charset)
                    .setDbCollation(collation)
                    .setPadSpace(shouldPadSpace)
                    .build());
            indexBuilder.setStringMaxLength(typeLength == null ? VARCHAR_MAX_LENGTH : typeLength);
          }
          if (builders.containsKey(tableName)) {
            builders.get(tableName).add(indexBuilder.build());
          }
        }
      }
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          "Transient connection error while discovering table indexes for datasource={} db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          "Non Transient connection error while discovering table indexes for datasource={}, db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error(
          "Sql exception while discovering table schema for datasource={} db={} tables={}",
          dataSource,
          sourceSchemaReference,
          tables,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }

    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    builders.forEach((table, builder) -> result.put(table, builder.build()));

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> tableIndexes = result.build();
    logger.info(
        "Discovered Indexes for DataSource: {}, JdbcSchemaReference: {}, Tables: {}",
        dataSource,
        sourceSchemaReference,
        tables);
    return tableIndexes;
  }

  /** Discovers and caches parent tables in an inheritance hierarchy. */
  private void discoverAndCacheParentTables(Connection conn) throws SchemaDiscoveryException {
    final String parentTableQuery =
        "SELECT DISTINCT c.relname AS table_name "
            + "FROM pg_catalog.pg_inherits i "
            + "JOIN pg_catalog.pg_class c ON i.inhparent = c.oid "
            + "JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid "
            + "WHERE n.nspname = 'public' AND c.relkind = 'r'";

    try (PreparedStatement parentStmt = conn.prepareStatement(parentTableQuery)) {
      try (ResultSet parentRs = parentStmt.executeQuery()) {
        while (parentRs.next()) {
          parentTables.add(parentRs.getString("table_name"));
        }
        logger.info(
            "Successfully cached inheritance parent tables for namespace 'public': {}",
            parentTables);
      }
    } catch (SQLException e) {
      logger.error(
          "Failed to discover inheritance parent tables for namespace='public' "
              + "(check pg_catalog permissions).",
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }
  }

  /**
   * Get query for the prepared statement to read columns within a range.
   *
   * @param tableSplitSpecification split specification for the table to read.
   * @param range range to read.
   * @return Query Statement.
   */
  @Override
  public String getReadQuery(
      TableSplitSpecification tableSplitSpecification, @Nullable Range range) {
    ImmutableList<String> partitionColumns =
        UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(tableSplitSpecification, range);
    String tableName = tableSplitSpecification.tableIdentifier().tableName();
    String extractionTableName = getExtractionTableName(tableName);
    String unquotedTableName = extractBaseTableName(tableName);

    String selectClause = "SELECT *";
    if (tableColumns.containsKey(unquotedTableName)) {
      List<String> columns = tableColumns.get(unquotedTableName);
      selectClause =
          "SELECT "
              + columns.stream()
                  .map(
                      col -> {
                        if (moneyColumnKeys.contains(new ColumnKey(unquotedTableName, col))) {
                          return String.format("\"%s\"::numeric AS \"%s\"", col, col);
                        }
                        return String.format("\"%s\"", col);
                      })
                  .collect(Collectors.joining(", "));
    }

    return addWhereClause(selectClause + " FROM " + extractionTableName, partitionColumns);
  }

  /**
   * Get query for the prepared statement to count a given range.
   *
   * @param tableName name of the table to read.
   * @param partitionColumns partition columns.
   * @param timeoutMillis timeout of the count query in milliseconds. Set to 0 to disable timeout.
   *     Note that PG does not have an easy way of adding a server level timeout hint in the single
   *     statement. The client side prepared statement timeout which is set by {@link
   *     ReadWithUniformPartitions ReadWithUniformPartitions} will help in capping the time query
   *     spends in counting the rows.
   * @return Query Statement.
   */
  @Override
  public String getCountQuery(
      String tableName, ImmutableList<String> partitionColumns, long timeoutMillis) {
    String extractionTableName = getExtractionTableName(tableName);
    return addWhereClause(
        String.format("SELECT COUNT(*) FROM %s", extractionTableName), partitionColumns);
  }

  /**
   * Get query for the prepared statement to get min and max of a given column, optionally in the
   * context of a parent range.
   *
   * @param tableSplitSpecification specification for the table to read.
   * @param partitionColumn target partition column for primary-key partitioning.
   * @return The optimized boundary query.
   */
  @Override
  public BoundaryQuery getBoundaryQuery(
      TableSplitSpecification tableSplitSpecification, @Nullable PartitionColumn partitionColumn) {
    PartitionColumn targetColumn =
        UniformSplitterAdapterUtils.requirePrimaryKeyBoundaryColumn(
            tableSplitSpecification, partitionColumn);
    ImmutableList<String> partitionColumns =
        UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(tableSplitSpecification, null);
    String tableName = tableSplitSpecification.tableIdentifier().tableName();
    String colName = targetColumn.columnName();
    String extractionTableName = getExtractionTableName(tableName);
    if (customBoundaryQueryColumnKeys.contains(new ColumnKey(tableName, colName))) {
      return BoundaryQuery.ofSql(
          getCustomBoundaryQuery(extractionTableName, partitionColumns, colName));
    }

    return BoundaryQuery.ofSql(
        addWhereClause(
            String.format("SELECT MIN(%s), MAX(%s) FROM %s", colName, colName, extractionTableName),
            partitionColumns));
  }

  @Override
  public void setRangeQueryParameters(
      TableSplitSpecification tableSplitSpecification,
      Range range,
      PreparedStatement preparedStatement)
      throws SQLException {
    UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
        this, tableSplitSpecification, range, preparedStatement);
  }

  /**
   * Constructs an optimized boundary query for PostgreSQL columns like UUID or BIT.
   *
   * <p>PostgreSQL does not support MIN/MAX aggregate functions on UUID or BIT types. Instead, we
   * use subqueries with ORDER BY and LIMIT 1.
   *
   * <p>For compound/partitioned keys, we wrap the query in a CTE to specify the WHERE clause once,
   * keeping prepared statement parameter indexes aligned with the generic binder. The 'NOT
   * MATERIALIZED' hint prevents PostgreSQL from loading the partition into memory, forcing standard
   * index push-down.
   */
  private String getCustomBoundaryQuery(
      String tableName, ImmutableList<String> partitionColumns, String colName) {
    String queryTemplate =
        "SELECT (SELECT %1$s FROM %2$s ORDER BY %1$s ASC NULLS LAST LIMIT 1), "
            + "(SELECT %1$s FROM %2$s ORDER BY %1$s DESC NULLS LAST LIMIT 1)";

    if (partitionColumns.isEmpty()) {
      return String.format(queryTemplate, colName, tableName);
    }
    String whereClause = addWhereClause("", partitionColumns);
    String selectClause = String.format(queryTemplate, colName, "filtered_uuid");
    return String.format(
        "WITH filtered_uuid AS NOT MATERIALIZED (SELECT %1$s FROM %2$s%3$s) %4$s",
        colName, tableName, whereClause, selectClause);
  }

  /**
   * Check if a given {@link SQLException} is a timeout. The implementation needs to check for
   * dialect specific {@link SQLException#getSQLState() SqlState} to check if the exception
   * indicates a server side timeout. The client side timeout would be already checked for by
   * handling {@link SQLTimeoutException}, so the implementation does not need to check for the
   * same.
   */
  @Override
  public boolean checkForTimeout(SQLException exception) {
    return exception.getSQLState() != null
        && TIMEOUT_SQL_STATES.contains(exception.getSQLState().toUpperCase());
  }

  /**
   * Ref <a href="https://www.db-fiddle.com/f/sJyGyFpqfnoxYFpEXPxR1/0"></a> Get Query that returns
   * order of collation. The query must return all the characters in the character set with the
   * columns listed in {@link CollationOrderRow.CollationsOrderQueryColumns}.
   *
   * @param dbCharset character set used by the database for which collation ordering has to be
   *     found.
   * @param dbCollation collation set used by the database for which collation ordering has to be
   *     found.
   * @param padSpace pad space used by the database for which collation ordering has to be found. If
   *     this is set to true, we use a fixed length character type to construct the query, which
   *     ignores trailing space. If this is set to false, we use a variable length character type
   *     instead.
   */
  @Override
  public String getCollationsOrderQuery(String dbCharset, String dbCollation, boolean padSpace) {
    String query = resourceAsString(COLLATIONS_QUERY_RESOURCE_PATH);
    Map<String, String> tags = new HashMap<>();
    tags.put(CHARSET_REPLACEMENT_TAG, dbCharset);
    tags.put(COLLATION_REPLACEMENT_TAG, dbCollation);
    tags.put(
        RETURN_TYPE_REPLACEMENT_TAG, padSpace ? PAD_SPACE_RETURN_TYPE : NO_PAD_SPACE_RETURN_TYPE);
    return replaceTagsAndSanitize(query, tags);
  }

  @Override
  public LocalTime extractBoundaryLocalTime(ResultSet rs, int index) throws SQLException {
    return PostgreSQLTimeConverter.toLocalTime(rs.getBytes(index));
  }

  @Override
  public OffsetTime extractBoundaryOffsetTime(ResultSet rs, int index) throws SQLException {
    return PostgreSQLTimeConverter.toOffsetTime(rs.getBytes(index));
  }

  /**
   * Reads {@code uuid} boundaries as their 16 bytes. For a {@code uuid} column, {@code
   * rs.getBytes()} returns the 36 characters of its text form, which would corrupt split points.
   */
  @Override
  @Nullable
  public byte[] extractBinaryBoundary(ResultSet rs, int index, PartitionColumn partitionColumn)
      throws SQLException {
    if (!UUID_TYPE.equalsIgnoreCase(partitionColumn.columnTypeName())) {
      return rs.getBytes(index);
    }
    UUID uuid = rs.getObject(index, UUID.class);
    if (uuid == null) {
      return null;
    }
    ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
    bb.putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
    return bb.array();
  }

  /**
   * Converts boundaries the Postgres driver doesn't accept as is: {@code uuid} bytes are bound as a
   * {@link UUID} (the driver rejects {@code bytea} for {@code uuid}), {@code bit} strings as a
   * typed {@link PGobject}, and {@link LocalTime#MAX} (the stand-in for {@code 24:00:00}, which
   * Java can't represent) as {@code 24:00:00}.
   */
  @Override
  @Nullable
  public Object toQueryParameter(@Nullable Object value, PartitionColumn partitionColumn) {
    if (value instanceof byte[] bytes
        && UUID_TYPE.equalsIgnoreCase(partitionColumn.columnTypeName())) {
      // A wrong length would otherwise fail obscurely (fewer bytes) or bind a wrong UUID (more).
      Preconditions.checkArgument(
          bytes.length == 16,
          "Expected 16 bytes for PostgreSQL uuid boundary, got %s",
          bytes.length);
      ByteBuffer bb = ByteBuffer.wrap(bytes);
      return new UUID(bb.getLong(), bb.getLong());
    }
    if (value instanceof String bitString
        && BIT_TYPE.equalsIgnoreCase(partitionColumn.columnTypeName())) {
      return pgObject(BIT_TYPE, bitString);
    }
    if (value instanceof LocalTime localTime && LocalTime.MAX.equals(localTime)) {
      return pgObject("time", END_OF_DAY);
    }
    if (value instanceof OffsetTime offsetTime && LocalTime.MAX.equals(offsetTime.toLocalTime())) {
      return pgObject("timetz", END_OF_DAY + offsetTime.getOffset().toString());
    }
    return value;
  }

  /** Postgres's end of day, which Java's time types can't represent. */
  private static final String END_OF_DAY = "24:00:00";

  private static PGobject pgObject(String type, String value) {
    PGobject pgObject = new PGobject();
    pgObject.setType(type);
    try {
      pgObject.setValue(value);
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }
    return pgObject;
  }

  private String addWhereClause(String query, ImmutableList<String> partitionColumns) {
    StringBuilder queryBuilder = new StringBuilder();
    queryBuilder.append(query);
    if (!partitionColumns.isEmpty()) {
      queryBuilder.append(" WHERE ");
      queryBuilder.append(
          partitionColumns.stream()
              // Include the column / range to define the where clause.
              // `(exclude col = FALSE) OR (col >= range.start() AND (col < range.end() OR
              // (range.isLast() = TRUE AND col = range.end()))`
              .map(
                  partitionColumn ->
                      String.format(
                          "((? = FALSE) OR (%1$s >= ? AND (%1$s < ? OR (? = TRUE AND %1$s = ?))))",
                          partitionColumn))
              .collect(Collectors.joining(" AND ")));
    }
    return queryBuilder.toString();
  }

  /** Ref <a href="https://www.postgresql.org/docs/current/datatype-character.html"></a>. */
  private boolean isBlankPaddedType(String typeName, @Nullable Integer typeLength) {
    String upperTypeName = typeName.toUpperCase();
    return typeLength != null
        && (upperTypeName.equals("CHARACTER")
            || upperTypeName.equals("CHAR")
            || upperTypeName.equals("BPCHAR"));
  }

  private String getExtractionTableName(String tableName) {
    // Extract the unquoted base table name (ignoring schema qualifiers) to check
    // against the parentTables cache, which stores raw table names from pg_catalog.
    String unquotedTableName = extractBaseTableName(tableName);

    if (parentTables.contains(unquotedTableName)) {
      return "ONLY " + tableName;
    }
    return tableName;
  }

  private String extractBaseTableName(String tableName) {
    String baseName = tableName;

    if (baseName.startsWith("public.")) {
      baseName = baseName.substring("public.".length());
    } else if (baseName.startsWith("\"public\".")) {
      baseName = baseName.substring("\"public\".".length());
    }

    if (baseName.startsWith("\"") && baseName.endsWith("\"")) {
      baseName = baseName.substring(1, baseName.length() - 1).replace("\"\"", "\"");
    }

    return baseName;
  }

  private static final class ColumnKey implements Serializable {
    private final String tableName;
    private final String columnName;

    public ColumnKey(String tableName, String columnName) {
      this.tableName = clean(tableName);
      this.columnName = clean(columnName);
    }

    private static String clean(String identifier) {
      if (identifier == null) {
        return "";
      }
      return identifier.replace("\"", "").toLowerCase();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ColumnKey)) {
        return false;
      }
      ColumnKey that = (ColumnKey) o;
      return tableName.equals(that.tableName) && columnName.equals(that.columnName);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableName, columnName);
    }
  }
}
