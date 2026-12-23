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
package com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql;

import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.CHARSET_REPLACEMENT_TAG;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.COLLATION_REPLACEMENT_TAG;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.replaceTagsAndSanitize;
import static com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.ResourceUtils.resourceAsString;
import static org.apache.curator.shaded.com.google.common.collect.Sets.newHashSet;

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
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo.IndexType;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.UnsignedBytes;
import com.google.re2j.Pattern;
import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.commons.dbcp2.BasicDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adapter for MySql dialect of JDBC databases. */
public final class MysqlDialectAdapter implements DialectAdapter {

  public static final String PAD_SPACE = "PAD SPACE";
  private final MySqlVersion mySqlVersion;

  private static final Logger logger = LoggerFactory.getLogger(MysqlDialectAdapter.class);

  /**
   * Ref: <a
   * href=https://dev.mysql.com/doc/mysql-errors/8.4/en/server-error-reference.html#error_er_query_interrupted>error_er_query_interrupted</a>.
   */
  private static final String SQL_STATE_ER_QUERY_INTERRUPTED = "70100";

  private static final HashSet<String> TIMEOUT_SQL_STATES =
      newHashSet(SQL_STATE_ER_QUERY_INTERRUPTED);

  /**
   * Ref: <a
   * href=https://dev.mysql.com/doc/mysql-errors/8.4/en/server-error-reference.html#error_er_query_interrupted>error_er_query_interrupted</a>.
   */
  private static final Integer ER_QUERY_INTERRUPTED = 1317;

  /** Ref <a href="https://bugs.mysql.com/bug.php?id=96537">bug/96537</a>. */
  private static final Integer ER_FILSORT_ABORT = 1028;

  /** Ref <a href="https://bugs.mysql.com/bug.php?id=96537">bug/96537</a>. */
  private static final Integer ER_FILSORT_TERMINATED = 10930;

  /**
   * Ref: <a
   * href=https://dev.mysql.com/doc/mysql-errors/8.4/en/server-error-reference.html#error_er_query_timeout>error_er_query_timeout</a>.
   */
  private static final Integer ER_QUERY_TIMEOUT = 3024;

  private static final HashSet<Integer> TIMEOUT_SQL_ERROR_CODES =
      newHashSet(ER_QUERY_INTERRUPTED, ER_FILSORT_ABORT, ER_FILSORT_TERMINATED, ER_QUERY_TIMEOUT);

  private final Counter schemaDiscoveryErrors =
      Metrics.counter(JdbcSourceRowMapper.class, MetricCounters.READER_SCHEMA_DISCOVERY_ERRORS);

  private static final String COLLATIONS_QUERY_RESOURCE_PATH =
      "sql/mysql_collation_order_query.sql";

  private final Set<ColumnKey> customBoundaryQueryColumnKeys = ConcurrentHashMap.newKeySet();

  public MysqlDialectAdapter(MySqlVersion mySqlVersion) {
    this.mySqlVersion = mySqlVersion;
  }

  @Override
  public void setDataSourceLoginTimeout(
      DataSource dataSource, long connectivityTimeoutMilliSeconds) {
    if (dataSource instanceof BasicDataSource) {
      BasicDataSource basicDataSource = (BasicDataSource) dataSource;
      basicDataSource.setMaxWaitMillis(connectivityTimeoutMilliSeconds);
      String connectivityTimeout = String.valueOf(connectivityTimeoutMilliSeconds);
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
   * passed via options.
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

    logger.info(String.format("Discovering tables for DataSource: %s", dataSource));
    final String tableDiscoveryQuery =
        String.format(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE "
                + "TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = '%s' ",
            sourceSchemaReference.dbName());
    ImmutableList.Builder<String> tablesBuilder = ImmutableList.builder();
    try (Connection conn = dataSource.getConnection();
        Statement stmt = conn.createStatement()) {
      ResultSet rs = stmt.executeQuery(tableDiscoveryQuery);
      while (rs.next()) {
        tablesBuilder.add(rs.getString(1));
      }
      ImmutableList<String> tables = tablesBuilder.build();
      logger.info(
          String.format(
              "Discovered %d tables for DataSource: %s, tables: %s",
              tables.stream().count(), dataSource, tables));
      return tables;
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          String.format(
              "Transient connection error while discovering table list for datasource=%s",
              dataSource, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          String.format(
              "Non Transient connection error while discovering table list for datasource=%s",
              dataSource, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error(
          String.format(
              "Sql exception while discovering table list for datasource=%s cause=%s",
              dataSource, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }
  }

  /**
   * @param dataSource Provider for JDBC connection.
   * @param sourceSchemaReference Source database name and (optionally namespace)
   * @param tables Tables to migrate.
   * @return source table schema.
   * @throws SchemaDiscoveryException
   * @throws RetriableSchemaDiscoveryException
   *     <p><b>Note:</b>
   *     <p><b>Implementation Detail:</b>There is a choice to read from information schema table via
   *     a prepared statement, or read the same information through jdbc metaadata calls. The major
   *     part of parasing and mapping complexity is same in either route. We choose the route of
   *     reading information schema table directly, since:
   *     <ol>
   *       <li>With all other things equal, using a prepared statement to read information schema
   *           would be faster than making individual calls.
   *       <li>Various drivers have different properties that can affect the search scope of the
   *           calls.
   *     </ol>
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
        String.format(
            "Discovering table schema for Datasource: %s, JdbcSchemaReference: %s, tables: %s",
            dataSource, sourceSchemaReference, tables));

    String discoveryQuery = getSchemaDiscoveryQuery(sourceSchemaReference, tables.size());

    Map<String, ImmutableMap.Builder<String, SourceColumnType>> builders = new HashMap<>();
    tables.forEach(table -> builders.put(table, ImmutableMap.builder()));

    try (Connection conn = dataSource.getConnection();
        PreparedStatement statement = conn.prepareStatement(discoveryQuery)) {
      statement.setFetchSize(1000);
      for (int i = 0; i < tables.size(); i++) {
        statement.setString(i + 1, tables.get(i));
      }
      ResultSet rs = statement.executeQuery();
      while (rs.next()) {
        String tableName = rs.getString("TABLE_NAME");
        String colName = rs.getString(InformationSchemaCols.NAME_COL);
        SourceColumnType colType = resultSetToSourceColumnType(rs);
        // MySQL 5.7 returns binary string metadata for aggregate MIN/MAX functions on BIT columns,
        // which prevents JDBC drivers from reading them as numeric longs.
        // We register them here to apply a "+ 0" cast in getBoundaryQuery to force a numeric
        // context.
        if ("BIT".equalsIgnoreCase(colType.getName())) {
          logger.debug(
              "Discovered BIT column '{}' in table '{}'; applying +0 cast to boundaries",
              colName,
              tableName);
          customBoundaryQueryColumnKeys.add(new ColumnKey(tableName, colName));
        }
        if (builders.containsKey(tableName)) {
          builders.get(tableName).put(colName, colType);
        }
      }
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          String.format(
              "Transient connection error while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          String.format(
              "Non Transient connection error while discovering table schema for datasource=%s, db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error(
          String.format(
              "Sql exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      // Already logged.
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableMap.Builder<String, ImmutableMap<String, SourceColumnType>> result =
        ImmutableMap.builder();
    builders.forEach((table, builder) -> result.put(table, builder.build()));

    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> tableSchema = result.build();
    logger.info(
        String.format(
            "Discovered table schema for Datasource: %s, JdbcSchemaReference: %s, tables: %s",
            dataSource, sourceSchemaReference, tables));

    return tableSchema;
  }

  /**
   * Check if INFORMATION_SCHEMA.COLLATIONS table has PAD_ATTRIBUTE column (MySQL 8.0+).
   *
   * @param conn Open database connection.
   * @return true if PAD_ATTRIBUTE column exists, false otherwise (e.g. MySQL 5.7).
   */
  private boolean checkIfPadAttributeExists(Connection conn) {
    String query =
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'COLLATIONS' AND COLUMN_NAME = 'PAD_ATTRIBUTE'";
    try (PreparedStatement stmt = conn.prepareStatement(query);
        ResultSet rs = stmt.executeQuery()) {
      if (rs.next()) {
        return rs.getInt(1) > 0;
      }
    } catch (SQLException e) {
      logger.warn("Failed to check if PAD_ATTRIBUTE exists, defaulting to false", e);
    }
    return false;
  }

  /**
   * Discover the indexes of tables to migrate.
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
        String.format(
            "Discovering Indexes for DataSource: %s, JdbcSchemaReference: %s, Tables: %s",
            dataSource, sourceSchemaReference, tables));

    Map<String, ImmutableList.Builder<SourceColumnIndexInfo>> builders = new HashMap<>();
    tables.forEach(table -> builders.put(table, ImmutableList.builder()));

    try (Connection conn = dataSource.getConnection()) {
      boolean padAttributeExists = checkIfPadAttributeExists(conn);
      String discoveryQuery =
          getIndexDiscoveryQuery(sourceSchemaReference, tables.size(), padAttributeExists);
      try (PreparedStatement statement = conn.prepareStatement(discoveryQuery)) {
        statement.setFetchSize(1000);
        for (int i = 0; i < tables.size(); i++) {
          statement.setString(i + 1, tables.get(i));
        }
        try (ResultSet rs = statement.executeQuery()) {
          while (rs.next()) {
            String tableName = rs.getString("TABLE_NAME");
            SourceColumnIndexInfo info = resultSetToSourceColumnIndexInfo(rs);
            if (builders.containsKey(tableName)) {
              builders.get(tableName).add(info);
            }
          }
        }
      }
    } catch (SQLTransientConnectionException e) {
      logger.warn(
          String.format(
              "Transient connection error while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      logger.error(
          String.format(
              "Non Transient connection error while discovering table indexes for datasource=%s, db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      logger.error(
          String.format(
              "Sql exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      // Already logged.
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    builders.forEach((table, builder) -> result.put(table, builder.build()));

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> tableIndexes = result.build();
    logger.info(
        String.format(
            "Discovered Indexes for DataSource: %s, JdbcSchemaReference: %s, Tables: %s",
            dataSource, sourceSchemaReference, tables));
    return tableIndexes;
  }

  protected static String getSchemaDiscoveryQuery(
      JdbcSchemaReference sourceSchemaReference, int numTables) {
    return "SELECT TABLE_NAME, "
        + String.join(",", InformationSchemaCols.colList())
        + " FROM INFORMATION_SCHEMA.Columns WHERE TABLE_SCHEMA = "
        + "'"
        + sourceSchemaReference.dbName()
        + "'"
        + " AND"
        + " TABLE_NAME IN "
        + DialectAdapter.generateInClause(numTables);
  }

  /**
   * Discover Indexed columns and their Collations(if applicable). You could try this on <a href =
   * https://www.db-fiddle.com/f/kRVPA5jDwZYNj2rsdtif4K/5>db-fiddle</a>
   *
   * @param sourceSchemaReference
   * @return
   */
  protected static String getIndexDiscoveryQuery(
      JdbcSchemaReference sourceSchemaReference, int numTables, boolean padAttributeExists) {
    // We are selecting only the necessary columns as are quering multiple tables
    // And we would like the resultset to be crisp.
    return "SELECT stats.TABLE_NAME, stats.COLUMN_NAME as '"
        + InformationSchemaStatsCols.COL_NAME_COL
        + "', "
        + "stats.INDEX_NAME as '"
        + InformationSchemaStatsCols.INDEX_NAME_COL
        + "', "
        + "stats.SEQ_IN_INDEX as '"
        + InformationSchemaStatsCols.ORDINAL_POS_COL
        + "', "
        + "stats.NON_UNIQUE as '"
        + InformationSchemaStatsCols.NON_UNIQ_COL
        + "', "
        + "stats.CARDINALITY as '"
        + InformationSchemaStatsCols.CARDINALITY_COL
        + "', "
        + "cols.COLUMN_TYPE as '"
        + InformationSchemaStatsCols.TYPE_COL
        + "', "
        + "cols.CHARACTER_MAXIMUM_LENGTH as '"
        + InformationSchemaStatsCols.CHAR_MAX_LENGTH_COL
        + "', "
        + "cols.CHARACTER_SET_NAME as '"
        + InformationSchemaStatsCols.CHARACTER_SET_COL
        + "', "
        + "cols.COLLATION_NAME as '"
        + InformationSchemaStatsCols.COLLATION_COL
        + "', "
        + "cols.DATETIME_PRECISION as '"
        + InformationSchemaStatsCols.DATETIME_PRECISION_COL
        + "', "
        + (padAttributeExists
            ? "collations.PAD_ATTRIBUTE as '" + InformationSchemaStatsCols.PAD_SPACE_COL + "', "
            : "'PAD SPACE' as '" + InformationSchemaStatsCols.PAD_SPACE_COL + "', ")
        + "cols.NUMERIC_SCALE as '"
        + InformationSchemaStatsCols.NUMERIC_SCALE_COL
        + "' "
        + " FROM INFORMATION_SCHEMA.STATISTICS stats"
        + " JOIN "
        + "INFORMATION_SCHEMA.COLUMNS cols"
        + " ON "
        + "stats.table_schema = cols.table_schema"
        + " AND stats.table_name = cols.table_name"
        + " AND stats.column_name = cols.column_name"
        + (padAttributeExists
            ? " LEFT JOIN INFORMATION_SCHEMA.COLLATIONS collations ON cols.COLLATION_NAME = collations.COLLATION_NAME"
            : "")
        + " WHERE stats.TABLE_SCHEMA = "
        + "'"
        + sourceSchemaReference.dbName()
        + "'"
        + " AND"
        + " stats.TABLE_NAME IN "
        + DialectAdapter.generateInClause(numTables);
  }

  private static final ImmutableMap<String, SourceColumnIndexInfo.IndexType> INDEX_TYPE_MAPPING =
      ImmutableMap.<String, SourceColumnIndexInfo.IndexType>builder()
          .put("BIGINT UNSIGNED", IndexType.BIG_INT_UNSIGNED)
          .put("BIGINT", IndexType.NUMERIC)
          .put("INTEGER", IndexType.NUMERIC)
          .put("INTEGER UNSIGNED", IndexType.NUMERIC)
          .put("MEDIUMINT", IndexType.NUMERIC)
          .put("SMALLINT", IndexType.NUMERIC)
          .put("TINYINT", IndexType.NUMERIC)
          .put("BIT", IndexType.NUMERIC)
          // String types: Ref https://dev.mysql.com/doc/refman/8.4/en/string-type-syntax.html
          .put("CHAR", IndexType.STRING)
          .put("VARCHAR", IndexType.STRING)
          // Mapping BINARY, VARBINARY and TINYBLOB to Java bigInteger
          // Ref https://dev.mysql.com/doc/refman/8.4/en/charset-binary-collations.html
          .put("BINARY", IndexType.BINARY)
          .put("VARBINARY", IndexType.BINARY)
          .put("TINYBLOB", IndexType.BINARY)
          .put("TINYTEXT", IndexType.STRING)
          .put("DATETIME", IndexType.TIME_STAMP)
          .put("TIMESTAMP", IndexType.TIME_STAMP)
          .put("BOOL", IndexType.NUMERIC)
          .put("YEAR", IndexType.NUMERIC)
          .put("DATE", IndexType.DATE)
          .put("DECIMAL", IndexType.DECIMAL)
          // Float is listed as numeric types in Mysql Ref
          // https://dev.mysql.com/doc/refman/8.4/en/numeric-types.html
          // But here the end goal is to map to a Java Float.class,
          // we need a distinct Source IndexType to map to Float.class
          .put("FLOAT", IndexType.FLOAT)
          .put("DOUBLE", IndexType.DOUBLE)
          // MySQL TIME type is closer to a java.time.Duration (which represents a time interval) as
          // opposed to a java.time.LocalTime (which represents wall-clock time in a 24-hour day)
          .put("TIME", IndexType.DURATION)
          .build();

  /**
   * Get the PadSpace attribute from {@link ResultSet} for index discovery query {@link
   * #getIndexDiscoveryQuery(JdbcSchemaReference, int)}. This method takes care of the fact that
   * older versions of MySQL notably Mysql5.7 don't have a {@link
   * InformationSchemaStatsCols#PAD_SPACE_COL} column and default to PAD SPACE comparisons.
   */
  @VisibleForTesting
  @Nullable
  protected String getPadSpaceString(ResultSet resultSet) throws SQLException {
    ResultSetMetaData metaData = resultSet.getMetaData();
    for (int i = 0; i < metaData.getColumnCount(); i++) {
      if (metaData.getColumnName(i + 1).equals(InformationSchemaStatsCols.PAD_SPACE_COL)) {
        return resultSet.getString(InformationSchemaStatsCols.PAD_SPACE_COL);
      }
    }
    // MySQL 5.7 does not have a PAD_ATTRIBUTE column in INFORMATION_SCHEMA.COLLATIONS.
    // In 5.7 all non-binary string comparisons follow PAD SPACE rules (trailing spaces ignored).
    // We default to that behaviour so that partitioning is correct on both 5.7 and 8.x.
    logger.info(
        "Did not find {} column in INFORMATION_SCHEMA.COLLATIONS table. Assuming PAD-SPACE collation for non-binary strings as per MySQL5.7 spec",
        InformationSchemaStatsCols.PAD_SPACE_COL);
    return PAD_SPACE;
  }

  private SourceColumnIndexInfo resultSetToSourceColumnIndexInfo(ResultSet rs) throws SQLException {
    String colName = rs.getString(InformationSchemaStatsCols.COL_NAME_COL);
    String indexName = rs.getString(InformationSchemaStatsCols.INDEX_NAME_COL);
    boolean isUnique = !rs.getBoolean(InformationSchemaStatsCols.NON_UNIQ_COL);
    boolean isPrimary = indexName.trim().toUpperCase().equals("PRIMARY");
    long cardinality = rs.getLong(InformationSchemaStatsCols.CARDINALITY_COL);
    long ordinalPosition = rs.getLong(InformationSchemaStatsCols.ORDINAL_POS_COL);
    @Nullable Integer stringMaxLength = rs.getInt(InformationSchemaStatsCols.CHAR_MAX_LENGTH_COL);
    if (rs.wasNull()) {
      stringMaxLength = null;
    }
    @Nullable String characterSet = rs.getString(InformationSchemaStatsCols.CHARACTER_SET_COL);
    @Nullable String collation = rs.getString(InformationSchemaStatsCols.COLLATION_COL);
    @Nullable String padSpace = getPadSpaceString(rs);
    int numericScale = rs.getInt(InformationSchemaStatsCols.NUMERIC_SCALE_COL);
    boolean hasNumericScale = !rs.wasNull();
    @Nullable
    Integer datetimePrecision = rs.getInt(InformationSchemaStatsCols.DATETIME_PRECISION_COL);
    if (rs.wasNull()) {
      datetimePrecision = null;
    }
    logger.debug(
        "Discovered column {} from index {}, isUnique {}, isPrimary {}, cardinality {}, ordinalPosition {}, character-set {}, collation {}, pad-space {}, numericScale {}, datetimePrecision {}",
        colName,
        indexName,
        isUnique,
        isPrimary,
        cardinality,
        ordinalPosition,
        characterSet,
        collation,
        padSpace,
        numericScale,
        datetimePrecision);
    String columnType = normalizeColumnType(rs.getString(InformationSchemaStatsCols.TYPE_COL));
    IndexType indexType = INDEX_TYPE_MAPPING.getOrDefault(columnType, IndexType.OTHER);
    CollationReference collationReference = null;
    if (indexType.equals(IndexType.STRING)) {
      collationReference =
          CollationReference.builder()
              .setDbCharacterSet(escapeMySql(characterSet))
              .setDbCollation(escapeMySql(collation))
              .setPadSpace(
                  (padSpace == null) ? false : padSpace.trim().toUpperCase().equals(PAD_SPACE))
              .build();
    } else {
      stringMaxLength = null;
    }

    BigDecimal decimalStepSize = null;
    if (indexType.equals(IndexType.FLOAT) || indexType.equals(IndexType.DOUBLE)) {
      if (numericScale > 0) {
        // Example: If scale is 2, decimal step is 0.01
        decimalStepSize = BigDecimal.ONE.scaleByPowerOfTen(-numericScale);
      } else if (indexType.equals(IndexType.FLOAT)) {
        // Trying to pick a sane default 1e-5 (there is no defined default step for float point
        // type)
        decimalStepSize = new BigDecimal("0.00001");
      } else {
        // Trying to pick a sane default 1e-10 (there is no defined default step for double
        // type)
        decimalStepSize = new BigDecimal("0.0000000001");
      }
    }

    return SourceColumnIndexInfo.builder()
        .setColumnName(colName)
        .setIndexName(indexName)
        .setIsUnique(isUnique)
        .setIsPrimary(isPrimary)
        .setCardinality(cardinality)
        .setOrdinalPosition(ordinalPosition)
        .setIndexType(indexType)
        .setCollationReference(collationReference)
        .setStringMaxLength(stringMaxLength)
        .setNumericScale(hasNumericScale ? numericScale : null)
        .setDecimalStepSize(decimalStepSize)
        .setDatetimePrecision(datetimePrecision)
        .setColumnTypeName(columnType)
        .build();
  }

  @VisibleForTesting
  protected static String escapeMySql(String input) {
    if (input.startsWith("`")) {
      return input;
    } else {
      return "`" + input + "`";
    }
  }

  private SourceColumnType resultSetToSourceColumnType(ResultSet rs) throws SQLException {
    String colType = normalizeColumnType(rs.getString(InformationSchemaCols.TYPE_COL));
    long charMaxLength = rs.getLong(InformationSchemaCols.CHAR_MAX_LENGTH_COL);
    boolean isStringTypeColum = !rs.wasNull();
    if (isStringTypeColum) {
      return new SourceColumnType(colType, new Long[] {charMaxLength}, null);
    }
    long numericPrecision = rs.getLong(InformationSchemaCols.NUMERIC_PRECISION_COL);
    boolean typeHasPrecision = !rs.wasNull();
    long numericScale = rs.getLong(InformationSchemaCols.NUMERIC_SCALE_COL);
    boolean typeHasScale = !rs.wasNull();
    if (typeHasPrecision && typeHasScale) {
      return new SourceColumnType(colType, new Long[] {numericPrecision, numericScale}, null);
    } else if (typeHasPrecision) {
      return new SourceColumnType(colType, new Long[] {numericPrecision}, null);
    } else {
      return new SourceColumnType(colType, new Long[] {}, null);
    }
  }

  private static final Pattern normalizeColumnTypeDisplayWidths = Pattern.compile("\\([^()]*\\)");
  private static final Pattern normalizedColumnTypeMultiSpaces = Pattern.compile("( )+");
  private static final ImmutableMap<String, String> mySQlTypeAliases =
      ImmutableMap.of(
          "DOUBLE PRECISION",
          "DOUBLE",
          "DEC",
          "DECIMAL",
          "INT",
          "INTEGER",
          "INT UNSIGNED",
          "INTEGER UNSIGNED",
          "BOOLEAN",
          "BOOL");

  private String normalizeColumnType(String columnType) {

    // Remove Display Widths, for example FLOAT(5) Becomes FLOAT.
    // Note that for numeric types, Display widths have nothing to do with data precision.
    // Precision and scale are conveyed by the respective columns in the system tables where ever
    // relevant.
    // For string types, the width is also present in `CHARACTER_MAX_LENGTH` column, which is what
    // we use for mapping.
    String columnTypeWithoutDisplayWidth =
        normalizeColumnTypeDisplayWidths.matcher(columnType).replaceAll("").toUpperCase();

    // Remove Unsigned as the unified type mapping (except for BIGINT) does not care about unsigned
    // type.
    // TODO(vardhanvthigle): CHECK HOW does SIGNED INTEGER MAPPING work,
    //  if it does not, we might need to deviate a bit from the unified mapping.
    //  Mapping signed/unsigned small and medium integers to integer will always work.
    String normalizedType = columnTypeWithoutDisplayWidth;
    if (!columnTypeWithoutDisplayWidth.contains("BIGINT")
        && !columnTypeWithoutDisplayWidth.startsWith("INT")) {
      normalizedType = normalizedType.replaceAll("UNSIGNED", "");
    }
    // Removing Display widths or `Unsigned` can potentially leave with either multiple spaces or
    // tailing white space.
    normalizedType = normalizedColumnTypeMultiSpaces.matcher(normalizedType).replaceAll(" ").trim();

    // Some types are aliased, for example `int` and `integer` are aliased.
    return mySQlTypeAliases.getOrDefault(normalizedType, normalizedType);
  }

  private String addWhereClause(String query, ImmutableList<String> partitionColumns) {

    // Implementation detail, using StringBuilder since we are generating the query in a loop.
    StringBuilder queryBuilder = new StringBuilder(query);

    boolean firstDone = false;
    for (String partitionColumn : partitionColumns) {

      if (firstDone) {
        // Add AND for iteration after first.
        queryBuilder.append(" AND ");
      } else {
        // add `where` only for first iteration.
        queryBuilder.append(" WHERE ");
      }

      // Include the column?
      queryBuilder.append("((? = FALSE) OR ");
      // range to define the where clause. `col >= range.start() AND (col < range.end() OR
      // (range.isLast() = TRUE AND col = range.end()))`
      queryBuilder.append(
          String.format("(%1$s >= ? AND (%1$s < ? OR (? = TRUE AND %1$s = ?)))", partitionColumn));
      queryBuilder.append(")");
      firstDone = true;
    }
    return queryBuilder.toString();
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
    return addWhereClause(
        "select * from " + tableSplitSpecification.tableIdentifier().tableName(), partitionColumns);
  }

  /**
   * Get query for the prepared statement to count a given range.
   *
   * @param tableName name of the table to read.
   * @param partitionColumns partition columns.
   * @param timeoutMillis timeout of the count query in milliseconds. Set to 0 to disable timeout.
   * @return Query Statement.
   */
  @Override
  public String getCountQuery(
      String tableName, ImmutableList<String> partitionColumns, long timeoutMillis) {
    return addWhereClause(
        String.format(
            "select /*+ MAX_EXECUTION_TIME(%s) */ COUNT(*) from %s", timeoutMillis, tableName),
        partitionColumns);
  }

  /**
   * Get query for the prepared statement to get min and max of a given column, optionally in the
   * context of a parent range.
   *
   * @param tableSplitSpecification specification for the table to read.
   * @param partitionColumn target partition column for primary-key partitioning.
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
    if (customBoundaryQueryColumnKeys.contains(new ColumnKey(tableName, colName))) {
      return BoundaryQuery.ofSql(
          addWhereClause(
              String.format("select MIN(%s + 0),MAX(%s + 0) from %s", colName, colName, tableName),
              partitionColumns));
    }
    return BoundaryQuery.ofSql(
        addWhereClause(
            String.format("select MIN(%s),MAX(%s) from %s", colName, colName, tableName),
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
   * Check if a given {@link SQLException} is a timeout. The implementation needs to check for
   * dialect specific {@link SQLException#getSQLState() SqlState} and {@link
   * SQLException#getErrorCode() ErrorCode} to check if the exception indicates a server side
   * timeout. The client side timeout would be already checked for by handling {@link
   * SQLTimeoutException}, so the implementation does not need to check for the same.
   */
  @Override
  public boolean checkForTimeout(SQLException exception) {
    if (exception.getSQLState() != null) {
      if (TIMEOUT_SQL_STATES.contains(exception.getSQLState().toLowerCase())) {
        return true;
      }
    }
    if (TIMEOUT_SQL_ERROR_CODES.contains(exception.getErrorCode())) {
      return true;
    }
    return false;
  }

  /**
   * Get Query that returns order of collation. The query must return all the characters in the
   * character set with the columns listed in {@link CollationOrderRow.CollationsOrderQueryColumns}.
   *
   * @param dbCharset character set used by the database for which collation ordering has to be
   *     found.
   * @param dbCollation collation set used by the database for which collation ordering has to be
   *     found.
   * @param padSpace pad space used by the database for which collation ordering has to be found.
   */
  @Override
  public String getCollationsOrderQuery(String dbCharset, String dbCollation, boolean padSpace) {
    String query = resourceAsString(COLLATIONS_QUERY_RESOURCE_PATH);
    Map<String, String> tags = new HashMap<>();
    tags.put("'" + CHARSET_REPLACEMENT_TAG + "'", "'" + dbCharset + "'");
    tags.put("'" + COLLATION_REPLACEMENT_TAG + "'", "'" + dbCollation + "'");
    // Queries with size > max_allowed_packet get rejected by
    // the db. max_allowed_packet is generally around 16Mb which is a lot for our use case.
    return replaceTagsAndSanitize(query, tags);
  }

  private static class CharacterWeightRow {
    final int codepoint;
    final byte[] weight;
    final boolean isEmpty;
    final boolean isSpace;

    CharacterWeightRow(int codepoint, byte[] weight, boolean isEmpty, boolean isSpace) {
      this.codepoint = codepoint;
      this.weight = weight;
      this.isEmpty = isEmpty;
      this.isSpace = isSpace;
    }

    static CharacterWeightRow fromRS(ResultSet rs) throws SQLException {
      String charsetChar =
          rs.getString(CollationOrderRow.CollationsOrderQueryColumns.CHARSET_CHAR_COL);
      if (charsetChar == null
          || charsetChar.isEmpty()
          || charsetChar.codePointCount(0, charsetChar.length()) > 1) {
        return null;
      }
      int c = charsetChar.codePointAt(0);
      byte[] w = rs.getBytes(CollationOrderRow.CollationsOrderQueryColumns.WEIGHT_COL);
      boolean isEmpty = rs.getBoolean(CollationOrderRow.CollationsOrderQueryColumns.IS_EMPTY_COL);
      boolean isSpace = rs.getBoolean(CollationOrderRow.CollationsOrderQueryColumns.IS_SPACE_COL);

      if (w == null && !isEmpty) {
        return null;
      }
      return new CharacterWeightRow(c, w, isEmpty, isSpace);
    }
  }

  /**
   * Processes the collation result set from the database to compute in-memory collation ranks and
   * equivalence groupings for both standard collation and pad space collation modes.
   *
   * <p>MySQL 5.7 does not support window functions like {@code DENSE_RANK() OVER (ORDER BY
   * weight)}, so character weights returned from {@code WEIGHT_STRING()} queries are grouped and
   * ranked here in Java memory using lexicographical byte ordering.
   */
  @Override
  public List<CollationOrderRow> processCollationResultSet(
      ResultSet rs, CollationReference collationReference) throws SQLException {

    List<CharacterWeightRow> rows = new ArrayList<>();
    while (rs.next()) {
      CharacterWeightRow weightRow = CharacterWeightRow.fromRS(rs);
      if (weightRow != null) {
        rows.add(weightRow);
      }
    }

    List<CharacterWeightRow> uniqueRows = new ArrayList<>();
    Set<Integer> seenCodepoints = new HashSet<>();
    for (CharacterWeightRow row : rows) {
      if (seenCodepoints.add(row.codepoint)) {
        uniqueRows.add(row);
      } else {
        logger.warn("Skipping duplicate codepoint={} for {}", row.codepoint, collationReference);
      }
    }
    rows = uniqueRows;

    // Groups codepoints by their collation weight byte array in lexicographical order for
    // non-trailing / standard collation comparison.
    Map<byte[], List<CharacterWeightRow>> ntGroupsMap =
        new TreeMap<>(UnsignedBytes.lexicographicalComparator());
    for (CharacterWeightRow row : rows) {
      if (!row.isEmpty) {
        byte[] keyNt = (row.weight != null) ? row.weight : new byte[0];
        ntGroupsMap.computeIfAbsent(keyNt, k -> new ArrayList<>()).add(row);
      }
    }

    // Maps each codepoint to its computed dense rank (ntRank) and its primary equivalent character
    // codepoint (ntEquivalent) for standard collation.
    Map<Integer, Long> ntRank = new HashMap<>();
    Map<Integer, Integer> ntEquivalent = new HashMap<>();
    long rank = 0;
    for (List<CharacterWeightRow> group : ntGroupsMap.values()) {
      int equiv = group.get(0).codepoint;
      for (CharacterWeightRow row : group) {
        ntRank.put(row.codepoint, rank);
        ntEquivalent.put(row.codepoint, equiv);
      }
      rank++;
    }

    // Groups non-empty, non-space codepoints by weight bytes for Pad Space collation comparison
    // where trailing spaces are ignored.
    Map<byte[], List<CharacterWeightRow>> tGroupsMap =
        new TreeMap<>(UnsignedBytes.lexicographicalComparator());
    for (CharacterWeightRow row : rows) {
      if (!row.isEmpty && !row.isSpace) {
        byte[] keyT = (row.weight != null) ? row.weight : new byte[0];
        tGroupsMap.computeIfAbsent(keyT, k -> new ArrayList<>()).add(row);
      }
    }

    // Maps each codepoint to its Pad Space dense rank (tRank) and primary equivalent character
    // codepoint (tEquivalent).
    Map<Integer, Long> tRank = new HashMap<>();
    Map<Integer, Integer> tEquivalent = new HashMap<>();
    long tRankVal = 0;
    for (List<CharacterWeightRow> group : tGroupsMap.values()) {
      int equiv = group.get(0).codepoint;
      for (CharacterWeightRow row : group) {
        tRank.put(row.codepoint, tRankVal);
        tEquivalent.put(row.codepoint, equiv);
      }
      tRankVal++;
    }

    List<CollationOrderRow> result = new ArrayList<>();
    for (CharacterWeightRow row : rows) {
      long codepointRank = ntRank.getOrDefault(row.codepoint, 0L);
      long codepointRankPs = tRank.getOrDefault(row.codepoint, 0L);
      int equivalentChar = ntEquivalent.getOrDefault(row.codepoint, row.codepoint);
      int equivalentCharPs = tEquivalent.getOrDefault(row.codepoint, row.codepoint);
      result.add(
          CollationOrderRow.builder()
              .setCharsetChar(new String(Character.toChars(row.codepoint)))
              .setEquivalentChar(new String(Character.toChars(equivalentChar)))
              .setCodepointRank(codepointRank)
              .setEquivalentCharPadSpace(new String(Character.toChars(equivalentCharPs)))
              .setCodepointRankPadSpace(codepointRankPs)
              .setIsEmpty(row.isEmpty)
              .setIsSpace(row.isSpace)
              .build());
    }
    result.sort(
        Comparator.comparingLong(CollationOrderRow::codepointRank)
            .thenComparing(CollationOrderRow::charsetChar));
    return result;
  }

  /**
   * Version of MySql.
   *
   * <p>The collation order query (used for string range splitting) works on both {@link #DEFAULT}
   * (MySQL 8.0+) and {@link #MYSQL_5_7} using the same SQL file. The file uses temporary tables and
   * GROUP BY joins instead of window functions (FIRST_VALUE / DENSE_RANK), which are only available
   * in MySQL 8.0+. This approach is also a performance improvement on 8.0 because the expensive
   * codepoint cross-join is materialised once rather than being re-evaluated as a nested subquery
   * inside each window partition.
   *
   * <p>The count query uses the {@code MAX_EXECUTION_TIME} optimizer hint, which is supported from
   * MySQL 5.7.8+. For earlier 5.7 patch releases the hint is silently ignored by MySQL.
   */
  public enum MySqlVersion {
    /** MySQL 8.0 and later (default). */
    DEFAULT,
    /** MySQL 5.7.x. */
    MYSQL_5_7,
  }

  protected static final class InformationSchemaCols {
    public static final String NAME_COL = "COLUMN_NAME";
    public static final String TYPE_COL = "COLUMN_TYPE";
    public static final String CHAR_MAX_LENGTH_COL = "CHARACTER_MAXIMUM_LENGTH";
    public static final String NUMERIC_PRECISION_COL = "NUMERIC_PRECISION";
    public static final String NUMERIC_SCALE_COL = "NUMERIC_SCALE";

    public static ImmutableList<String> colList() {
      return ImmutableList.of(
          NAME_COL, TYPE_COL, CHAR_MAX_LENGTH_COL, NUMERIC_PRECISION_COL, NUMERIC_SCALE_COL);
    }

    private InformationSchemaCols() {}
  }

  protected static final class InformationSchemaStatsCols {
    public static final String COL_NAME_COL = "stats.COLUMN_NAME";
    public static final String INDEX_NAME_COL = "stats.INDEX_NAME";
    public static final String ORDINAL_POS_COL = "stats.SEQ_IN_INDEX";
    public static final String NON_UNIQ_COL = "stats.NON_UNIQUE";
    public static final String CARDINALITY_COL = "stats.CARDINALITY";

    public static final String TYPE_COL = "cols.COLUMN_TYPE";
    public static final String CHAR_MAX_LENGTH_COL = "cols.CHARACTER_MAXIMUM_LENGTH";
    public static final String CHARACTER_SET_COL = "cols.CHARACTER_SET_NAME";
    public static final String COLLATION_COL = "cols.COLLATION_NAME";
    public static final String DATETIME_PRECISION_COL = "cols.DATETIME_PRECISION";

    // MySQL 5.7 does not expose PAD_ATTRIBUTE; the adapter defaults to PAD SPACE in that case.
    public static final String PAD_SPACE_COL = "collations.PAD_ATTRIBUTE";

    public static final String NUMERIC_SCALE_COL = "cols.NUMERIC_SCALE";

    public static ImmutableList<String> colList() {
      return ImmutableList.of(
          COL_NAME_COL,
          INDEX_NAME_COL,
          ORDINAL_POS_COL,
          NON_UNIQ_COL,
          CARDINALITY_COL,
          TYPE_COL,
          CHAR_MAX_LENGTH_COL,
          CHARACTER_SET_COL,
          COLLATION_COL,
          PAD_SPACE_COL,
          NUMERIC_SCALE_COL,
          DATETIME_PRECISION_COL);
    }

    private InformationSchemaStatsCols() {}
  }

  @Override
  public Duration extractBoundaryDuration(ResultSet rs, int index) throws SQLException {
    return MysqlTimeConverter.toDuration(rs.getBytes(index));
  }

  private static final class ColumnKey implements Serializable {
    private static final long serialVersionUID = 1L;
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
      return identifier.replace("`", "").replace("\"", "").toLowerCase();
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

    @Override
    public String toString() {
      return tableName + "." + columnName;
    }
  }
}
