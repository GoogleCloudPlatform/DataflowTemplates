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
package com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.dialectadapter.oracle;

import com.google.cloud.teleport.v2.constants.MetricCounters;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.DialectAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcSourceRowMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterAdapterUtils;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.SQLTransientException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OracleDialectAdapter implements DialectAdapter {

  private final Counter schemaDiscoveryErrors =
      Metrics.counter(JdbcSourceRowMapper.class, MetricCounters.READER_SCHEMA_DISCOVERY_ERRORS);
  private static final Logger LOGGER = LoggerFactory.getLogger(OracleDialectAdapter.class);
  private static final int UNCONSTRAINED_NUMBER_SCALE = -127;

  /** Source-specific default physical partition sizing for Oracle heap tables. */
  @VisibleForTesting
  static final PhysicalPartitionTarget DEFAULT_PHYSICAL_PARTITION_TARGET =
      PhysicalPartitionTarget.builder()
          .setMinPartitionBytes(1L * 1024L * 1024L) // 1 MiB
          .setTargetPartitionBytes(32L * 1024L * 1024L) // 32 MiB
          .setMaxPartitionBytes(256L * 1024L * 1024L) // 256 MiB
          .build();

  /** Fetch size for dictionary discovery queries to avoid ojdbc's default 10-row prefetch. */
  @VisibleForTesting static final int DISCOVERY_FETCH_SIZE = 1000;

  /**
   * Heap tables of an owner. Excluded: index-organized, clustered, temporary, nested, secondary,
   * and dropped tables, which have no heap segment of their own that can be read by ROWID range.
   * External tables are excluded via a separate {@link #EXTERNAL_TABLES_QUERY} lookup to avoid
   * correlated subquery overhead on large schemas. The size is {@code NUM_ROWS * AVG_ROW_LEN} from
   * optimizer statistics, or 0 if unknown.
   */
  @VisibleForTesting
  static final String HEAP_TABLES_QUERY =
      "SELECT T.TABLE_NAME, NVL(T.NUM_ROWS * T.AVG_ROW_LEN, 0) FROM ALL_TABLES T"
          + " WHERE T.OWNER = ? AND T.IOT_TYPE IS NULL AND T.TEMPORARY = 'N'"
          + " AND T.NESTED = 'NO' AND T.CLUSTER_NAME IS NULL"
          + " AND T.SECONDARY = 'N' AND NVL(T.DROPPED, 'NO') = 'NO'"
          + "%s";

  /** Also excludes hybrid partitioned tables (part internal, part external). Oracle 19c+. */
  @VisibleForTesting static final String HYBRID_FILTER = " AND T.HYBRID = 'NO'";

  /** External tables of an owner, excluded from heap-table physical partitioning. */
  @VisibleForTesting
  static final String EXTERNAL_TABLES_QUERY =
      "SELECT TABLE_NAME FROM ALL_EXTERNAL_TABLES WHERE OWNER = ?";

  /** Checks that the reader can read the extent map, without reading it. */
  @VisibleForTesting
  static final String LAYOUT_READABLE_QUERY = "SELECT 1 FROM SYS.DBA_EXTENTS WHERE 1 = 0";

  /** ORA-00904: invalid identifier. */
  private static final int ORA_INVALID_IDENTIFIER = 904;

  /** ORA-00942: table or view does not exist. Also raised when the view isn't granted. */
  private static final int ORA_TABLE_OR_VIEW_DOES_NOT_EXIST = 942;

  /** ORA-01031: insufficient privileges. */
  private static final int ORA_INSUFFICIENT_PRIVILEGES = 1031;

  /** ORA-01555: snapshot too old. */
  private static final int ORA_SNAPSHOT_TOO_OLD = 1555;

  /**
   * In bigfile tablespaces the relative file number is always 1024, and the file and block fields
   * of a ROWID together hold a 32-bit block number.
   */
  private static final long BIGFILE_RELATIVE_FNO = 1024;

  /** Blocks addressable by the block field of a ROWID (2^22). */
  private static final long ROWID_BLOCKS_PER_FILE = 4194304;

  private String quote(String identifier) {
    if (identifier == null) {
      return null;
    }
    if (identifier.startsWith("\"") && identifier.endsWith("\"")) {
      return identifier; // Already quoted
    }
    return "\"" + identifier + "\"";
  }

  private String addWhereClause(String query, ImmutableList<String> partitionColumns) {
    if (partitionColumns.isEmpty()) {
      return query;
    }
    StringBuilder queryBuilder = new StringBuilder(query + " WHERE ");
    boolean firstDone = false;
    for (String partitionColumn : partitionColumns) {
      if (firstDone) {
        queryBuilder.append(" AND ");
      }
      queryBuilder.append("((TO_CHAR(?) IN ('0', 'false', 'FALSE')) OR ");
      String quotedPart = quote(partitionColumn);
      queryBuilder.append(
          String.format(
              "(%1$s >= ? AND (%1$s < ? OR (TO_CHAR(?) IN ('1', 'true', 'TRUE') AND %1$s = ?)))",
              quotedPart));
      queryBuilder.append(")");
      firstDone = true;
    }
    return queryBuilder.toString();
  }

  @Override
  public String getReadQuery(
      TableSplitSpecification tableSplitSpecification, @Nullable Range range) {
    Preconditions.checkNotNull(tableSplitSpecification, "tableSplitSpecification cannot be null");
    if (tableSplitSpecification.partitionStrategy() == PartitionStrategy.PHYSICAL_PARTITION) {
      Preconditions.checkArgument(
          range != null && range.isPhysicalPartition(),
          "PHYSICAL_PARTITION read query requires a non-null physical partition range, got %s for"
              + " table %s",
          range,
          tableSplitSpecification.tableIdentifier());
      return getPhysicalPartitionReadQuery(
          tableSplitSpecification.tableIdentifier().tableName(),
          range.start() != null,
          range.end() != null);
    }
    ImmutableList<String> partitionColumns =
        UniformSplitterAdapterUtils.getPrimaryKeyPartitionColumns(
            this, tableSplitSpecification, range);
    return addWhereClause(
        "SELECT * FROM " + quote(tableSplitSpecification.tableIdentifier().tableName()),
        partitionColumns);
  }

  /**
   * Builds a ROWID range read query. Oracle executes ROWID range predicates as {@code TABLE ACCESS
   * BY ROWID RANGE}, scanning only the blocks in the range with multiblock reads. {@code
   * NO_PARALLEL} prevents tables configured with {@code PARALLEL} DDL or {@code
   * PARALLEL_DEGREE_POLICY = AUTO} from spawning PX servers on top of Dataflow's connection
   * concurrency.
   */
  private String getPhysicalPartitionReadQuery(String tableName, boolean hasStart, boolean hasEnd) {
    StringBuilder query =
        new StringBuilder("SELECT /*+ NO_PARALLEL */ * FROM ").append(quote(tableName));
    if (hasStart) {
      query.append(" WHERE ROWID >= CHARTOROWID(?)");
    }
    if (hasEnd) {
      query.append(hasStart ? " AND" : " WHERE").append(" ROWID < CHARTOROWID(?)");
    }
    return query.toString();
  }

  @Override
  public void setRangeQueryParameters(
      TableSplitSpecification tableSplitSpecification,
      Range range,
      PreparedStatement preparedStatement)
      throws SQLException {
    Preconditions.checkNotNull(tableSplitSpecification, "tableSplitSpecification cannot be null");
    Preconditions.checkNotNull(range, "range cannot be null");
    Preconditions.checkNotNull(preparedStatement, "preparedStatement cannot be null");
    if (tableSplitSpecification.partitionStrategy() == PartitionStrategy.PHYSICAL_PARTITION) {
      Preconditions.checkArgument(
          range.isPhysicalPartition(),
          "PHYSICAL_PARTITION range parameters require a physical partition range, got %s for"
              + " table %s",
          range,
          tableSplitSpecification.tableIdentifier());
      int parameterIdx = 1;
      if (range.start() != null) {
        Preconditions.checkArgument(
            range.start() instanceof String,
            "Expected String ROWID start bound, got %s for table %s",
            range.start().getClass().getName(),
            tableSplitSpecification.tableIdentifier());
        preparedStatement.setString(parameterIdx++, (String) range.start());
      }
      if (range.end() != null) {
        Preconditions.checkArgument(
            range.end() instanceof String,
            "Expected String ROWID end bound, got %s for table %s",
            range.end().getClass().getName(),
            tableSplitSpecification.tableIdentifier());
        preparedStatement.setString(parameterIdx++, (String) range.end());
      }
      return;
    }
    UniformSplitterAdapterUtils.setPrimaryKeyRangeParameters(
        this, tableSplitSpecification, range, preparedStatement);
  }

  /**
   * Returns the Oracle ROWID boundary query derived from the table's extent map, placing a split
   * point every partition's worth of allocated bytes while walking the extents of every segment of
   * the table (one per partition/subpartition) in ROWID order. This follows the same layout
   * strategy as {@code DBMS_PARALLEL_EXECUTE.CREATE_CHUNKS_BY_ROWID} and reads only the data
   * dictionary.
   *
   * <p>Each split point is the ROWID of row 0 of a block, ordered by data object id and block
   * address (Oracle's ROWID comparison order). The partition size follows {@link
   * PhysicalPartitionTarget#partitionBytes(long)}, using the table's real allocated heap bytes
   * ({@code TABLE}, {@code TABLE PARTITION}, {@code TABLE SUBPARTITION}). Out-of-line {@code
   * LOBSEGMENT} / {@code LOB PARTITION} storage is not included in the byte sum, so tables whose
   * data lives mostly in out-of-line LOBs are sized by their heap segment bytes.
   */
  @Override
  public BoundaryQuery getPhysicalPartitionBoundaryQuery(
      TableSplitSpecification tableSplitSpecification) {
    Preconditions.checkNotNull(tableSplitSpecification, "tableSplitSpecification cannot be null");
    Preconditions.checkArgument(
        tableSplitSpecification.partitionStrategy() == PartitionStrategy.PHYSICAL_PARTITION
            && tableSplitSpecification.partitionMetadata() instanceof PhysicalPartitionMetadata,
        "Physical partition boundary query requires strategy %s with PhysicalPartitionMetadata,"
            + " got strategy=%s, metadata=%s for table %s",
        PartitionStrategy.PHYSICAL_PARTITION,
        tableSplitSpecification.partitionStrategy(),
        tableSplitSpecification.partitionMetadata(),
        tableSplitSpecification.tableIdentifier());
    PhysicalPartitionMetadata metadata =
        (PhysicalPartitionMetadata) tableSplitSpecification.partitionMetadata();
    PhysicalPartitionTable table = metadata.table();
    PhysicalPartitionTarget target = metadata.target();

    ImmutableList.Builder<Object> bindValues = ImmutableList.builder();
    bindValues.add(table.owner(), table.tableName());
    String targetExpression;
    if (target.numPartitionsHint() != null) {
      targetExpression = "CEIL(C.TOTAL / CAST(? AS NUMBER))";
      bindValues.add(target.numPartitionsHint());
    } else {
      targetExpression = "CAST(? AS NUMBER)";
      bindValues.add(target.targetPartitionBytes());
    }
    bindValues.add(target.minPartitionBytes(), target.maxPartitionBytes(), target.maxPartitions());
    String sql =
        "WITH X AS ("
            + "SELECT O.DATA_OBJECT_ID OBJD, E.RELATIVE_FNO RFNO, E.BLOCK_ID BID, E.BLOCKS BLKS,"
            + " E.BYTES BYTES, E.BYTES / E.BLOCKS BS,"
            + " CASE WHEN E.RELATIVE_FNO = "
            + BIGFILE_RELATIVE_FNO
            + " THEN 1 ELSE 0 END BIG,"
            + " NVL(SUM(E.BYTES) OVER (ORDER BY O.DATA_OBJECT_ID, E.RELATIVE_FNO, E.BLOCK_ID"
            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) CUM"
            + " FROM SYS.DBA_EXTENTS E"
            + " JOIN ALL_OBJECTS O ON O.OWNER = E.OWNER AND O.OBJECT_NAME = E.SEGMENT_NAME"
            + " AND NVL(O.SUBOBJECT_NAME, CHR(0)) = NVL(E.PARTITION_NAME, CHR(0))"
            + " AND O.OBJECT_TYPE = E.SEGMENT_TYPE AND O.DATA_OBJECT_ID IS NOT NULL"
            + " WHERE E.OWNER = ? AND E.SEGMENT_NAME = ?"
            + " AND E.SEGMENT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION')"
            + " AND E.BLOCKS > 0 AND E.BYTES > 0),"
            + " C AS (SELECT NVL(SUM(X.BYTES), 0) TOTAL, NVL(MAX(X.BYTES), 0) MAX_BYTES FROM X),"
            + " S AS (SELECT C.TOTAL, C.MAX_BYTES, GREATEST(LEAST(GREATEST("
            + targetExpression
            + ", CAST(? AS NUMBER)), CAST(? AS NUMBER)), CEIL(C.TOTAL / CAST(? AS NUMBER)), 1)"
            + " CB FROM C),"
            + " K AS (SELECT LEVEL - 1 I FROM DUAL"
            + " CONNECT BY LEVEL <= (SELECT GREATEST(CEIL(S.MAX_BYTES / S.CB), 1) FROM S)),"
            + " B AS (SELECT X.OBJD, X.BIG, X.RFNO, X.BID, X.BLKS,"
            + " X.BID + TRUNC((CEIL(X.CUM / S.CB) * S.CB + K.I * S.CB - X.CUM) / X.BS) BLK,"
            + " CEIL(X.CUM / S.CB) * S.CB + K.I * S.CB POS"
            + " FROM X CROSS JOIN S JOIN K ON K.I < CEIL(X.BYTES / S.CB)"
            + " WHERE CEIL(X.CUM / S.CB) * S.CB < X.CUM + X.BYTES),"
            + " R AS (SELECT ROWIDTOCHAR(CASE WHEN B.BIG = 1"
            + " THEN DBMS_ROWID.ROWID_CREATE(1, B.OBJD, TRUNC(B.BLK / "
            + ROWID_BLOCKS_PER_FILE
            + "), MOD(B.BLK, "
            + ROWID_BLOCKS_PER_FILE
            + "), 0)"
            + " ELSE DBMS_ROWID.ROWID_CREATE(1, B.OBJD, B.RFNO, B.BLK, 0) END) RID, B.OBJD,"
            + " CASE WHEN B.BIG = 1 THEN B.BLK ELSE B.RFNO * "
            + ROWID_BLOCKS_PER_FILE
            + " + B.BLK END DBA"
            + " FROM B WHERE B.BLK < B.BID + B.BLKS AND B.POS > 0)"
            + " SELECT R.RID, S.TOTAL FROM S LEFT JOIN R ON 1 = 1 ORDER BY R.OBJD, R.DBA";
    String nonEmptyProbeSql =
        "SELECT 1 FROM "
            + quoteName(table.owner())
            + "."
            + quoteName(table.tableName())
            + " WHERE ROWNUM = 1";
    return BoundaryQuery.create(sql, bindValues.build(), nonEmptyProbeSql);
  }

  /** Quotes a name exactly as stored in the data dictionary. */
  private static String quoteName(String name) {
    return "\"" + name.replace("\"", "\"\"") + "\"";
  }

  @Override
  public String getCountQuery(
      String tableName, ImmutableList<String> partitionColumns, long timeoutMillis) {
    return addWhereClause("SELECT COUNT(*) FROM " + quote(tableName), partitionColumns);
  }

  @Override
  public String getBoundaryQuery(
      String tableName, ImmutableList<String> partitionColumns, String colName) {
    return addWhereClause(
        "SELECT MIN(" + quote(colName) + "), MAX(" + quote(colName) + ") FROM " + quote(tableName),
        partitionColumns);
  }

  @Override
  public boolean checkForTimeout(SQLException exception) {
    if (exception instanceof java.sql.SQLTimeoutException) {
      return true;
    }
    int errorCode = exception.getErrorCode();
    if (errorCode == 1013 || errorCode == 3156) {
      // ORA-01013: user requested cancel (query timeout)
      // ORA-03156: OCI call timed out
      return true;
    }
    return false;
  }

  @Override
  public String getCollationsOrderQuery(String dbCharset, String dbCollation, boolean padSpace) {
    return "SELECT 1 FROM DUAL WHERE 1=0";
  }

  private String resolveSchemaName(
      JdbcSchemaReference sourceSchemaReference, Connection conn, DatabaseMetaData metaData)
      throws SQLException {
    String namespace = sourceSchemaReference.namespace();
    if (StringUtils.isNotBlank(namespace)) {
      return namespace;
    }
    // Prefer Connection.getSchema() (SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL in
    // ojdbc) because DatabaseMetaData.getUserName() returns raw connection credentials verbatim
    // without uppercasing unquoted Oracle usernames.
    String currentSchema = conn.getSchema();
    return StringUtils.isNotBlank(currentSchema) ? currentSchema : metaData.getUserName();
  }

  private String escapeLikePattern(String value, String escape) {
    if (value == null || StringUtils.isEmpty(escape)) {
      return value;
    }
    return value
        .replace(escape, escape + escape)
        .replace("%", escape + "%")
        .replace("_", escape + "_");
  }

  /**
   * Discovers Oracle heap tables that should be read by physical ROWID ranges. Reading a range of
   * ROWIDs scans that portion of the table with large sequential multiblock reads, whereas a
   * primary-key range scan requires an index lookup and random block read per row.
   *
   * <p>Partitions are planned from {@code DBA_EXTENTS}, the view exposing file and block numbers
   * for each extent. If eligible heap tables exist and the reader lacks access to {@code
   * DBA_EXTENTS}, this fails with a {@link SchemaDiscoveryException} naming the required grant
   * rather than silently falling back to primary-key range scans.
   */
  @Override
  public ImmutableMap<String, PartitionMetadata> discoverPartitionMetadata(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    if (tables.isEmpty()) {
      return ImmutableMap.of();
    }
    long startMillis = System.currentTimeMillis();
    try (Connection conn = dataSource.getConnection()) {
      String owner = resolveSchemaName(sourceSchemaReference, conn, conn.getMetaData());
      ImmutableMap<String, Long> heapTables = discoverHeapTables(conn, owner);
      ImmutableSet<String> externalTables =
          hasCandidateMatch(tables, heapTables)
              ? queryExternalTables(conn, owner)
              : ImmutableSet.of();
      ImmutableMap.Builder<String, PartitionMetadata> eligibleBuilder = ImmutableMap.builder();
      Set<String> seenTables = new HashSet<>();
      for (String table : tables) {
        if (!seenTables.add(table) || externalTables.contains(table)) {
          continue;
        }
        Long approxBytes = heapTables.get(table);
        if (approxBytes != null) {
          PhysicalPartitionTable partitionTable =
              PhysicalPartitionTable.builder()
                  .setOwner(owner)
                  .setTableName(table)
                  .setApproxTableBytes(Math.max(0L, approxBytes))
                  .build();
          eligibleBuilder.put(
              table,
              PhysicalPartitionMetadata.create(partitionTable, DEFAULT_PHYSICAL_PARTITION_TARGET));
        }
      }
      ImmutableMap<String, PartitionMetadata> eligible = eligibleBuilder.build();
      if (!eligible.isEmpty()) {
        checkLayoutReadable(conn, owner);
      }
      LOGGER.info(
          "Discovered {} of {} Oracle tables eligible for physical partitioning (owner={}) in {}"
              + " ms; remaining tables use primary-key partitioning.",
          eligible.size(),
          tables.size(),
          owner,
          System.currentTimeMillis() - startMillis);
      LOGGER.debug(
          "Oracle tables eligible for physical partitioning for owner {}: {}",
          owner,
          eligible.keySet());
      return eligible;
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          "Schema discovery exception while discovering partition metadata for datasource={} db={}",
          dataSource,
          sourceSchemaReference,
          e);
      schemaDiscoveryErrors.inc();
      throw e;
    } catch (SQLTransientException | SQLRecoverableException e) {
      LOGGER.warn(
          "Retriable SQL error while discovering partition metadata for datasource={} db={}",
          dataSource,
          sourceSchemaReference,
          e);
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLException e) {
      if (isRetriableDiscoverySqlException(e)) {
        LOGGER.warn(
            "Retriable SQL error while discovering partition metadata for datasource={} db={}",
            dataSource,
            sourceSchemaReference,
            e);
        schemaDiscoveryErrors.inc();
        throw new RetriableSchemaDiscoveryException(e);
      }
      LOGGER.error(
          "Fatal SQL error while discovering partition metadata for datasource={} db={}",
          dataSource,
          sourceSchemaReference,
          e);
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    }
  }

  private boolean isRetriableDiscoverySqlException(SQLException e) {
    return checkForTimeout(e) || e.getErrorCode() == ORA_SNAPSHOT_TOO_OLD;
  }

  private static boolean hasCandidateMatch(
      ImmutableList<String> tables, ImmutableMap<String, Long> heapTables) {
    if (heapTables.isEmpty()) {
      return false;
    }
    for (String table : tables) {
      if (heapTables.containsKey(table)) {
        return true;
      }
    }
    return false;
  }

  private static ImmutableMap<String, Long> discoverHeapTables(Connection conn, String owner)
      throws SQLException {
    try {
      return queryHeapTables(conn, owner, String.format(HEAP_TABLES_QUERY, HYBRID_FILTER));
    } catch (SQLException e) {
      if (e.getErrorCode() != ORA_INVALID_IDENTIFIER) {
        throw e;
      }
      // Before Oracle 19c, ALL_TABLES has no HYBRID column (and there are no hybrid tables).
      return queryHeapTables(conn, owner, String.format(HEAP_TABLES_QUERY, ""));
    }
  }

  private static ImmutableMap<String, Long> queryHeapTables(
      Connection conn, String owner, String query) throws SQLException {
    Map<String, Long> heapTables = new HashMap<>();
    try (PreparedStatement statement = conn.prepareStatement(query)) {
      statement.setFetchSize(DISCOVERY_FETCH_SIZE);
      statement.setString(1, owner);
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          String tableName = rs.getString(1);
          if (tableName != null) {
            heapTables.put(tableName, rs.getLong(2));
          }
        }
      }
    }
    return ImmutableMap.copyOf(heapTables);
  }

  private static ImmutableSet<String> queryExternalTables(Connection conn, String owner)
      throws SQLException {
    ImmutableSet.Builder<String> externalTables = ImmutableSet.builder();
    try (PreparedStatement statement = conn.prepareStatement(EXTERNAL_TABLES_QUERY)) {
      statement.setFetchSize(DISCOVERY_FETCH_SIZE);
      statement.setString(1, owner);
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          String tableName = rs.getString(1);
          if (tableName != null) {
            externalTables.add(tableName);
          }
        }
      }
    }
    return externalTables.build();
  }

  private static void checkLayoutReadable(Connection conn, String owner)
      throws SQLException, SchemaDiscoveryException {
    try (PreparedStatement statement = conn.prepareStatement(LAYOUT_READABLE_QUERY);
        ResultSet rs = statement.executeQuery()) {
      rs.next();
    } catch (SQLException e) {
      if (e.getErrorCode() == ORA_TABLE_OR_VIEW_DOES_NOT_EXIST
          || e.getErrorCode() == ORA_INSUFFICIENT_PRIVILEGES) {
        throw new SchemaDiscoveryException(
            new SQLException(
                String.format(
                    "Heap tables of %s are read by ROWID range, which needs the table layout from"
                        + " DBA_EXTENTS, but the reader can't read it. Grant SELECT on"
                        + " SYS.DBA_EXTENTS (or SELECT_CATALOG_ROLE) to the reader.",
                    owner),
                e.getSQLState(),
                e.getErrorCode(),
                e));
      }
      throw e;
    }
  }

  @Override
  public ImmutableList<String> discoverTables(
      javax.sql.DataSource dataSource, JdbcSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    ImmutableList.Builder<String> tablesBuilder = ImmutableList.builder();
    String schemaName = null;
    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      schemaName = resolveSchemaName(sourceSchemaReference, conn, metaData);
      String schemaPattern = escapeLikePattern(schemaName, metaData.getSearchStringEscape());
      try (ResultSet rs = metaData.getTables(null, schemaPattern, null, new String[] {"TABLE"})) {
        while (rs.next()) {
          String tableName = rs.getString("TABLE_NAME");
          // Safely bypass Oracle Recycle Bin objects natively
          if (tableName != null && tableName.startsWith("BIN$")) {
            continue;
          }
          tablesBuilder.add(tableName);
        }
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableList<String> tables = tablesBuilder.build();
    LOGGER.info("Discovered Oracle Tables for schema {}: {}", schemaName, tables);
    return tables;
  }

  @Override
  public ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference schemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Map<String, ImmutableMap.Builder<String, SourceColumnType>> builders =
        tables.stream().collect(Collectors.toMap(t -> t, t -> ImmutableMap.builder()));

    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      String searchEscape = metaData.getSearchStringEscape();
      String schemaPattern =
          escapeLikePattern(resolveSchemaName(schemaReference, conn, metaData), searchEscape);
      for (String table : tables) {
        String tablePattern = escapeLikePattern(table, searchEscape);
        try (ResultSet rs = metaData.getColumns(null, schemaPattern, tablePattern, null)) {
          while (rs.next()) {
            String colName = rs.getString("COLUMN_NAME");
            String typeName = rs.getString("TYPE_NAME");
            if (typeName != null) {
              typeName = typeName.replaceAll("\\([0-9]+\\)", "");
            }
            long colSize = rs.getLong("COLUMN_SIZE");
            boolean hasColSize = !rs.wasNull();
            long decimalDigits = rs.getLong("DECIMAL_DIGITS");
            boolean hasDecimalDigits = !rs.wasNull();

            Long[] mods;
            if (hasColSize && hasDecimalDigits) {
              mods = new Long[] {colSize, decimalDigits};
            } else if (hasColSize) {
              mods = new Long[] {colSize};
            } else if (hasDecimalDigits) {
              mods = new Long[] {decimalDigits};
            } else {
              mods = new Long[] {};
            }

            SourceColumnType record = new SourceColumnType(typeName, mods, null);
            builders.get(table).put(colName, record);
          }
        }
        LOGGER.info("Discovered Table Schema for {}: {}", table, builders.get(table).build());
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableMap.Builder<String, ImmutableMap<String, SourceColumnType>> result =
        ImmutableMap.builder();
    builders.forEach((k, v) -> result.put(k, v.build()));
    return result.build();
  }

  @Override
  public ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Map<String, ImmutableList.Builder<SourceColumnIndexInfo>> builders =
        tables.stream().collect(Collectors.toMap(t -> t, t -> ImmutableList.builder()));

    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      String searchEscape = metaData.getSearchStringEscape();
      String schemaPattern =
          escapeLikePattern(resolveSchemaName(sourceSchemaReference, conn, metaData), searchEscape);
      for (String table : tables) {
        String tablePattern = escapeLikePattern(table, searchEscape);
        // Oracle JDBC evaluates getPrimaryKeys with "k.table_name = :1 AND k.owner LIKE :2 ESCAPE
        // '/'", so schemaPattern must be LIKE-escaped while table is passed verbatim.
        try (ResultSet rs = metaData.getPrimaryKeys(null, schemaPattern, table)) {
          while (rs.next()) {
            String colName = rs.getString("COLUMN_NAME");
            String pkName = rs.getString("PK_NAME");
            long seq = rs.getShort("KEY_SEQ");

            SourceColumnIndexInfo.IndexType type = SourceColumnIndexInfo.IndexType.OTHER;
            String columnTypeName = "";
            int stringMaxLength = 0;
            int numericScale = 0;
            String colPattern = escapeLikePattern(colName, searchEscape);
            try (ResultSet crs =
                metaData.getColumns(null, schemaPattern, tablePattern, colPattern)) {
              if (crs.next()) {
                String typeName = crs.getString("TYPE_NAME");
                if (typeName != null) {
                  columnTypeName = typeName.replaceAll("\\([0-9]+\\)", "");
                  String typeNameUpper = typeName.toUpperCase();
                  if (typeNameUpper.contains("CHAR") || typeNameUpper.contains("CLOB")) {
                    type = SourceColumnIndexInfo.IndexType.STRING;
                    stringMaxLength = crs.getInt("COLUMN_SIZE");
                  } else if ((typeNameUpper.contains("INT") && !typeNameUpper.contains("INTERVAL"))
                      || typeNameUpper.contains("NUM")
                      || typeNameUpper.contains("DEC")) {
                    type = SourceColumnIndexInfo.IndexType.DECIMAL;
                    int decimalDigits = crs.getInt("DECIMAL_DIGITS");
                    // Oracle JDBC returns -127 or NULL for unconstrained NUMBER columns.
                    numericScale =
                        (!crs.wasNull() && decimalDigits != UNCONSTRAINED_NUMBER_SCALE)
                            ? decimalDigits
                            : 0;
                  } else if (typeNameUpper.contains("DATE") || typeNameUpper.contains("TIME")) {
                    type = SourceColumnIndexInfo.IndexType.TIME_STAMP;
                  }
                }
              }
            }

            SourceColumnIndexInfo.Builder infoBuilder =
                SourceColumnIndexInfo.builder()
                    .setColumnName(colName)
                    .setIsPrimary(true)
                    .setIsUnique(true)
                    .setOrdinalPosition(seq)
                    .setIndexName(pkName != null ? pkName : "PRIMARY")
                    .setIndexType(type)
                    .setColumnTypeName(columnTypeName);

            if (type == SourceColumnIndexInfo.IndexType.DECIMAL) {
              infoBuilder.setNumericScale(numericScale);
            }

            if (type == SourceColumnIndexInfo.IndexType.STRING) {
              CollationReference emptyCollation =
                  CollationReference.builder()
                      .setDbCharacterSet("UTF8")
                      .setDbCollation("UTF8_BIN")
                      .setPadSpace(false)
                      .build();
              infoBuilder.setCollationReference(emptyCollation);
              infoBuilder.setStringMaxLength(stringMaxLength);
            }

            builders.get(table).add(infoBuilder.build());
          }
        }
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }

    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    builders.forEach((k, v) -> result.put(k, v.build()));
    return result.build();
  }
}
