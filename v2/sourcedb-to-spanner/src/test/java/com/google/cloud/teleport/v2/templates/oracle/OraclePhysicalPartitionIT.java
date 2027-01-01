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
package com.google.cloud.teleport.v2.templates.oracle;

import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;
import static org.junit.Assert.assertThrows;

import com.google.cloud.spanner.Struct;
import com.google.cloud.teleport.metadata.DirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.dialectadapter.oracle.OracleDialectAdapter;
import com.google.cloud.teleport.v2.templates.SourceDbToSpanner;
import com.google.cloud.teleport.v2.templates.SourceDbToSpannerITBase;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.spanner.matchers.SpannerAsserts;
import org.apache.beam.it.jdbc.JDBCResourceManager;
import org.apache.commons.dbcp2.BasicDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration test verifying Oracle ROWID physical partitioning end-to-end against a real Oracle
 * database, covering:
 *
 * <ul>
 *   <li>A multi-extent (&gt;6 MiB) heap table split into multiple ROWID partitions via {@code
 *       SYS.DBA_EXTENTS} and read with {@code CHARTOROWID(?)} bounds.
 *   <li>A range-partitioned heap table ({@code TABLE PARTITION} segments across multiple {@code
 *       DATA_OBJECT_ID}s) split into multiple ROWID partitions.
 *   <li>A multi-extent heap table stored in a {@code BIGFILE TABLESPACE} ({@code RELATIVE_FNO =
 *       1024}) split into multiple ROWID partitions.
 *   <li>A multi-extent heap table with a {@code VARCHAR2} primary key split into multiple ROWID
 *       partitions.
 *   <li>An empty heap table with {@code SEGMENT CREATION DEFERRED} (0 extents) exercising {@code
 *       nonEmptyProbeSql}.
 *   <li>A heap table without a primary key constraint migrated via physical partitioning.
 *   <li>An Index-Organized Table ({@code ORGANIZATION INDEX}) falling back to primary-key
 *       partitioning within the same migration job.
 *   <li>Minimal non-owner reader privileges ({@code GRANT SELECT ON SYS.DBA_EXTENTS} alone, without
 *       {@code SELECT_CATALOG_ROLE}) and fail-fast {@link SchemaDiscoveryException} when {@code
 *       SYS.DBA_EXTENTS} access is missing.
 * </ul>
 */
@Category({TemplateIntegrationTest.class, DirectRunnerTest.class})
@TemplateIntegrationTest(SourceDbToSpanner.class)
@RunWith(JUnit4.class)
public class OraclePhysicalPartitionIT extends SourceDbToSpannerITBase {
  private static final Logger LOG = LoggerFactory.getLogger(OraclePhysicalPartitionIT.class);

  private static final String SPANNER_DDL_RESOURCE =
      "oracle/OraclePhysicalPartitionIT/oracle-GOOGLE_STANDARD_SQL-spanner-schema.sql";

  private static final String LARGE_HEAP_TABLE = "large_heap_table";
  private static final String PARTITIONED_HEAP_TABLE = "partitioned_heap_table";
  private static final String BIGFILE_HEAP_TABLE = "bigfile_heap_table";
  private static final String VARCHAR_PK_HEAP_TABLE = "varchar_pk_heap_table";
  private static final String EMPTY_DEFERRED_TABLE = "empty_deferred_table";
  private static final String NO_PK_HEAP_TABLE = "no_pk_heap_table";
  private static final String IOT_TABLE = "iot_table";

  private static final ImmutableList<String> ALL_TABLES =
      ImmutableList.of(
          LARGE_HEAP_TABLE,
          PARTITIONED_HEAP_TABLE,
          BIGFILE_HEAP_TABLE,
          VARCHAR_PK_HEAP_TABLE,
          EMPTY_DEFERRED_TABLE,
          NO_PK_HEAP_TABLE,
          IOT_TABLE);

  private static final int LARGE_HEAP_ROWS = 2500;
  private static final int PARTITIONED_HEAP_ROWS = 1500;
  private static final int BIGFILE_HEAP_ROWS = 1500;
  private static final int VARCHAR_PK_ROWS = 1500;
  private static final int NO_PK_ROWS = 100;
  private static final int IOT_ROWS = 100;
  private static final int PAYLOAD_LENGTH = 2000;
  private static final long NUM_PARTITIONS_HINT = 8L;
  private static final long BIGFILE_RELATIVE_FNO = 1024L;

  private JDBCResourceManager oracleResourceManager;
  private SpannerResourceManager spannerResourceManager;
  private String minimalReaderUser;
  private String bigfileTablespace;

  @Before
  public void setUp() {
    oracleResourceManager = SharedOracleBulkITContainer.getInstance();
    testUsername = setupOracleIsolatedUser(oracleResourceManager);
  }

  @After
  public void cleanUp() {
    if (minimalReaderUser != null) {
      dropOracleUserQuietly(minimalReaderUser);
      minimalReaderUser = null;
    }
    if (testUsername != null) {
      dropOracleUserQuietly(testUsername);
    }
    if (bigfileTablespace != null) {
      try {
        oracleResourceManager.runSQLUpdate(
            "DROP TABLESPACE " + bigfileTablespace + " INCLUDING CONTENTS AND DATAFILES");
      } catch (Exception e) {
        LOG.warn(
            "Failed to drop temporary bigfile tablespace {}: {}",
            bigfileTablespace,
            e.getMessage());
      }
      bigfileTablespace = null;
    }
    if (spannerResourceManager != null) {
      ResourceManagerUtils.cleanResources(spannerResourceManager);
      spannerResourceManager = null;
    }
  }

  private void dropOracleUserQuietly(String user) {
    try {
      oracleResourceManager.runSQLUpdate("DROP USER " + user + " CASCADE");
    } catch (Exception e) {
      LOG.warn("Failed to drop temporary Oracle user {}: {}", user, e.getMessage());
    }
  }

  private Connection openSysdbaConnection() throws Exception {
    Properties props = new Properties();
    props.setProperty("user", "SYS");
    props.setProperty("password", oracleResourceManager.getPassword());
    props.setProperty("internal_logon", "sysdba");
    return DriverManager.getConnection(oracleResourceManager.getUri(), props);
  }

  private void createBigfileTablespace() throws Exception {
    String tsName =
        "BFTS_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase();
    String dataFileDir;
    try (Connection conn =
            DriverManager.getConnection(
                oracleResourceManager.getUri(),
                oracleResourceManager.getUsername(),
                oracleResourceManager.getPassword());
        Statement stmt = conn.createStatement();
        ResultSet rs =
            stmt.executeQuery(
                "SELECT SUBSTR(FILE_NAME, 1, INSTR(FILE_NAME, '/', -1))"
                    + " FROM DBA_DATA_FILES"
                    + " WHERE TABLESPACE_NAME = 'USERS' AND ROWNUM = 1")) {
      assertThat(rs.next()).isTrue();
      dataFileDir = rs.getString(1);
    }
    oracleResourceManager.runSQLUpdate(
        "CREATE BIGFILE TABLESPACE "
            + tsName
            + " DATAFILE '"
            + dataFileDir
            + tsName.toLowerCase()
            + ".dbf' SIZE 16M AUTOEXTEND ON NEXT 4M MAXSIZE 64M");
    // Track immediately after creation so @After cleanUp() drops it even if later setup fails.
    bigfileTablespace = tsName;
    oracleResourceManager.runSQLUpdate(
        "ALTER USER " + testUsername + " QUOTA UNLIMITED ON " + tsName);
  }

  private void createMinimalPrivilegeReader() throws Exception {
    String readerUser =
        "MINR_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase();
    oracleResourceManager.runSQLUpdate("CREATE USER " + readerUser + " IDENTIFIED BY \"password\"");
    // Track immediately after creation so @After cleanUp() drops it even if grants fail.
    minimalReaderUser = readerUser;
    oracleResourceManager.runSQLUpdate("GRANT CREATE SESSION TO " + readerUser);
    for (String table : ALL_TABLES) {
      oracleResourceManager.runSQLUpdate(
          "GRANT SELECT ON " + testUsername + ".\"" + table + "\" TO " + readerUser);
    }
    // Grant ONLY SYS.DBA_EXTENTS (no SELECT_CATALOG_ROLE) to verify the minimal documented grant.
    try (Connection sysConn = openSysdbaConnection();
        Statement stmt = sysConn.createStatement()) {
      stmt.execute("GRANT SELECT ON SYS.DBA_EXTENTS TO " + readerUser);
    }
  }

  private void seedOracleTables() throws Exception {
    createBigfileTablespace();
    try (Connection conn =
            DriverManager.getConnection(oracleResourceManager.getUri(), testUsername, "password");
        Statement stmt = conn.createStatement()) {
      stmt.execute(
          "CREATE TABLE \""
              + LARGE_HEAP_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"payload\" VARCHAR2("
              + PAYLOAD_LENGTH
              + "))");
      stmt.execute(
          "INSERT INTO \""
              + LARGE_HEAP_TABLE
              + "\" (\"id\", \"payload\") "
              + "SELECT LEVEL, RPAD('heap_' || LEVEL || '_', "
              + PAYLOAD_LENGTH
              + ", 'x') FROM DUAL CONNECT BY LEVEL <= "
              + LARGE_HEAP_ROWS);

      stmt.execute(
          "CREATE TABLE \""
              + PARTITIONED_HEAP_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"part_tag\" VARCHAR2(32),"
              + " \"payload\" VARCHAR2("
              + PAYLOAD_LENGTH
              + ")) PARTITION BY RANGE (\"id\") ("
              + " PARTITION p1 VALUES LESS THAN (501),"
              + " PARTITION p2 VALUES LESS THAN (1001),"
              + " PARTITION p3 VALUES LESS THAN (MAXVALUE))");
      stmt.execute(
          "INSERT INTO \""
              + PARTITIONED_HEAP_TABLE
              + "\" (\"id\", \"part_tag\", \"payload\") "
              + "SELECT LEVEL,"
              + " CASE WHEN LEVEL <= 500 THEN 'p1' WHEN LEVEL <= 1000 THEN 'p2' ELSE 'p3' END,"
              + " RPAD('part_' || LEVEL || '_', "
              + PAYLOAD_LENGTH
              + ", 'y') FROM DUAL CONNECT BY LEVEL <= "
              + PARTITIONED_HEAP_ROWS);

      stmt.execute(
          "CREATE TABLE \""
              + BIGFILE_HEAP_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"payload\" VARCHAR2("
              + PAYLOAD_LENGTH
              + ")) TABLESPACE "
              + bigfileTablespace);
      stmt.execute(
          "INSERT INTO \""
              + BIGFILE_HEAP_TABLE
              + "\" (\"id\", \"payload\") "
              + "SELECT LEVEL, RPAD('big_' || LEVEL || '_', "
              + PAYLOAD_LENGTH
              + ", 'b') FROM DUAL CONNECT BY LEVEL <= "
              + BIGFILE_HEAP_ROWS);

      stmt.execute(
          "CREATE TABLE \""
              + VARCHAR_PK_HEAP_TABLE
              + "\" (\"id\" VARCHAR2(64) NOT NULL PRIMARY KEY, \"payload\" VARCHAR2("
              + PAYLOAD_LENGTH
              + "))");
      stmt.execute(
          "INSERT INTO \""
              + VARCHAR_PK_HEAP_TABLE
              + "\" (\"id\", \"payload\") "
              + "SELECT 'key_' || LPAD(LEVEL, 5, '0'), RPAD('vpk_' || LEVEL || '_', "
              + PAYLOAD_LENGTH
              + ", 'v') FROM DUAL CONNECT BY LEVEL <= "
              + VARCHAR_PK_ROWS);

      stmt.execute(
          "CREATE TABLE \""
              + EMPTY_DEFERRED_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"val\" VARCHAR2(100))"
              + " SEGMENT CREATION DEFERRED");

      stmt.execute(
          "CREATE TABLE \""
              + NO_PK_HEAP_TABLE
              + "\" (\"id\" NUMBER NOT NULL, \"val\" VARCHAR2(100))");
      stmt.execute(
          "INSERT INTO \""
              + NO_PK_HEAP_TABLE
              + "\" (\"id\", \"val\") "
              + "SELECT LEVEL, 'nopk_' || LEVEL FROM DUAL CONNECT BY LEVEL <= "
              + NO_PK_ROWS);

      stmt.execute(
          "CREATE TABLE \""
              + IOT_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"val\" VARCHAR2(100))"
              + " ORGANIZATION INDEX");
      stmt.execute(
          "INSERT INTO \""
              + IOT_TABLE
              + "\" (\"id\", \"val\") "
              + "SELECT LEVEL, 'iot_' || LEVEL FROM DUAL CONNECT BY LEVEL <= "
              + IOT_ROWS);

      if (!conn.getAutoCommit()) {
        conn.commit();
      }
    }
  }

  private BasicDataSource buildDataSource(String user, String password) {
    BasicDataSource ds = new BasicDataSource();
    ds.setDriverClassName("oracle.jdbc.OracleDriver");
    ds.setUrl(oracleResourceManager.getUri());
    ds.setUsername(user);
    ds.setPassword(password);
    return ds;
  }

  private static String expectedPaddedPayload(String prefix, int id, char pad) {
    String head = prefix + id + "_";
    StringBuilder sb = new StringBuilder(PAYLOAD_LENGTH);
    sb.append(head);
    while (sb.length() < PAYLOAD_LENGTH) {
      sb.append(pad);
    }
    return sb.toString();
  }

  private static String expectedVarcharKey(int id) {
    return String.format("key_%05d", id);
  }

  private void assertDiscoveryAndMultiPartitionBoundaries(String readerUser) throws Exception {
    OracleDialectAdapter adapter = new OracleDialectAdapter();
    JdbcSchemaReference schemaRef =
        JdbcSchemaReference.builder()
            .setDbName(oracleResourceManager.getDatabaseName())
            .setNamespace(testUsername)
            .build();

    try (BasicDataSource ds = buildDataSource(readerUser, "password")) {
      ImmutableMap<String, PartitionMetadata> metadata =
          adapter.discoverPartitionMetadata(ds, schemaRef, ALL_TABLES);

      // All 6 heap tables must be eligible; IOT must fall back to PRIMARY_KEY.
      assertThat(metadata.keySet())
          .containsExactly(
              LARGE_HEAP_TABLE,
              PARTITIONED_HEAP_TABLE,
              BIGFILE_HEAP_TABLE,
              VARCHAR_PK_HEAP_TABLE,
              EMPTY_DEFERRED_TABLE,
              NO_PK_HEAP_TABLE);
      assertThat(metadata).doesNotContainKey(IOT_TABLE);

      try (Connection conn = ds.getConnection()) {
        // Confirm bigfile_heap_table actually uses bigfile RELATIVE_FNO = 1024 in SYS.DBA_EXTENTS.
        try (PreparedStatement ps =
            conn.prepareStatement(
                "SELECT DISTINCT RELATIVE_FNO FROM SYS.DBA_EXTENTS"
                    + " WHERE OWNER = ? AND SEGMENT_NAME = ?")) {
          ps.setString(1, testUsername);
          ps.setString(2, BIGFILE_HEAP_TABLE);
          try (ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(BIGFILE_RELATIVE_FNO);
            assertThat(rs.next()).isFalse();
          }
        }

        // Match JdbcDataSource's initSql so adapter read queries resolve owner tables directly.
        try (Statement stmt = conn.createStatement()) {
          stmt.execute("ALTER SESSION SET CURRENT_SCHEMA = \"" + testUsername + "\"");
        }

        // Every multi-MiB heap table (regular, range-partitioned, bigfile, and VARCHAR2 PK) must
        // generate >= 2 distinct split points (>= 3 ROWID ranges) whose CHARTOROWID(?) partitions
        // cover the exact table row count with no overlaps or gaps.
        ImmutableMap<String, Integer> multiPartitionExpectedRows =
            ImmutableMap.of(
                LARGE_HEAP_TABLE, LARGE_HEAP_ROWS,
                PARTITIONED_HEAP_TABLE, PARTITIONED_HEAP_ROWS,
                BIGFILE_HEAP_TABLE, BIGFILE_HEAP_ROWS,
                VARCHAR_PK_HEAP_TABLE, VARCHAR_PK_ROWS);
        for (Map.Entry<String, Integer> entry : multiPartitionExpectedRows.entrySet()) {
          String multiPartTable = entry.getKey();
          int expectedRows = entry.getValue();
          PhysicalPartitionMetadata tableMeta =
              (PhysicalPartitionMetadata)
                  metadata.get(multiPartTable).withMaxPartitionsHint(NUM_PARTITIONS_HINT);
          List<String> splitPoints = executeBoundaryQuery(conn, adapter, multiPartTable, tableMeta);
          LOG.info(
              "OraclePhysicalPartitionIT: {} generated {} ROWID split points (reader={})",
              multiPartTable,
              splitPoints.size(),
              readerUser);
          assertThat(splitPoints.size()).isAtLeast(2);
          assertThat(splitPoints).containsNoDuplicates();
          assertDisjointRowidPartitions(
              conn, adapter, multiPartTable, tableMeta, splitPoints, expectedRows);
        }

        // Deferred-segment empty table must report 0 bytes and pass the non-empty probe cleanly.
        PhysicalPartitionMetadata emptyMeta =
            (PhysicalPartitionMetadata)
                metadata.get(EMPTY_DEFERRED_TABLE).withMaxPartitionsHint(NUM_PARTITIONS_HINT);
        BoundaryQuery emptyQuery =
            adapter.getPhysicalPartitionBoundaryQuery(
                TableSplitSpecification.builder()
                    .setTableIdentifier(
                        TableIdentifier.builder()
                            .setDataSourceId("ds")
                            .setTableName("\"" + EMPTY_DEFERRED_TABLE + "\"")
                            .build())
                    .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
                    .setPartitionMetadata(emptyMeta)
                    .build());
        try (PreparedStatement ps = conn.prepareStatement(emptyQuery.sql())) {
          for (int i = 0; i < emptyQuery.bindValues().size(); i++) {
            ps.setObject(i + 1, emptyQuery.bindValues().get(i));
          }
          try (ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isNull();
            assertThat(rs.getLong(2)).isEqualTo(0L);
            assertThat(rs.next()).isFalse();
          }
        }
        try (PreparedStatement probe = conn.prepareStatement(emptyQuery.nonEmptyProbeSql());
            ResultSet probeRs = probe.executeQuery()) {
          assertThat(probeRs.next()).isFalse();
        }
      }
    }
  }

  private static void assertDisjointRowidPartitions(
      Connection conn,
      OracleDialectAdapter adapter,
      String tableName,
      PhysicalPartitionMetadata metadata,
      List<String> splitPoints,
      int expectedRows)
      throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("ds")
            .setTableName("\"" + tableName + "\"")
            .build();
    TableSplitSpecification spec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();

    long totalRowsAcrossPartitions = 0L;
    int nonEmptyPartitions = 0;
    for (int i = 0; i <= splitPoints.size(); i++) {
      String start = i == 0 ? null : splitPoints.get(i - 1);
      String end = i == splitPoints.size() ? null : splitPoints.get(i);
      Range range = Range.forPhysicalPartition(tableId, start, end, i);
      String countQuery = "SELECT COUNT(*) FROM (" + adapter.getReadQuery(spec, range) + ")";
      try (PreparedStatement ps = conn.prepareStatement(countQuery)) {
        adapter.setRangeQueryParameters(spec, range, ps);
        try (ResultSet rs = ps.executeQuery()) {
          assertThat(rs.next()).isTrue();
          long rangeRows = rs.getLong(1);
          totalRowsAcrossPartitions += rangeRows;
          if (rangeRows > 0L) {
            nonEmptyPartitions++;
          }
        }
      }
    }
    assertThat(totalRowsAcrossPartitions).isEqualTo(expectedRows);
    assertThat(nonEmptyPartitions).isAtLeast(2);
  }

  private static List<String> executeBoundaryQuery(
      Connection conn,
      OracleDialectAdapter adapter,
      String tableName,
      PhysicalPartitionMetadata metadata)
      throws Exception {
    BoundaryQuery query =
        adapter.getPhysicalPartitionBoundaryQuery(
            TableSplitSpecification.builder()
                .setTableIdentifier(
                    TableIdentifier.builder()
                        .setDataSourceId("ds")
                        .setTableName("\"" + tableName + "\"")
                        .build())
                .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
                .setPartitionMetadata(metadata)
                .build());
    List<String> splitPoints = new ArrayList<>();
    long totalBytes = -1L;
    try (PreparedStatement ps = conn.prepareStatement(query.sql())) {
      for (int i = 0; i < query.bindValues().size(); i++) {
        ps.setObject(i + 1, query.bindValues().get(i));
      }
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          totalBytes = rs.getLong(2);
          String rid = rs.getString(1);
          if (rid != null) {
            splitPoints.add(rid);
          }
        }
      }
    }
    assertThat(totalBytes).isGreaterThan(1024L * 1024L);
    return splitPoints;
  }

  @Test
  public void testOraclePhysicalPartitionMigration() throws Exception {
    spannerResourceManager = setUpSpannerResourceManager();
    seedOracleTables();
    createMinimalPrivilegeReader();
    assertDiscoveryAndMultiPartitionBoundaries(minimalReaderUser);

    createSpannerDDL(spannerResourceManager, SPANNER_DDL_RESOURCE);

    // Run the full migration as the non-owner reader granted ONLY SELECT ON SYS.DBA_EXTENTS
    // (without SELECT_CATALOG_ROLE) and SELECT on the source tables.
    Map<String, String> jobParams = new HashMap<>();
    jobParams.put("namespace", testUsername);
    jobParams.put("dbUser", minimalReaderUser);
    jobParams.put("dbPassword", "password");
    jobParams.put("numPartitions", String.valueOf(NUM_PARTITIONS_HINT));

    PipelineLauncher.LaunchInfo jobInfo =
        launchDataflowJob(
            getClass().getSimpleName(),
            null,
            testName,
            oracleResourceManager,
            spannerResourceManager,
            jobParams,
            null);
    PipelineOperator.Result result = pipelineOperator().waitUntilDone(createConfig(jobInfo));
    assertThatResult(result).isLaunchFinished();

    // Verify large multi-extent heap table (all 2,500 rows exact, no loss or corruption).
    ImmutableList<Struct> largeRows =
        spannerResourceManager.readTableRecords(LARGE_HEAP_TABLE, "id", "payload");
    assertThat(largeRows).hasSize(LARGE_HEAP_ROWS);
    Map<Long, String> largeById = new HashMap<>(LARGE_HEAP_ROWS);
    for (Struct row : largeRows) {
      largeById.put(row.getLong("id"), row.getString("payload"));
    }
    assertThat(largeById).hasSize(LARGE_HEAP_ROWS);
    for (int id = 1; id <= LARGE_HEAP_ROWS; id++) {
      assertThat(largeById.get((long) id)).isEqualTo(expectedPaddedPayload("heap_", id, 'x'));
    }

    // Verify range-partitioned heap table across all 3 partitions.
    ImmutableList<Struct> partitionedRows =
        spannerResourceManager.readTableRecords(
            PARTITIONED_HEAP_TABLE, "id", "part_tag", "payload");
    assertThat(partitionedRows).hasSize(PARTITIONED_HEAP_ROWS);
    Map<Long, Struct> partById = new HashMap<>(PARTITIONED_HEAP_ROWS);
    for (Struct row : partitionedRows) {
      partById.put(row.getLong("id"), row);
    }
    assertThat(partById).hasSize(PARTITIONED_HEAP_ROWS);
    for (int id = 1; id <= PARTITIONED_HEAP_ROWS; id++) {
      Struct row = partById.get((long) id);
      assertThat(row).isNotNull();
      String expectedTag = id <= 500 ? "p1" : (id <= 1000 ? "p2" : "p3");
      assertThat(row.getString("part_tag")).isEqualTo(expectedTag);
      assertThat(row.getString("payload")).isEqualTo(expectedPaddedPayload("part_", id, 'y'));
    }

    // Verify bigfile tablespace heap table.
    ImmutableList<Struct> bigfileRows =
        spannerResourceManager.readTableRecords(BIGFILE_HEAP_TABLE, "id", "payload");
    assertThat(bigfileRows).hasSize(BIGFILE_HEAP_ROWS);
    Map<Long, String> bigfileById = new HashMap<>(BIGFILE_HEAP_ROWS);
    for (Struct row : bigfileRows) {
      bigfileById.put(row.getLong("id"), row.getString("payload"));
    }
    assertThat(bigfileById).hasSize(BIGFILE_HEAP_ROWS);
    for (int id = 1; id <= BIGFILE_HEAP_ROWS; id++) {
      assertThat(bigfileById.get((long) id)).isEqualTo(expectedPaddedPayload("big_", id, 'b'));
    }

    // Verify VARCHAR2 primary key heap table.
    ImmutableList<Struct> varcharPkRows =
        spannerResourceManager.readTableRecords(VARCHAR_PK_HEAP_TABLE, "id", "payload");
    assertThat(varcharPkRows).hasSize(VARCHAR_PK_ROWS);
    Map<String, String> varcharPkById = new HashMap<>(VARCHAR_PK_ROWS);
    for (Struct row : varcharPkRows) {
      varcharPkById.put(row.getString("id"), row.getString("payload"));
    }
    assertThat(varcharPkById).hasSize(VARCHAR_PK_ROWS);
    for (int id = 1; id <= VARCHAR_PK_ROWS; id++) {
      assertThat(varcharPkById.get(expectedVarcharKey(id)))
          .isEqualTo(expectedPaddedPayload("vpk_", id, 'v'));
    }

    // Verify empty deferred-segment table.
    SpannerAsserts.assertThatStructs(
            spannerResourceManager.readTableRecords(EMPTY_DEFERRED_TABLE, "id", "val"))
        .hasRows(0);

    // Verify PK-less heap table.
    ImmutableList<Struct> noPkRows =
        spannerResourceManager.readTableRecords(NO_PK_HEAP_TABLE, "id", "val");
    assertThat(noPkRows).hasSize(NO_PK_ROWS);
    Map<Long, String> noPkById = new HashMap<>(NO_PK_ROWS);
    for (Struct row : noPkRows) {
      noPkById.put(row.getLong("id"), row.getString("val"));
    }
    for (int id = 1; id <= NO_PK_ROWS; id++) {
      assertThat(noPkById.get((long) id)).isEqualTo("nopk_" + id);
    }

    // Verify IOT (migrated via PRIMARY_KEY fallback in the same job).
    ImmutableList<Struct> iotRows = spannerResourceManager.readTableRecords(IOT_TABLE, "id", "val");
    assertThat(iotRows).hasSize(IOT_ROWS);
    Map<Long, String> iotById = new HashMap<>(IOT_ROWS);
    for (Struct row : iotRows) {
      iotById.put(row.getLong("id"), row.getString("val"));
    }
    for (int id = 1; id <= IOT_ROWS; id++) {
      assertThat(iotById.get((long) id)).isEqualTo("iot_" + id);
    }
  }

  @Test
  public void testMissingDbaExtentsPrivilegeFailsFast() throws Exception {
    try (Connection conn =
            DriverManager.getConnection(oracleResourceManager.getUri(), testUsername, "password");
        Statement stmt = conn.createStatement()) {
      stmt.execute(
          "CREATE TABLE \""
              + LARGE_HEAP_TABLE
              + "\" (\"id\" NUMBER NOT NULL PRIMARY KEY, \"payload\" VARCHAR2(100))");
    }

    String readerUser =
        "NOEXT_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase();
    try {
      oracleResourceManager.runSQLUpdate(
          "CREATE USER " + readerUser + " IDENTIFIED BY \"password\"");
      oracleResourceManager.runSQLUpdate("GRANT CREATE SESSION TO " + readerUser);
      oracleResourceManager.runSQLUpdate(
          "GRANT SELECT ON " + testUsername + ".\"" + LARGE_HEAP_TABLE + "\" TO " + readerUser);

      OracleDialectAdapter adapter = new OracleDialectAdapter();
      JdbcSchemaReference schemaRef =
          JdbcSchemaReference.builder()
              .setDbName(oracleResourceManager.getDatabaseName())
              .setNamespace(testUsername)
              .build();

      try (BasicDataSource ds = buildDataSource(readerUser, "password")) {
        SchemaDiscoveryException e =
            assertThrows(
                SchemaDiscoveryException.class,
                () ->
                    adapter.discoverPartitionMetadata(
                        ds, schemaRef, ImmutableList.of(LARGE_HEAP_TABLE)));
        assertThat(e.getCause()).hasMessageThat().contains("Grant SELECT on SYS.DBA_EXTENTS");
        assertThat(e.getCause()).hasMessageThat().contains("SELECT_CATALOG_ROLE");
      }
    } finally {
      dropOracleUserQuietly(readerUser);
    }
  }
}
