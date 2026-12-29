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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundarySplitterFactory;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransientConnectionException;
import javax.sql.DataSource;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for the physical-partition (ROWID range) methods of {@link OracleDialectAdapter}. */
@RunWith(JUnit4.class)
public class OracleDialectAdapterPhysicalPartitionTest {

  private static final String HEAP_QUERY_WITH_HYBRID =
      String.format(OracleDialectAdapter.HEAP_TABLES_QUERY, OracleDialectAdapter.HYBRID_FILTER);
  private static final String HEAP_QUERY_WITHOUT_HYBRID =
      String.format(OracleDialectAdapter.HEAP_TABLES_QUERY, "");
  private static final JdbcSchemaReference SCHEMA =
      JdbcSchemaReference.builder().setDbName("ORCLPDB1").build();

  private final OracleDialectAdapter adapter = new OracleDialectAdapter();
  private DataSource dataSource;
  private Connection connection;
  private DatabaseMetaData metaData;
  private PreparedStatement layoutStatement;
  private PreparedStatement externalTablesStatement;

  @Before
  public void setUp() throws SQLException {
    dataSource = mock(DataSource.class);
    connection = mock(Connection.class);
    metaData = mock(DatabaseMetaData.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getUserName()).thenReturn("HR");

    externalTablesStatement = mockExternalTables(ImmutableList.of());

    layoutStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(OracleDialectAdapter.LAYOUT_READABLE_QUERY))
        .thenReturn(layoutStatement);
    ResultSet layoutResult = mock(ResultSet.class);
    when(layoutStatement.executeQuery()).thenReturn(layoutResult);
  }

  private static TableSplitSpecification physicalSpec(
      String tableIdName, PhysicalPartitionTable table, PhysicalPartitionTarget target) {
    return TableSplitSpecification.builder()
        .setTableIdentifier(
            TableIdentifier.builder().setDataSourceId("ds").setTableName(tableIdName).build())
        .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
        .setPartitionMetadata(PhysicalPartitionMetadata.create(table, target))
        .build();
  }

  private static TableSplitSpecification primaryKeySpec(String tableName) {
    return TableSplitSpecification.builder()
        .setTableIdentifier(
            TableIdentifier.builder().setDataSourceId("ds").setTableName(tableName).build())
        .setPartitionColumns(
            ImmutableList.of(
                PartitionColumn.builder()
                    .setColumnName("\"ID\"")
                    .setColumnClass(Long.class)
                    .setColumnTypeName("NUMBER")
                    .build()))
        .setApproxRowCount(100L)
        .build();
  }

  @Test
  public void testGetReadQuery_physicalPartitionAllBoundCombinations() {
    TableIdentifier quotedId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("\"T\"").build();
    TableIdentifier unquotedId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("T").build();
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("T").build();
    TableSplitSpecification quotedSpec =
        physicalSpec("\"T\"", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);
    TableSplitSpecification unquotedSpec =
        physicalSpec("T", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);

    assertThat(
            adapter.getReadQuery(quotedSpec, Range.forPhysicalPartition(quotedId, null, null, 0L)))
        .isEqualTo("SELECT /*+ NO_PARALLEL */ * FROM \"T\"");
    assertThat(
            adapter.getReadQuery(
                unquotedSpec,
                Range.forPhysicalPartition(unquotedId, "AAAR3sAAEAAAACXAAA", null, 1L)))
        .isEqualTo("SELECT /*+ NO_PARALLEL */ * FROM \"T\" WHERE ROWID >= CHARTOROWID(?)");
    assertThat(
            adapter.getReadQuery(
                quotedSpec, Range.forPhysicalPartition(quotedId, null, "AAAR3sAAEAAAACYAAA", 0L)))
        .isEqualTo("SELECT /*+ NO_PARALLEL */ * FROM \"T\" WHERE ROWID < CHARTOROWID(?)");
    assertThat(
            adapter.getReadQuery(
                quotedSpec,
                Range.forPhysicalPartition(
                    quotedId, "AAAR3sAAEAAAACXAAA", "AAAR3sAAEAAAACYAAA", 1L)))
        .isEqualTo(
            "SELECT /*+ NO_PARALLEL */ * FROM \"T\" WHERE ROWID >= CHARTOROWID(?) AND ROWID <"
                + " CHARTOROWID(?)");
  }

  @Test
  public void testGetReadQuery_physicalPartitionValidation() {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("\"ORDERS\"").build();
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("ORDERS").build();
    TableSplitSpecification physicalSpec =
        physicalSpec("\"ORDERS\"", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);
    Range pkRange =
        Range.builder()
            .setTableIdentifier(tableId)
            .setColName("\"ID\"")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .setStart(1L)
            .setEnd(10L)
            .build();

    assertThrows(IllegalArgumentException.class, () -> adapter.getReadQuery(physicalSpec, null));
    assertThrows(IllegalArgumentException.class, () -> adapter.getReadQuery(physicalSpec, pkRange));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            adapter.getReadQuery(
                primaryKeySpec("\"ORDERS\""), Range.forPhysicalPartition(tableId, null, null, 0L)));
  }

  @Test
  public void testSetRangeQueryParameters_physicalPartitionAllBoundCombinations() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("\"ORDERS\"").build();
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("ORDERS").build();
    TableSplitSpecification spec =
        physicalSpec("\"ORDERS\"", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);

    PreparedStatement fullTablePs = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(
        spec, Range.forPhysicalPartition(tableId, null, null, 0L), fullTablePs);
    verifyNoInteractions(fullTablePs);

    PreparedStatement startOnlyPs = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(
        spec, Range.forPhysicalPartition(tableId, "AAAR3sAAEAAAACXAAA", null, 2L), startOnlyPs);
    verify(startOnlyPs).setString(1, "AAAR3sAAEAAAACXAAA");
    verifyNoMoreInteractions(startOnlyPs);

    PreparedStatement endOnlyPs = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(
        spec, Range.forPhysicalPartition(tableId, null, "AAAR3sAAEAAAACYAAA", 0L), endOnlyPs);
    verify(endOnlyPs).setString(1, "AAAR3sAAEAAAACYAAA");
    verifyNoMoreInteractions(endOnlyPs);

    PreparedStatement boundedPs = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(
        spec,
        Range.forPhysicalPartition(tableId, "AAAR3sAAEAAAACXAAA", "AAAR3sAAEAAAACYAAA", 1L),
        boundedPs);
    verify(boundedPs).setString(1, "AAAR3sAAEAAAACXAAA");
    verify(boundedPs).setString(2, "AAAR3sAAEAAAACYAAA");
    verifyNoMoreInteractions(boundedPs);
  }

  @Test
  public void testSetRangeQueryParameters_primaryKeyDelegationAndValidation() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("\"ORDERS\"").build();
    TableSplitSpecification pkSpec = primaryKeySpec("\"ORDERS\"");
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("ORDERS").build();
    TableSplitSpecification physSpec =
        physicalSpec("\"ORDERS\"", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);

    Range pkRange =
        Range.builder()
            .setTableIdentifier(tableId)
            .setColName("\"ID\"")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .setStart(10L)
            .setEnd(20L)
            .setIsLast(true)
            .build();
    PreparedStatement ps = mock(PreparedStatement.class);
    adapter.setRangeQueryParameters(pkSpec, pkRange, ps);
    verify(ps).setObject(1, true);
    verify(ps).setObject(2, 10L);
    verify(ps).setObject(3, 20L);
    verify(ps).setObject(4, true);
    verify(ps).setObject(5, 20L);
    verifyNoMoreInteractions(ps);

    assertThrows(
        IllegalArgumentException.class,
        () -> adapter.setRangeQueryParameters(physSpec, pkRange, mock(PreparedStatement.class)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            adapter.setRangeQueryParameters(
                pkSpec,
                Range.forPhysicalPartition(tableId, null, null, 0L),
                mock(PreparedStatement.class)));

    Range nonStringStartRange = mock(Range.class);
    when(nonStringStartRange.isPhysicalPartition()).thenReturn(true);
    when(nonStringStartRange.start()).thenReturn(123L);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            adapter.setRangeQueryParameters(
                physSpec, nonStringStartRange, mock(PreparedStatement.class)));

    Range nonStringEndRange = mock(Range.class);
    when(nonStringEndRange.isPhysicalPartition()).thenReturn(true);
    when(nonStringEndRange.start()).thenReturn(null);
    when(nonStringEndRange.end()).thenReturn(456L);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            adapter.setRangeQueryParameters(
                physSpec, nonStringEndRange, mock(PreparedStatement.class)));
  }

  @Test
  public void testGetPhysicalPartitionBoundaryQuery_defaultTarget() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("ORDERS").build();
    PhysicalPartitionTarget target = OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET;
    TableSplitSpecification spec = physicalSpec("\"ORDERS\"", table, target);

    BoundaryQuery query = adapter.getPhysicalPartitionBoundaryQuery(spec);

    assertThat(query.bindValues())
        .containsExactly(
            "HR",
            "ORDERS",
            target.targetPartitionBytes(),
            target.minPartitionBytes(),
            target.maxPartitionBytes(),
            target.maxPartitions())
        .inOrder();
    assertThat(countParameters(query.sql())).isEqualTo(query.bindValues().size());
    assertThat(query.sql()).contains("FROM SYS.DBA_EXTENTS");
    assertThat(query.sql()).doesNotContain("CROSS APPLY");
    assertThat(query.nonEmptyProbeSql())
        .isEqualTo("SELECT 1 FROM \"HR\".\"ORDERS\" WHERE ROWNUM = 1");
  }

  @Test
  public void testGetPhysicalPartitionBoundaryQuery_numPartitionsHint() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("HR").setTableName("ORDERS").build();
    PhysicalPartitionTarget target =
        OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET.withPipelineLimits(64L);
    TableSplitSpecification spec = physicalSpec("\"ORDERS\"", table, target);

    BoundaryQuery query = adapter.getPhysicalPartitionBoundaryQuery(spec);

    assertThat(query.bindValues())
        .containsExactly(
            "HR",
            "ORDERS",
            64L,
            target.minPartitionBytes(),
            target.maxPartitionBytes(),
            target.maxPartitions())
        .inOrder();
    assertThat(countParameters(query.sql())).isEqualTo(query.bindValues().size());
    assertThat(query.sql()).contains("CEIL(C.TOTAL / CAST(? AS NUMBER))");
  }

  @Test
  public void testGetPhysicalPartitionBoundaryQuery_quotesNamesInProbe() {
    PhysicalPartitionTable table =
        PhysicalPartitionTable.builder().setOwner("Hr").setTableName("my\"table").build();
    TableSplitSpecification spec =
        physicalSpec(
            "\"my\"\"table\"", table, OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET);

    BoundaryQuery query = adapter.getPhysicalPartitionBoundaryQuery(spec);

    // Names are bound as raw values in the layout query, and quoted in the probe.
    assertThat(query.bindValues().subList(0, 2)).containsExactly("Hr", "my\"table").inOrder();
    assertThat(query.nonEmptyProbeSql())
        .isEqualTo("SELECT 1 FROM \"Hr\".\"my\"\"table\" WHERE ROWNUM = 1");
  }

  @Test
  public void testGetPhysicalPartitionBoundaryQuery_rejectsNonPhysicalStrategy() {
    assertThrows(
        IllegalArgumentException.class,
        () -> adapter.getPhysicalPartitionBoundaryQuery(primaryKeySpec("\"ORDERS\"")));
    assertThrows(NullPointerException.class, () -> adapter.getPhysicalPartitionBoundaryQuery(null));

    PartitionMetadata nonPhysicalMetadata =
        new PartitionMetadata() {
          @Override
          public PartitionStrategy partitionStrategy() {
            return PartitionStrategy.PHYSICAL_PARTITION;
          }
        };
    TableSplitSpecification incompatibleMetadataSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(
                TableIdentifier.builder().setDataSourceId("ds").setTableName("\"ORDERS\"").build())
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(nonPhysicalMetadata)
            .build();
    assertThrows(
        IllegalArgumentException.class,
        () -> adapter.getPhysicalPartitionBoundaryQuery(incompatibleMetadataSpec));
  }

  @Test
  public void testDiscoverPartitionMetadata_returnsRequestedHeapTablesWithOracleDefaults()
      throws Exception {
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L, "OTHER", 5L));

    ImmutableMap<String, PartitionMetadata> metadata =
        adapter.discoverPartitionMetadata(
            dataSource, SCHEMA, ImmutableList.of("ORDERS", "IOT_TABLE", "ORDERS"));

    assertThat(metadata)
        .containsExactly(
            "ORDERS",
            PhysicalPartitionMetadata.create(
                PhysicalPartitionTable.builder()
                    .setOwner("HR")
                    .setTableName("ORDERS")
                    .setApproxTableBytes(1000L)
                    .build(),
                OracleDialectAdapter.DEFAULT_PHYSICAL_PARTITION_TARGET));
    assertThat(OracleDialectAdapter.HEAP_TABLES_QUERY).contains("AND NVL(T.DROPPED, 'NO') = 'NO'");
    verify(heapStatement).setFetchSize(OracleDialectAdapter.DISCOVERY_FETCH_SIZE);
    verify(externalTablesStatement).setFetchSize(OracleDialectAdapter.DISCOVERY_FETCH_SIZE);
    verify(externalTablesStatement).setString(1, "HR");
    verify(layoutStatement).executeQuery();
  }

  @Test
  public void testDiscoverPartitionMetadata_excludesExternalTables() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L, "EXT_LOGS", 0L));
    mockExternalTables(ImmutableList.of("EXT_LOGS"));

    ImmutableMap<String, PartitionMetadata> metadata =
        adapter.discoverPartitionMetadata(
            dataSource, SCHEMA, ImmutableList.of("ORDERS", "EXT_LOGS"));

    assertThat(metadata.keySet()).containsExactly("ORDERS");
    verify(layoutStatement).executeQuery();
  }

  @Test
  public void testDiscoverPartitionMetadata_allMatchingTablesExternalSkipsLayoutCheck()
      throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("EXT_LOGS", 0L));
    mockExternalTables(ImmutableList.of("EXT_LOGS"));

    assertThat(adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("EXT_LOGS")))
        .isEmpty();
    verify(connection, never()).prepareStatement(OracleDialectAdapter.LAYOUT_READABLE_QUERY);
  }

  @Test
  public void testDiscoverPartitionMetadata_usesNamespaceAsOwner() throws Exception {
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    ImmutableMap<String, PartitionMetadata> metadata =
        adapter.discoverPartitionMetadata(
            dataSource,
            JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("SALES").build(),
            ImmutableList.of("ORDERS"));

    verify(heapStatement).setString(1, "SALES");
    verify(externalTablesStatement).setString(1, "SALES");
    PhysicalPartitionMetadata pm = (PhysicalPartitionMetadata) metadata.get("ORDERS");
    assertThat(pm.table().owner()).isEqualTo("SALES");
  }

  @Test
  public void testDiscoverPartitionMetadata_blankNamespacePrefersConnectionGetSchema()
      throws Exception {
    when(connection.getSchema()).thenReturn("APP_SCHEMA");
    when(metaData.getUserName()).thenReturn("app_schema");
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    ImmutableMap<String, PartitionMetadata> metadata =
        adapter.discoverPartitionMetadata(
            dataSource,
            JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build(),
            ImmutableList.of("ORDERS"));

    verify(heapStatement).setString(1, "APP_SCHEMA");
    PhysicalPartitionMetadata pm = (PhysicalPartitionMetadata) metadata.get("ORDERS");
    assertThat(pm.table().owner()).isEqualTo("APP_SCHEMA");
  }

  @Test
  public void testDiscoverPartitionMetadata_blankNamespaceFallsBackToUserName() throws Exception {
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", -50L));

    ImmutableMap<String, PartitionMetadata> metadata =
        adapter.discoverPartitionMetadata(
            dataSource,
            JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build(),
            ImmutableList.of("ORDERS"));

    verify(heapStatement).setString(1, "HR");
    PhysicalPartitionMetadata pm = (PhysicalPartitionMetadata) metadata.get("ORDERS");
    assertThat(pm.table().owner()).isEqualTo("HR");
    assertThat(pm.table().approxTableBytes()).isEqualTo(0L);
  }

  @Test
  public void testDiscoverPartitionMetadata_noHeapTablesSkipsExternalAndLayoutCheck()
      throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("OTHER", 5L));

    assertThat(adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")))
        .isEmpty();
    verify(connection, never()).prepareStatement(OracleDialectAdapter.EXTERNAL_TABLES_QUERY);
    verify(connection, never()).prepareStatement(OracleDialectAdapter.LAYOUT_READABLE_QUERY);
  }

  @Test
  public void testDiscoverPartitionMetadata_beforeOracle19c() throws Exception {
    PreparedStatement hybridStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(HEAP_QUERY_WITH_HYBRID)).thenReturn(hybridStatement);
    when(hybridStatement.executeQuery())
        .thenThrow(
            new SQLSyntaxErrorException(
                "ORA-00904: \"T\".\"HYBRID\": invalid identifier", "42000", 904));
    PreparedStatement fallbackStatement =
        mockHeapTables(HEAP_QUERY_WITHOUT_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    assertThat(
            adapter
                .discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS"))
                .keySet())
        .containsExactly("ORDERS");
    verify(fallbackStatement).setFetchSize(OracleDialectAdapter.DISCOVERY_FETCH_SIZE);
  }

  @Test
  public void testDiscoverPartitionMetadata_non904HeapQueryErrorDoesNotFallback() throws Exception {
    PreparedStatement hybridStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(HEAP_QUERY_WITH_HYBRID)).thenReturn(hybridStatement);
    doThrow(new SQLSyntaxErrorException("ORA-00942: table or view does not exist", "42000", 942))
        .when(hybridStatement)
        .executeQuery();

    assertThrows(
        SchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
    verify(connection, never()).prepareStatement(HEAP_QUERY_WITHOUT_HYBRID);

    doThrow(new SQLException("ORA-01555: snapshot too old", "72000", 1555))
        .when(hybridStatement)
        .executeQuery();

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
    verify(connection, never()).prepareStatement(HEAP_QUERY_WITHOUT_HYBRID);
  }

  @Test
  public void testDiscoverPartitionMetadata_layoutTransientErrorIsRetriable() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));
    doThrow(
            new SQLRecoverableException(
                "ORA-03113: end-of-file on communication channel", "08006", 3113))
        .when(layoutStatement)
        .executeQuery();

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
  }

  @Test
  public void testDiscoverPartitionMetadata_layoutNotReadableFailsWithGrant() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));
    when(layoutStatement.executeQuery())
        .thenThrow(
            new SQLSyntaxErrorException("ORA-00942: table or view does not exist", "42000", 942));

    SchemaDiscoveryException e =
        assertThrows(
            SchemaDiscoveryException.class,
            () ->
                adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    assertThat(e.getCause()).hasMessageThat().contains("Grant SELECT on SYS.DBA_EXTENTS");
    assertThat(e.getCause()).hasMessageThat().contains("SELECT_CATALOG_ROLE");
  }

  @Test
  public void testDiscoverPartitionMetadata_insufficientPrivilegesFailsWithGrant()
      throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));
    when(layoutStatement.executeQuery())
        .thenThrow(new SQLException("ORA-01031: insufficient privileges", "42000", 1031));

    SchemaDiscoveryException e =
        assertThrows(
            SchemaDiscoveryException.class,
            () ->
                adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
    assertThat(e.getCause()).hasMessageThat().contains("Grant SELECT on SYS.DBA_EXTENTS");
  }

  @Test
  public void testDiscoverPartitionMetadata_nonTransientErrorsAreFatal() throws Exception {
    // ojdbc8 maps ORA-01017 (invalid credentials) to a plain SQLException.
    doThrow(new SQLException("ORA-01017: invalid username/password", "72000", 1017))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        SchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    doThrow(new SQLNonTransientConnectionException("Connection refused", "08001", 0))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        SchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
  }

  @Test
  public void testDiscoverPartitionMetadata_transientAndRecoverableErrorsAreRetriable()
      throws Exception {
    doThrow(new SQLTransientConnectionException("Temporary pool timeout", "08000", 0))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    doThrow(new SQLRecoverableException("ORA-17002: IO Error", "08006", 17002))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    // ojdbc8 maps ORA-12514 to SQLRecoverableException.
    doThrow(
            new SQLRecoverableException(
                "ORA-12514: listener does not know of service", "08006", 12514))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    // Server-side query timeout (ORA-01013) is retriable via checkForTimeout.
    doThrow(
            new SQLException(
                "ORA-01013: user requested cancel of current operation", "72000", 1013))
        .when(connection)
        .prepareStatement(anyString());

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
  }

  @Test
  public void testDiscoverPartitionMetadata_noTables() throws Exception {
    assertThat(adapter.discoverPartitionMetadata(dataSource, SCHEMA, ImmutableList.of())).isEmpty();
    verify(dataSource, never()).getConnection();
  }

  private PreparedStatement mockHeapTables(String query, ImmutableMap<String, Long> heapTables)
      throws SQLException {
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.prepareStatement(query)).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    ImmutableList<String> names = heapTables.keySet().asList();
    if (names.isEmpty()) {
      when(resultSet.next()).thenReturn(false);
      return statement;
    }
    Boolean[] more = new Boolean[names.size()];
    for (int i = 0; i < names.size(); i++) {
      more[i] = i < names.size() - 1;
    }
    when(resultSet.next()).thenReturn(true, more);
    when(resultSet.getString(1))
        .thenReturn(names.get(0), names.subList(1, names.size()).toArray(new String[0]));
    when(resultSet.getLong(2))
        .thenReturn(
            heapTables.get(names.get(0)),
            names.subList(1, names.size()).stream().map(heapTables::get).toArray(Long[]::new));
    return statement;
  }

  private PreparedStatement mockExternalTables(ImmutableList<String> externalTables)
      throws SQLException {
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.prepareStatement(OracleDialectAdapter.EXTERNAL_TABLES_QUERY))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    if (externalTables.isEmpty()) {
      when(resultSet.next()).thenReturn(false);
      return statement;
    }
    Boolean[] more = new Boolean[externalTables.size()];
    for (int i = 0; i < externalTables.size(); i++) {
      more[i] = i < externalTables.size() - 1;
    }
    when(resultSet.next()).thenReturn(true, more);
    when(resultSet.getString(1))
        .thenReturn(
            externalTables.get(0),
            externalTables.subList(1, externalTables.size()).toArray(new String[0]));
    return statement;
  }

  private static long countParameters(String sql) {
    return sql.chars().filter(c -> c == '?').count();
  }
}
