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
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionMetadata;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.physicalpartition.PhysicalPartitionTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundarySplitterFactory;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo.IndexType;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import javax.sql.DataSource;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

/** Test class for {@link OracleDialectAdapter}. */
@RunWith(MockitoJUnitRunner.class)
public class OracleDialectAdapterTest {

  @Mock private DataSource mockDataSource;
  @Mock private Connection mockConnection;
  @Mock private DatabaseMetaData mockMetaData;
  @Mock private ResultSet mockPkResultSet;
  @Mock private ResultSet mockColResultSet;

  private JdbcSchemaReference sourceSchemaReference;
  private OracleDialectAdapter adapter;

  @Before
  public void setUp() throws Exception {
    sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("TESTUSER").build();
    adapter = new OracleDialectAdapter();
    lenient().when(mockDataSource.getConnection()).thenReturn(mockConnection);
    lenient().when(mockConnection.getMetaData()).thenReturn(mockMetaData);
  }

  private void stubSinglePkColumn(
      String table,
      String colName,
      String typeName,
      int columnSize,
      int decimalDigits,
      boolean decimalDigitsWasNull)
      throws Exception {
    when(mockMetaData.getPrimaryKeys(null, "TESTUSER", table)).thenReturn(mockPkResultSet);
    when(mockPkResultSet.next()).thenReturn(true, false);
    when(mockPkResultSet.getString("COLUMN_NAME")).thenReturn(colName);
    when(mockPkResultSet.getString("PK_NAME")).thenReturn("PK_" + table);
    when(mockPkResultSet.getShort("KEY_SEQ")).thenReturn((short) 1);

    when(mockMetaData.getColumns(null, "TESTUSER", table, colName)).thenReturn(mockColResultSet);
    when(mockColResultSet.next()).thenReturn(true);
    when(mockColResultSet.getString("TYPE_NAME")).thenReturn(typeName);
    lenient().when(mockColResultSet.getInt("COLUMN_SIZE")).thenReturn(columnSize);
    lenient().when(mockColResultSet.getInt("DECIMAL_DIGITS")).thenReturn(decimalDigits);
    lenient().when(mockColResultSet.wasNull()).thenReturn(decimalDigitsWasNull);
  }

  @Test
  public void testDiscoverTableIndexesNumber38Zero() throws Exception {
    stubSinglePkColumn("ITEMS_38", "ID", "NUMBER", 38, 0, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_38"));

    assertThat(indexes.get("ITEMS_38")).hasSize(1);
    SourceColumnIndexInfo info = indexes.get("ITEMS_38").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(info.numericScale()).isEqualTo(0);
    assertThat(info.columnTypeName()).isEqualTo("NUMBER");
  }

  @Test
  public void testDiscoverTableIndexesNumberWithScale() throws Exception {
    stubSinglePkColumn("ITEMS_DEC", "ID", "NUMBER", 10, 2, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_DEC"));

    SourceColumnIndexInfo info = indexes.get("ITEMS_DEC").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(info.numericScale()).isEqualTo(2);
  }

  @Test
  public void testDiscoverTableIndexesUnconstrainedNumberSentinelMinus127() throws Exception {
    stubSinglePkColumn("ITEMS_UNCONSTRAINED", "ID", "NUMBER", 0, -127, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_UNCONSTRAINED"));

    SourceColumnIndexInfo info = indexes.get("ITEMS_UNCONSTRAINED").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(info.numericScale()).isEqualTo(0);
  }

  @Test
  public void testDiscoverTableIndexesUnconstrainedNumberNullScale() throws Exception {
    stubSinglePkColumn("ITEMS_NULL_SCALE", "ID", "NUMBER", 0, 0, true);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_NULL_SCALE"));

    SourceColumnIndexInfo info = indexes.get("ITEMS_NULL_SCALE").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(info.numericScale()).isEqualTo(0);
  }

  @Test
  public void testDiscoverTableIndexesNegativeScaleNumber() throws Exception {
    stubSinglePkColumn("ITEMS_NEG_SCALE", "ID", "NUMBER", 5, -2, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_NEG_SCALE"));

    SourceColumnIndexInfo info = indexes.get("ITEMS_NEG_SCALE").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(info.numericScale()).isEqualTo(-2);
  }

  @Test
  public void testDiscoverTableIndexesDecimalAndIntegerTypes() throws Exception {
    stubSinglePkColumn("ITEMS_DECIMAL", "ID", "DECIMAL", 20, 4, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_DECIMAL"));

    SourceColumnIndexInfo decInfo = indexes.get("ITEMS_DECIMAL").get(0);
    assertThat(decInfo.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(decInfo.numericScale()).isEqualTo(4);

    stubSinglePkColumn("ITEMS_INT", "ID", "INTEGER", 38, 0, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> intIndexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_INT"));

    SourceColumnIndexInfo intInfo = intIndexes.get("ITEMS_INT").get(0);
    assertThat(intInfo.indexType()).isEqualTo(IndexType.DECIMAL);
    assertThat(intInfo.numericScale()).isEqualTo(0);
  }

  @Test
  public void testDiscoverTableIndexesIntervalNotTreatedAsDecimal() throws Exception {
    stubSinglePkColumn("ITEMS_INTERVAL", "ID", "INTERVAL YEAR(2) TO MONTH", 2, 0, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_INTERVAL"));

    SourceColumnIndexInfo info = indexes.get("ITEMS_INTERVAL").get(0);
    assertThat(info.indexType()).isEqualTo(IndexType.OTHER);
    assertThat(info.numericScale()).isNull();
  }

  @Test
  public void testDiscoverTableIndexesStringAndTimestamp() throws Exception {
    stubSinglePkColumn("ITEMS_STR", "ID", "VARCHAR2", 64, 0, true);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> strIndexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_STR"));

    SourceColumnIndexInfo strInfo = strIndexes.get("ITEMS_STR").get(0);
    assertThat(strInfo.indexType()).isEqualTo(IndexType.STRING);
    assertThat(strInfo.stringMaxLength()).isEqualTo(64);
    assertThat(strInfo.numericScale()).isNull();

    stubSinglePkColumn("ITEMS_TS", "ID", "TIMESTAMP(6)", 11, 6, false);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> tsIndexes =
        adapter.discoverTableIndexes(
            mockDataSource, sourceSchemaReference, ImmutableList.of("ITEMS_TS"));

    SourceColumnIndexInfo tsInfo = tsIndexes.get("ITEMS_TS").get(0);
    assertThat(tsInfo.indexType()).isEqualTo(IndexType.TIME_STAMP);
    assertThat(tsInfo.columnTypeName()).isEqualTo("TIMESTAMP");
    assertThat(tsInfo.numericScale()).isNull();
  }

  @Test
  public void testDiscoverTablesFallsBackToUserNameWhenNamespaceIsNullOrBlank() throws Exception {
    when(mockMetaData.getUserName()).thenReturn("APP_SCHEMA");
    ResultSet rs = mock(ResultSet.class);
    when(mockMetaData.getTables(null, "APP_SCHEMA", null, new String[] {"TABLE"})).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("CUSTOMERS", "BIN$RECYCLE_TABLE");

    // Empty string namespace (Shard.java default when omitted in shardConfigs JSON)
    JdbcSchemaReference emptyNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build();
    ImmutableList<String> tablesEmpty = adapter.discoverTables(mockDataSource, emptyNsRef);
    assertThat(tablesEmpty).containsExactly("CUSTOMERS");

    // Whitespace-only namespace
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("ORDERS");
    JdbcSchemaReference blankNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("   ").build();
    ImmutableList<String> tablesBlank = adapter.discoverTables(mockDataSource, blankNsRef);
    assertThat(tablesBlank).containsExactly("ORDERS");

    // Null namespace
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("ITEMS");
    JdbcSchemaReference nullNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace(null).build();
    ImmutableList<String> tablesNull = adapter.discoverTables(mockDataSource, nullNsRef);
    assertThat(tablesNull).containsExactly("ITEMS");
  }

  @Test
  public void testDiscoverTablesUsesExplicitNamespaceWithoutUppercasing() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(mockMetaData.getTables(null, "AppSchema", null, new String[] {"TABLE"})).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("CUSTOMERS");

    JdbcSchemaReference mixedCaseRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("AppSchema").build();
    ImmutableList<String> tables = adapter.discoverTables(mockDataSource, mixedCaseRef);
    assertThat(tables).containsExactly("CUSTOMERS");
    verify(mockMetaData).getTables(null, "AppSchema", null, new String[] {"TABLE"});
  }

  @Test
  public void testDiscoverTableSchemaFallsBackToUserNameWhenNamespaceIsBlank() throws Exception {
    when(mockMetaData.getUserName()).thenReturn("APP_SCHEMA");
    ResultSet colRs = mock(ResultSet.class);
    when(mockMetaData.getColumns(null, "APP_SCHEMA", "CUSTOMERS", null)).thenReturn(colRs);
    when(colRs.next()).thenReturn(true, false);
    when(colRs.getString("COLUMN_NAME")).thenReturn("ID");
    when(colRs.getString("TYPE_NAME")).thenReturn("NUMBER");
    when(colRs.getLong("COLUMN_SIZE")).thenReturn(18L);
    when(colRs.getLong("DECIMAL_DIGITS")).thenReturn(0L);
    when(colRs.wasNull()).thenReturn(false, false);

    JdbcSchemaReference emptyNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build();
    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> schema =
        adapter.discoverTableSchema(mockDataSource, emptyNsRef, ImmutableList.of("CUSTOMERS"));

    assertThat(schema.get("CUSTOMERS")).containsKey("ID");
    verify(mockMetaData).getColumns(null, "APP_SCHEMA", "CUSTOMERS", null);
  }

  @Test
  public void testDiscoverTableIndexesFallsBackToUserNameWhenNamespaceIsBlank() throws Exception {
    when(mockMetaData.getUserName()).thenReturn("TESTUSER");
    stubSinglePkColumn("ITEMS_BLANK_NS", "ID", "NUMBER", 18, 0, false);

    JdbcSchemaReference emptyNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build();
    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(
            mockDataSource, emptyNsRef, ImmutableList.of("ITEMS_BLANK_NS"));

    assertThat(indexes.get("ITEMS_BLANK_NS")).hasSize(1);
    verify(mockMetaData).getPrimaryKeys(null, "TESTUSER", "ITEMS_BLANK_NS");
  }

  @Test
  public void testDiscoverTablesEscapesLikeWildcardsInSchemaName() throws Exception {
    when(mockMetaData.getSearchStringEscape()).thenReturn("/");
    ResultSet rs = mock(ResultSet.class);
    when(mockMetaData.getTables(null, "APP/_1", null, new String[] {"TABLE"})).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("CUSTOMERS");

    JdbcSchemaReference underscoreRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("APP_1").build();
    assertThat(adapter.discoverTables(mockDataSource, underscoreRef)).containsExactly("CUSTOMERS");
    verify(mockMetaData).getTables(null, "APP/_1", null, new String[] {"TABLE"});

    ResultSet rsSpecial = mock(ResultSet.class);
    when(mockMetaData.getTables(null, "100/%/_A//B", null, new String[] {"TABLE"}))
        .thenReturn(rsSpecial);
    when(rsSpecial.next()).thenReturn(true, false);
    when(rsSpecial.getString("TABLE_NAME")).thenReturn("ORDERS");

    JdbcSchemaReference specialRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("100%_A/B").build();
    assertThat(adapter.discoverTables(mockDataSource, specialRef)).containsExactly("ORDERS");
    verify(mockMetaData).getTables(null, "100/%/_A//B", null, new String[] {"TABLE"});
  }

  @Test
  public void testDiscoverTableSchemaEscapesLikeWildcards() throws Exception {
    when(mockMetaData.getSearchStringEscape()).thenReturn("/");
    ResultSet colRs = mock(ResultSet.class);
    when(mockMetaData.getColumns(null, "APP/_1", "T/_1", null)).thenReturn(colRs);
    when(colRs.next()).thenReturn(true, false);
    when(colRs.getString("COLUMN_NAME")).thenReturn("ID_1");
    when(colRs.getString("TYPE_NAME")).thenReturn("NUMBER");
    when(colRs.getLong("COLUMN_SIZE")).thenReturn(18L);
    when(colRs.getLong("DECIMAL_DIGITS")).thenReturn(0L);
    when(colRs.wasNull()).thenReturn(false, false);

    JdbcSchemaReference ref =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("APP_1").build();
    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> schema =
        adapter.discoverTableSchema(mockDataSource, ref, ImmutableList.of("T_1"));

    assertThat(schema.get("T_1")).containsKey("ID_1");
    verify(mockMetaData).getColumns(null, "APP/_1", "T/_1", null);
  }

  @Test
  public void testDiscoverTableIndexesEscapesLikeWildcards() throws Exception {
    when(mockMetaData.getSearchStringEscape()).thenReturn("/");
    when(mockMetaData.getPrimaryKeys(null, "APP/_1", "T_1")).thenReturn(mockPkResultSet);
    when(mockPkResultSet.next()).thenReturn(true, false);
    when(mockPkResultSet.getString("COLUMN_NAME")).thenReturn("ID_1");
    when(mockPkResultSet.getString("PK_NAME")).thenReturn("PK_T_1");
    when(mockPkResultSet.getShort("KEY_SEQ")).thenReturn((short) 1);

    when(mockMetaData.getColumns(null, "APP/_1", "T/_1", "ID/_1")).thenReturn(mockColResultSet);
    when(mockColResultSet.next()).thenReturn(true);
    when(mockColResultSet.getString("TYPE_NAME")).thenReturn("NUMBER");
    when(mockColResultSet.getInt("DECIMAL_DIGITS")).thenReturn(0);
    when(mockColResultSet.wasNull()).thenReturn(false);

    JdbcSchemaReference ref =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("APP_1").build();
    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> indexes =
        adapter.discoverTableIndexes(mockDataSource, ref, ImmutableList.of("T_1"));

    assertThat(indexes.get("T_1")).hasSize(1);
    verify(mockMetaData).getPrimaryKeys(null, "APP/_1", "T_1");
    verify(mockMetaData).getColumns(null, "APP/_1", "T/_1", "ID/_1");
  }

  @Test
  public void testDiscoverTablesPrefersConnectionGetSchemaOverLowercaseUserName() throws Exception {
    when(mockConnection.getSchema()).thenReturn("APP_SCHEMA");
    lenient().when(mockMetaData.getUserName()).thenReturn("app_schema");
    ResultSet rs = mock(ResultSet.class);
    when(mockMetaData.getTables(null, "APP_SCHEMA", null, new String[] {"TABLE"})).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn("CUSTOMERS");

    JdbcSchemaReference emptyNsRef =
        JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build();
    assertThat(adapter.discoverTables(mockDataSource, emptyNsRef)).containsExactly("CUSTOMERS");
    verify(mockMetaData).getTables(null, "APP_SCHEMA", null, new String[] {"TABLE"});
  }

  private static PhysicalPartitionTarget samplePhysicalPartitionTarget() {
    return PhysicalPartitionTarget.builder()
        .setMinPartitionBytes(1024L * 1024L)
        .setTargetPartitionBytes(32L * 1024L * 1024L)
        .setMaxPartitionBytes(256L * 1024L * 1024L)
        .build();
  }

  @Test
  public void testGetReadQuery() {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("CUSTOMERS").build();
    TableSplitSpecification spec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnName("ID")
                        .setColumnClass(Long.class)
                        .setColumnTypeName("NUMBER")
                        .build()))
            .setApproxRowCount(100L)
            .build();
    assertThat(adapter.getReadQuery(spec, null))
        .isEqualTo(
            "SELECT * FROM \"CUSTOMERS\" WHERE ((TO_CHAR(?) IN ('0', 'false', 'FALSE')) OR"
                + " (\"ID\" >= ? AND (\"ID\" < ? OR (TO_CHAR(?) IN ('1', 'true', 'TRUE') AND"
                + " \"ID\" = ?))))");

    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setApproxRowCount(100L)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(
                PhysicalPartitionMetadata.create(
                    PhysicalPartitionTable.builder()
                        .setOwner("TESTUSER")
                        .setTableName("CUSTOMERS")
                        .build(),
                    samplePhysicalPartitionTarget()))
            .build();
    assertThrows(
        UnsupportedOperationException.class, () -> adapter.getReadQuery(physicalSpec, null));
  }

  @Test
  public void testGetBoundaryQuery() {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("CUSTOMERS").build();
    PartitionColumn idCol =
        PartitionColumn.builder()
            .setColumnName("ID")
            .setColumnClass(Long.class)
            .setColumnTypeName("NUMBER")
            .build();
    TableSplitSpecification emptyColsSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of())
            .setApproxRowCount(100L)
            .build();
    TableSplitSpecification withIdSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of(idCol))
            .setApproxRowCount(100L)
            .build();

    assertThat(adapter.getBoundaryQuery(emptyColsSpec, idCol).sql())
        .isEqualTo("SELECT MIN(\"ID\"), MAX(\"ID\") FROM \"CUSTOMERS\"");
    assertThat(adapter.getBoundaryQuery(withIdSpec, idCol).sql())
        .isEqualTo(
            "SELECT MIN(\"ID\"), MAX(\"ID\") FROM \"CUSTOMERS\" WHERE ((TO_CHAR(?) IN ('0',"
                + " 'false', 'FALSE')) OR (\"ID\" >= ? AND (\"ID\" < ? OR (TO_CHAR(?) IN ('1',"
                + " 'true', 'TRUE') AND \"ID\" = ?))))");

    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(
            PhysicalPartitionTable.builder().setOwner("TESTUSER").setTableName("CUSTOMERS").build(),
            samplePhysicalPartitionTarget());
    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();
    assertThrows(
        UnsupportedOperationException.class, () -> adapter.getBoundaryQuery(physicalSpec, null));
    assertThrows(IllegalArgumentException.class, () -> adapter.getBoundaryQuery(withIdSpec, null));
  }

  @Test
  public void testSetRangeQueryParameters() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("ds").setTableName("CUSTOMERS").build();
    PartitionColumn idCol =
        PartitionColumn.builder()
            .setColumnName("ID")
            .setColumnClass(Long.class)
            .setColumnTypeName("NUMBER")
            .build();
    TableSplitSpecification pkSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of(idCol))
            .setApproxRowCount(100L)
            .build();
    Range pkRange =
        Range.<Long>builder()
            .setTableIdentifier(tableId)
            .setColName("ID")
            .setColClass(Long.class)
            .setColumnTypeName("NUMBER")
            .setStart(1L)
            .setEnd(10L)
            .setIsLast(true)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();
    PreparedStatement stmt = mock(PreparedStatement.class);

    adapter.setRangeQueryParameters(pkSpec, pkRange, stmt);

    verify(stmt).setObject(1, true);
    verify(stmt).setObject(2, 1L);
    verify(stmt).setObject(3, 10L);
    verify(stmt).setObject(4, true);
    verify(stmt).setObject(5, 10L);

    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(
            PhysicalPartitionTable.builder().setOwner("TESTUSER").setTableName("CUSTOMERS").build(),
            samplePhysicalPartitionTarget());
    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();
    Range physicalRange = Range.forPhysicalPartition(tableId, "A", "B", 0);
    assertThrows(
        UnsupportedOperationException.class,
        () -> adapter.setRangeQueryParameters(physicalSpec, physicalRange, stmt));
  }
}
