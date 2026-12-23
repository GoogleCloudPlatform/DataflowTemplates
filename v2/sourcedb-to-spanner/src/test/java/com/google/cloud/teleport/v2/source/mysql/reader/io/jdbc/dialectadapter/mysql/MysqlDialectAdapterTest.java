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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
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
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationOrderRow;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo.IndexType;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.InformationSchemaCols;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.InformationSchemaStatsCols;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.MySqlVersion;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.List;
import javax.sql.DataSource;
import org.apache.commons.dbcp2.BasicDataSource;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.mockito.stubbing.OngoingStubbing;

/** Test class for {@link MysqlDialectAdapter}. */
@RunWith(MockitoJUnitRunner.class)
public class MysqlDialectAdapterTest {
  @Mock DataSource mockDataSource;
  @Mock Connection mockConnection;

  @Mock PreparedStatement mockPreparedStatement;

  @Mock Statement mockStatement;

  @Test
  public void testDiscoverTableSchema() throws SQLException, RetriableSchemaDiscoveryException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    final ResultSet mockResultSet = getMockInfoSchemaRs(testTable);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    doNothing().when(mockPreparedStatement).setString(1, testTable);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    assertThat(
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(
                        mockDataSource),
                    SourceSchemaReference.ofJdbc(sourceSchemaReference),
                    ImmutableList.of(testTable)))
        .isEqualTo(getExpectedColumnMapping(testTable));
  }

  @Test
  public void testDiscoverTableSchemaBulk() throws SQLException, RetriableSchemaDiscoveryException {
    final String table1 = "table1";
    final String table2 = "table2";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    final ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true, true, false);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(table1, table2);
    when(mockResultSet.getString(InformationSchemaCols.NAME_COL)).thenReturn("col1", "col2");
    when(mockResultSet.getString(InformationSchemaCols.TYPE_COL)).thenReturn("int", "int");
    when(mockResultSet.wasNull()).thenReturn(true, true, true, true, true, true);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> result =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableSchema(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                ImmutableList.of(table1, table2));

    assertThat(result).hasSize(2);
    assertThat(result).containsKey(table1);
    assertThat(result).containsKey(table2);
  }

  @Test
  public void testDiscoverTableSchemaGetConnectionException() throws SQLException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection())
        .thenThrow(new SQLTransientConnectionException("test"))
        .thenThrow(new SQLNonTransientConnectionException("test"));

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testDiscoverTableSchemaPrepareStatementException() throws SQLException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockConnection.prepareStatement(anyString())).thenThrow(new SQLException("test"));
    when(mockDataSource.getConnection()).thenReturn(mockConnection);

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testDiscoverTableSchemaSetStringException() throws SQLException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    doThrow(SQLException.class).when(mockPreparedStatement).setString(1, testTable);

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testDiscoverTableSchemaExecuteQueryException() throws SQLException {

    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    doNothing().when(mockPreparedStatement).setString(1, testTable);
    when(mockPreparedStatement.executeQuery()).thenThrow(new SQLException());

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testDiscoverTableSchemaRsException() throws SQLException {

    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    doNothing().when(mockPreparedStatement).setString(1, testTable);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
    when(mockResultSet.next()).thenThrow(new SQLException());

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableSchema(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testGetSchemaDiscoveryQuery() {
    assertThat(
            MysqlDialectAdapter.getSchemaDiscoveryQuery(
                JdbcSchemaReference.builder().setDbName("testDB").build(), 1))
        .isEqualTo(
            "SELECT TABLE_NAME, COLUMN_NAME,COLUMN_TYPE,CHARACTER_MAXIMUM_LENGTH,NUMERIC_PRECISION,NUMERIC_SCALE FROM INFORMATION_SCHEMA.Columns WHERE TABLE_SCHEMA = 'testDB' AND TABLE_NAME IN (?)");
  }

  @Test
  public void testDiscoverTablesBasic() throws SQLException, RetriableSchemaDiscoveryException {
    ImmutableList<String> testTables =
        ImmutableList.of("testTable1", "testTable2", "testTable3", "testTable4");

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.createStatement()).thenReturn(mockStatement);
    when(mockStatement.executeQuery(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE "
                + "TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = 'testDB' "))
        .thenReturn(mockResultSet);
    OngoingStubbing stubGetString = when(mockResultSet.getString(1));
    for (String tbl : testTables) {
      stubGetString = stubGetString.thenReturn(tbl);
    }
    // Unfortunately Mocktio does not let us wire 2 stubs in parallel.
    OngoingStubbing stubNext = when(mockResultSet.next());
    for (String tbl : testTables) {
      stubNext = stubNext.thenReturn(true);
    }
    stubNext.thenReturn(false);

    ImmutableList<String> tables =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTables(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference));

    assertThat(tables).isEqualTo(testTables);
  }

  @Test
  public void testDiscoverTablesGetConnectionException() throws SQLException {

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection())
        .thenThrow(new SQLTransientConnectionException("test"))
        .thenThrow(new SQLNonTransientConnectionException("test"));

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTables(mockDataSource, sourceSchemaReference));

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTables(mockDataSource, sourceSchemaReference));
  }

  @Test
  public void testDiscoverTablesRsException() throws SQLException {

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.createStatement()).thenReturn(mockStatement);
    when(mockStatement.executeQuery(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE "
                + "TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = 'testDB' "))
        .thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getString(1)).thenThrow(new SQLException("test"));

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTables(mockDataSource, sourceSchemaReference));
  }

  @Test
  public void testDiscoverIndexesBasic() throws SQLException, RetriableSchemaDiscoveryException {
    ImmutableList<String> testTables = ImmutableList.of("testTable1");
    ImmutableList<String> colTypes =
        ImmutableList.of(
            "float",
            "float", // float(p, d)
            "integer",
            "bit",
            "char",
            "varbinary",
            "binary",
            "year",
            "bool",
            "date",
            "decimal",
            "double",
            "double", // double(p, d)
            "time");
    ImmutableList<SourceColumnIndexInfo> expectedSourceColumnIndexInfos =
        getExpectedSourceColumnIndexInfosForBasicIndexes(false);

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);
    ResultSetMetaData mockMetadata = mock(ResultSetMetaData.class);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, true);
    doNothing().when(mockPreparedStatement).setString(1, testTables.get(0));
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    when(mockResultSet.getMetaData()).thenReturn(mockMetadata);
    when(mockMetadata.getColumnCount()).thenReturn(InformationSchemaStatsCols.colList().size());
    for (int i = 0; i < InformationSchemaStatsCols.colList().size(); i++) {
      when(mockMetadata.getColumnName(i + 1))
          .thenReturn(InformationSchemaStatsCols.colList().get(i));
    }

    wireMockResultSet(
        colTypes, getExpectedSourceColumnIndexInfosForBasicIndexes(true), mockResultSet);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(testTables.get(0));

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoveredIndexes =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableIndexes(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                testTables);

    assertThat(discoveredIndexes)
        .isEqualTo(ImmutableMap.of(testTables.get(0), expectedSourceColumnIndexInfos));
  }

  @Test
  public void testDiscoverTableIndexesBulk()
      throws SQLException, RetriableSchemaDiscoveryException {
    final String table1 = "table1";
    final String table2 = "table2";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    final ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true, true, false);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(table1, table2);
    when(mockResultSet.getMetaData()).thenReturn(mock(ResultSetMetaData.class));
    when(mockResultSet.getString(InformationSchemaStatsCols.COL_NAME_COL))
        .thenReturn("col1", "col2");
    when(mockResultSet.getString(InformationSchemaStatsCols.INDEX_NAME_COL))
        .thenReturn("pk1", "pk2");
    when(mockResultSet.getBoolean(InformationSchemaStatsCols.NON_UNIQ_COL))
        .thenReturn(false, false);
    when(mockResultSet.getLong(InformationSchemaStatsCols.CARDINALITY_COL)).thenReturn(10L, 20L);
    when(mockResultSet.getLong(InformationSchemaStatsCols.ORDINAL_POS_COL)).thenReturn(1L, 1L);
    when(mockResultSet.getString(InformationSchemaStatsCols.TYPE_COL)).thenReturn("int", "int");
    when(mockResultSet.wasNull()).thenReturn(true, true, true, true, true, true);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, true);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> result =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableIndexes(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                ImmutableList.of(table1, table2));

    assertThat(result).hasSize(2);
    assertThat(result).containsKey(table1);
    assertThat(result).containsKey(table2);
  }

  private ImmutableList<SourceColumnIndexInfo> getExpectedSourceColumnIndexInfosForBasicIndexes(
      boolean isForMock) {
    return ImmutableList.of(
        SourceColumnIndexInfo.builder()
            .setColumnName("testColFloat1")
            .setIndexName("testIndexFloat1")
            .setIsUnique(false)
            .setIsPrimary(false)
            .setCardinality(42L)
            .setOrdinalPosition(1)
            .setIndexType(IndexType.FLOAT)
            // to test default decimal step size when not specified in column definition
            .setDecimalStepSize(isForMock ? null : new BigDecimal("0.00001"))
            .setColumnTypeName("FLOAT")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColFloat2")
            .setIndexName("testIndexFloat2")
            .setIsUnique(false)
            .setIsPrimary(false)
            .setCardinality(42L)
            .setOrdinalPosition(1)
            .setIndexType(IndexType.FLOAT)
            .setDecimalStepSize(new BigDecimal("0.000001")) // FLOAT(p, d = 6)
            .setColumnTypeName("FLOAT")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testCol1")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.NUMERIC)
            .setOrdinalPosition(1)
            .setColumnTypeName("INTEGER")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColBit")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.NUMERIC)
            .setOrdinalPosition(4)
            .setColumnTypeName("BIT")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testCol2")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.STRING)
            .setOrdinalPosition(2)
            .setCollationReference(
                CollationReference.builder()
                    .setDbCharacterSet("`utf8mb4`")
                    .setDbCollation("`utf8mb4_0900_ai_ci`")
                    .setPadSpace(false)
                    .build())
            .setStringMaxLength(42)
            .setColumnTypeName("CHAR")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColVarBinary")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.BINARY)
            .setOrdinalPosition(3)
            .setColumnTypeName("VARBINARY")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColBinary")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.BINARY)
            .setOrdinalPosition(4)
            .setColumnTypeName("BINARY")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColYear")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(100L)
            .setIndexType(IndexType.NUMERIC)
            .setOrdinalPosition(6)
            .setColumnTypeName("YEAR")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColBool")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(2L)
            .setIndexType(IndexType.NUMERIC)
            .setOrdinalPosition(5)
            .setColumnTypeName("BOOL")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColDate")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(3L)
            .setIndexType(IndexType.DATE)
            .setOrdinalPosition(6)
            .setColumnTypeName("DATE")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColDecimal")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(42L)
            .setIndexType(IndexType.DECIMAL)
            .setOrdinalPosition(5)
            .setNumericScale(5)
            .setColumnTypeName("DECIMAL")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColDouble1")
            .setIndexName("testIndexDouble1")
            .setIsUnique(false)
            .setIsPrimary(false)
            .setCardinality(42L)
            .setOrdinalPosition(1)
            .setIndexType(IndexType.DOUBLE)
            // to test default decimal step size when not specified in column definition
            .setDecimalStepSize(isForMock ? null : new BigDecimal("0.0000000001"))
            .setColumnTypeName("DOUBLE")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColDouble2")
            .setIndexName("testIndexDouble2")
            .setIsUnique(false)
            .setIsPrimary(false)
            .setCardinality(42L)
            .setOrdinalPosition(1)
            .setIndexType(IndexType.DOUBLE)
            .setDecimalStepSize(new BigDecimal("0.000001")) // Double(p, d = 6)
            .setColumnTypeName("DOUBLE")
            .build(),
        SourceColumnIndexInfo.builder()
            .setColumnName("testColTime")
            .setIndexName("primary")
            .setIsUnique(true)
            .setIsPrimary(true)
            .setCardinality(100L)
            .setIndexType(IndexType.DURATION)
            .setOrdinalPosition(6)
            .setDatetimePrecision(6)
            .setColumnTypeName("TIME")
            .build());
  }

  @Test
  public void testDiscoverIndexes5_7() throws SQLException, RetriableSchemaDiscoveryException {
    ImmutableList<String> testTables = ImmutableList.of("testTable1");
    ImmutableList<String> colTypes = ImmutableList.of("integer", "char", "varBinary");
    ImmutableList<SourceColumnIndexInfo> expectedSourceColumnIndexInfos =
        ImmutableList.of(
            SourceColumnIndexInfo.builder()
                .setColumnName("testCol0")
                .setIndexName("testIndex1")
                .setIsUnique(false)
                .setIsPrimary(false)
                .setCardinality(42L)
                .setOrdinalPosition(1)
                .setIndexType(IndexType.NUMERIC)
                .setColumnTypeName("INTEGER")
                .build(),
            SourceColumnIndexInfo.builder()
                .setColumnName("testCol1")
                .setIndexName("primary")
                .setIsUnique(true)
                .setIsPrimary(true)
                .setCardinality(42L)
                .setIndexType(IndexType.STRING)
                .setOrdinalPosition(2)
                .setCollationReference(
                    CollationReference.builder()
                        .setDbCharacterSet("`big5`")
                        .setDbCollation("`big5_chinese_ci`")
                        .setPadSpace(true)
                        .build())
                .setStringMaxLength(42)
                .setColumnTypeName("CHAR")
                .build(),
            SourceColumnIndexInfo.builder()
                .setColumnName("testColVarBinary")
                .setIndexName("primary")
                .setIsUnique(true)
                .setIsPrimary(true)
                .setCardinality(42L)
                .setIndexType(IndexType.BINARY)
                .setOrdinalPosition(3)
                .setColumnTypeName("VARBINARY")
                .build());

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);
    ResultSetMetaData mockMetadata = mock(ResultSetMetaData.class);
    when(mockResultSet.getMetaData()).thenReturn(mockMetadata);
    ImmutableList<String> cols =
        InformationSchemaStatsCols.colList().stream()
            .filter(c -> !c.equals(InformationSchemaStatsCols.PAD_SPACE_COL))
            .collect(ImmutableList.toImmutableList());
    when(mockMetadata.getColumnCount()).thenReturn(cols.size());
    for (int i = 0; i < cols.size(); i++) {
      when(mockMetadata.getColumnName(i + 1)).thenReturn(cols.get(i));
    }

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, false);
    doNothing().when(mockPreparedStatement).setString(1, testTables.get(0));
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    wireMockResultSet(colTypes, expectedSourceColumnIndexInfos, mockResultSet);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(testTables.get(0));
    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoveredIndexes =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableIndexes(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                testTables);

    assertThat(discoveredIndexes)
        .isEqualTo(ImmutableMap.of(testTables.get(0), expectedSourceColumnIndexInfos));
  }

  private static void wireMockResultSet(
      ImmutableList<String> colTypes,
      ImmutableList<SourceColumnIndexInfo> expectedSourceColumnIndexInfos,
      ResultSet mockResultSet)
      throws SQLException {
    OngoingStubbing stubGetColName =
        when(mockResultSet.getString(InformationSchemaStatsCols.COL_NAME_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubGetColName = stubGetColName.thenReturn(info.columnName());
    }
    // Unfortunately Mocktio does not let us wire 2 stubs in parallel.
    OngoingStubbing stubGetIndexName =
        when(mockResultSet.getString(InformationSchemaStatsCols.INDEX_NAME_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubGetIndexName = stubGetIndexName.thenReturn(info.indexName());
    }
    OngoingStubbing stubGetNonUnique =
        when(mockResultSet.getBoolean(InformationSchemaStatsCols.NON_UNIQ_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubGetNonUnique = stubGetNonUnique.thenReturn(!info.isUnique());
    }
    OngoingStubbing stubGetCardinality =
        when(mockResultSet.getLong(InformationSchemaStatsCols.CARDINALITY_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubGetCardinality = stubGetCardinality.thenReturn(info.cardinality());
    }
    OngoingStubbing stubGetOrdinalPos =
        when(mockResultSet.getLong(InformationSchemaStatsCols.ORDINAL_POS_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubGetOrdinalPos = stubGetOrdinalPos.thenReturn(info.ordinalPosition());
    }
    OngoingStubbing stubGetColType =
        when(mockResultSet.getString(InformationSchemaStatsCols.TYPE_COL));
    for (String colType : colTypes) {
      stubGetColType = stubGetColType.thenReturn(colType);
    }

    OngoingStubbing stubCharMaxLengthCol =
        when(mockResultSet.getInt(InformationSchemaStatsCols.CHAR_MAX_LENGTH_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubCharMaxLengthCol =
          stubCharMaxLengthCol.thenReturn(
              (info.stringMaxLength() == null) ? 0 : info.stringMaxLength());
    }
    // Note that CharMaxLength is the only integer column in this query till now.
    OngoingStubbing stubWasNull = when(mockResultSet.wasNull());
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      stubWasNull =
          stubWasNull
              .thenReturn(info.stringMaxLength() == null)
              .thenReturn(info.numericScale() == null)
              .thenReturn(info.datetimePrecision() == null);
    }

    OngoingStubbing stubCharSetCol =
        when(mockResultSet.getString(InformationSchemaStatsCols.CHARACTER_SET_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      String ret =
          (info.collationReference() == null) ? null : info.collationReference().dbCharacterSet();
      stubCharSetCol = stubCharSetCol.thenReturn(ret);
    }
    OngoingStubbing stubCollationCol =
        when(mockResultSet.getString(InformationSchemaStatsCols.COLLATION_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      String ret =
          (info.collationReference() == null) ? null : info.collationReference().dbCollation();
      stubCollationCol = stubCollationCol.thenReturn(ret);
    }
    OngoingStubbing stubPadSpaceCol =
        when(mockResultSet.getString(InformationSchemaStatsCols.PAD_SPACE_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      String ret =
          (info.collationReference() == null)
              ? null
              : (info.collationReference().padSpace() ? "PAD SPACE" : "NO PAD");
      stubPadSpaceCol = stubPadSpaceCol.thenReturn(ret);
    }
    OngoingStubbing stubNumericScaleCol =
        when(mockResultSet.getInt(InformationSchemaStatsCols.NUMERIC_SCALE_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      int ret = 0;
      if (info.numericScale() != null) {
        ret = info.numericScale();
      } else if (info.decimalStepSize() != null) {
        ret = info.decimalStepSize().scale();
      }
      stubNumericScaleCol = stubNumericScaleCol.thenReturn(ret);
    }
    OngoingStubbing stubDatetimePrecision =
        when(mockResultSet.getInt(InformationSchemaStatsCols.DATETIME_PRECISION_COL));
    for (SourceColumnIndexInfo info : expectedSourceColumnIndexInfos) {
      int ret = info.datetimePrecision() == null ? 0 : info.datetimePrecision();
      stubDatetimePrecision = stubDatetimePrecision.thenReturn(ret);
    }
    OngoingStubbing stubNext = when(mockResultSet.next());
    for (long i = 0; i < expectedSourceColumnIndexInfos.size(); i++) {
      stubNext = stubNext.thenReturn(true);
    }
    stubNext = stubNext.thenReturn(false);
  }

  @Test
  public void testGetIndexDiscoveryQuery() {
    assertThat(
            MysqlDialectAdapter.getIndexDiscoveryQuery(
                JdbcSchemaReference.builder().setDbName("testDB").build(), 1, true))
        .isEqualTo(
            "SELECT stats.TABLE_NAME, stats.COLUMN_NAME as 'stats.COLUMN_NAME', stats.INDEX_NAME as 'stats.INDEX_NAME', stats.SEQ_IN_INDEX as 'stats.SEQ_IN_INDEX', stats.NON_UNIQUE as 'stats.NON_UNIQUE', stats.CARDINALITY as 'stats.CARDINALITY', cols.COLUMN_TYPE as 'cols.COLUMN_TYPE', cols.CHARACTER_MAXIMUM_LENGTH as 'cols.CHARACTER_MAXIMUM_LENGTH', cols.CHARACTER_SET_NAME as 'cols.CHARACTER_SET_NAME', cols.COLLATION_NAME as 'cols.COLLATION_NAME', cols.DATETIME_PRECISION as 'cols.DATETIME_PRECISION', collations.PAD_ATTRIBUTE as 'collations.PAD_ATTRIBUTE', cols.NUMERIC_SCALE as 'cols.NUMERIC_SCALE'  FROM INFORMATION_SCHEMA.STATISTICS stats JOIN INFORMATION_SCHEMA.COLUMNS cols ON stats.table_schema = cols.table_schema AND stats.table_name = cols.table_name AND stats.column_name = cols.column_name LEFT JOIN INFORMATION_SCHEMA.COLLATIONS collations ON cols.COLLATION_NAME = collations.COLLATION_NAME WHERE stats.TABLE_SCHEMA = 'testDB' AND stats.TABLE_NAME IN (?)");
  }

  @Test
  public void testGetIndexDiscoveryQuery5_7() {
    assertThat(
            MysqlDialectAdapter.getIndexDiscoveryQuery(
                JdbcSchemaReference.builder().setDbName("testDB").build(), 1, false))
        .isEqualTo(
            "SELECT stats.TABLE_NAME, stats.COLUMN_NAME as 'stats.COLUMN_NAME', stats.INDEX_NAME as 'stats.INDEX_NAME', stats.SEQ_IN_INDEX as 'stats.SEQ_IN_INDEX', stats.NON_UNIQUE as 'stats.NON_UNIQUE', stats.CARDINALITY as 'stats.CARDINALITY', cols.COLUMN_TYPE as 'cols.COLUMN_TYPE', cols.CHARACTER_MAXIMUM_LENGTH as 'cols.CHARACTER_MAXIMUM_LENGTH', cols.CHARACTER_SET_NAME as 'cols.CHARACTER_SET_NAME', cols.COLLATION_NAME as 'cols.COLLATION_NAME', cols.DATETIME_PRECISION as 'cols.DATETIME_PRECISION', 'PAD SPACE' as 'collations.PAD_ATTRIBUTE', cols.NUMERIC_SCALE as 'cols.NUMERIC_SCALE'  FROM INFORMATION_SCHEMA.STATISTICS stats JOIN INFORMATION_SCHEMA.COLUMNS cols ON stats.table_schema = cols.table_schema AND stats.table_name = cols.table_name AND stats.column_name = cols.column_name WHERE stats.TABLE_SCHEMA = 'testDB' AND stats.TABLE_NAME IN (?)");
  }

  @Test
  public void testDiscoverTableIndexesGetConnectionException() throws SQLException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection())
        .thenThrow(new SQLTransientConnectionException("test"))
        .thenThrow(new SQLNonTransientConnectionException("test"));

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableIndexes(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));

    assertThrows(
        SchemaDiscoveryException.class,
        () ->
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .discoverTableIndexes(
                    mockDataSource, sourceSchemaReference, ImmutableList.of(testTable)));
  }

  @Test
  public void testDiscoverIndexesSqlExceptions()
      throws SQLException, RetriableSchemaDiscoveryException {
    ImmutableList<String> testTables = ImmutableList.of("testTable1");
    long exceptionCount = 0;

    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString()))
        .thenThrow(new SQLException("test"))
        .thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, true);
    exceptionCount++;
    doThrow(new SQLException("test"))
        .doNothing()
        .when(mockPreparedStatement)
        .setString(1, testTables.get(0));
    exceptionCount++;
    when(mockPreparedStatement.executeQuery())
        .thenThrow(new SQLException("test"))
        .thenReturn(mockResultSet);
    exceptionCount++;
    when(mockResultSet.next()).thenThrow(new SQLException("test")).thenReturn(true);
    exceptionCount++;
    when(mockResultSet.getString(anyString())).thenThrow(new SQLException("test"));
    exceptionCount++;
    for (long i = 0; i < exceptionCount; i++) {
      assertThrows(
          SchemaDiscoveryException.class,
          () ->
              new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                  .discoverTableIndexes(mockDataSource, sourceSchemaReference, testTables));
    }
  }

  private static PhysicalPartitionTarget samplePhysicalPartitionTarget() {
    return PhysicalPartitionTarget.builder()
        .setMinPartitionBytes(1024L * 1024L)
        .setTargetPartitionBytes(32L * 1024L * 1024L)
        .setMaxPartitionBytes(256L * 1024L * 1024L)
        .build();
  }

  private static PartitionColumn partitionCol(String colName) {
    return PartitionColumn.builder()
        .setColumnName(colName)
        .setColumnClass(Long.class)
        .setColumnTypeName("BIGINT")
        .build();
  }

  private static TableSplitSpecification primaryKeySpec(
      String tableName, ImmutableList<String> columnNames) {
    ImmutableList<PartitionColumn> columns =
        columnNames.stream()
            .map(MysqlDialectAdapterTest::partitionCol)
            .collect(ImmutableList.toImmutableList());
    return TableSplitSpecification.builder()
        .setTableIdentifier(
            TableIdentifier.builder().setDataSourceId("ds").setTableName(tableName).build())
        .setPartitionColumns(columns)
        .setApproxRowCount(100L)
        .build();
  }

  @Test
  public void testGetReadQuery() {
    String testTable = "testTable";
    TableSplitSpecification spec = primaryKeySpec(testTable, ImmutableList.of("col_1", "col_2"));
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    assertThat(adapter.getReadQuery(spec, null))
        .isEqualTo(
            "select * from testTable WHERE ((? = FALSE) OR (col_1 >= ? AND (col_1 < ? OR (? = TRUE AND col_1 = ?)))) AND ((? = FALSE) OR (col_2 >= ? AND (col_2 < ? OR (? = TRUE AND col_2 = ?))))");

    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(spec.tableIdentifier())
            .setApproxRowCount(100L)
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(
                PhysicalPartitionMetadata.create(
                    PhysicalPartitionTable.builder().setOwner("db").setTableName(testTable).build(),
                    samplePhysicalPartitionTarget()))
            .build();
    assertThrows(
        UnsupportedOperationException.class, () -> adapter.getReadQuery(physicalSpec, null));
  }

  @Test
  public void testGetCountQuery() {
    String testTable = "testTable";
    ImmutableList<String> cols = ImmutableList.of("col_1", "col_2");
    Long timeoutMillis = 42L;
    assertThat(
            new MysqlDialectAdapter(MySqlVersion.DEFAULT)
                .getCountQuery(testTable, cols, timeoutMillis))
        .isEqualTo(
            "select /*+ MAX_EXECUTION_TIME(42) */ COUNT(*) from testTable WHERE ((? = FALSE) OR (col_1 >= ? AND (col_1 < ? OR (? = TRUE AND col_1 = ?)))) AND ((? = FALSE) OR (col_2 >= ? AND (col_2 < ? OR (? = TRUE AND col_2 = ?))))");
  }

  @Test
  public void testGetBoundaryQuery() {
    String testTable = "testTable";
    ImmutableList<String> cols = ImmutableList.of("col_1", "col_2");
    TableSplitSpecification spec = primaryKeySpec(testTable, cols);
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    assertThat(adapter.getBoundaryQuery(spec, partitionCol("col3")).sql())
        .isEqualTo(
            "select MIN(col3),MAX(col3) from testTable WHERE ((? = FALSE) OR (col_1 >= ? AND (col_1 < ? OR (? = TRUE AND col_1 = ?)))) AND ((? = FALSE) OR (col_2 >= ? AND (col_2 < ? OR (? = TRUE AND col_2 = ?))))");

    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(
            PhysicalPartitionTable.builder().setOwner("db").setTableName(testTable).build(),
            samplePhysicalPartitionTarget());
    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(spec.tableIdentifier())
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();
    assertThrows(
        UnsupportedOperationException.class, () -> adapter.getBoundaryQuery(physicalSpec, null));
    assertThrows(IllegalArgumentException.class, () -> adapter.getBoundaryQuery(spec, null));
  }

  @Test
  public void testSetRangeQueryParameters() throws SQLException {
    String testTable = "testTable";
    TableSplitSpecification pkSpec = primaryKeySpec(testTable, ImmutableList.of("col_1"));
    Range pkRange =
        Range.<Long>builder()
            .setTableIdentifier(pkSpec.tableIdentifier())
            .setColName("col_1")
            .setColClass(Long.class)
            .setColumnTypeName("BIGINT")
            .setStart(1L)
            .setEnd(10L)
            .setIsLast(true)
            .setBoundarySplitter(BoundarySplitterFactory.create(Long.class))
            .build();
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);

    adapter.setRangeQueryParameters(pkSpec, pkRange, mockPreparedStatement);

    verify(mockPreparedStatement).setObject(1, true);
    verify(mockPreparedStatement).setObject(2, 1L);
    verify(mockPreparedStatement).setObject(3, 10L);
    verify(mockPreparedStatement).setObject(4, true);
    verify(mockPreparedStatement).setObject(5, 10L);

    PhysicalPartitionMetadata metadata =
        PhysicalPartitionMetadata.create(
            PhysicalPartitionTable.builder().setOwner("db").setTableName(testTable).build(),
            samplePhysicalPartitionTarget());
    TableSplitSpecification physicalSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(pkSpec.tableIdentifier())
            .setPartitionStrategy(PartitionStrategy.PHYSICAL_PARTITION)
            .setPartitionMetadata(metadata)
            .build();
    Range physicalRange = Range.forPhysicalPartition(pkSpec.tableIdentifier(), "A", "B", 0);
    assertThrows(
        UnsupportedOperationException.class,
        () -> adapter.setRangeQueryParameters(physicalSpec, physicalRange, mockPreparedStatement));
  }

  @Test
  public void testGetBoundaryQueryForBitColumn()
      throws SQLException, RetriableSchemaDiscoveryException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    final ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true, false);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(testTable);
    when(mockResultSet.getString(InformationSchemaCols.NAME_COL)).thenReturn("col3");
    when(mockResultSet.getString(InformationSchemaCols.TYPE_COL)).thenReturn("bit");
    when(mockResultSet.wasNull()).thenReturn(true, true, true, true, true, true);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    adapter.discoverTableSchema(
        com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
        SourceSchemaReference.ofJdbc(sourceSchemaReference),
        ImmutableList.of(testTable));

    ImmutableList<String> cols = ImmutableList.of("col_1", "col_2");
    assertThat(
            adapter.getBoundaryQuery(primaryKeySpec(testTable, cols), partitionCol("col3")).sql())
        .isEqualTo(
            "select MIN(col3 + 0),MAX(col3 + 0) from testTable WHERE ((? = FALSE) OR (col_1 >= ? AND (col_1 < ? OR (? = TRUE AND col_1 = ?)))) AND ((? = FALSE) OR (col_2 >= ? AND (col_2 < ? OR (? = TRUE AND col_2 = ?))))");
  }

  @Test
  public void testCheckTimeoutException() {
    MysqlDialectAdapter mysqlDialectAdapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    //  ER_QUERY_INTERRUPTED;
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "70100")))
        .isTrue();
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "dummy", 1317)))
        .isTrue();
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "HY000", 3024)))
        .isTrue();
    //  https://bugs.mysql.com/bug.php?id=96537
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "dummy", 1028)))
        .isTrue();
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "dummy", 10930)))
        .isTrue();
    // Non-Timeout errors
    // ER_SYNTAX_ERROR.
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", "42000", 1149)))
        .isFalse();
    // Null Check.
    assertThat(mysqlDialectAdapter.checkForTimeout(new SQLException("testReason", null, 1149)))
        .isFalse();
  }

  @Test
  public void testExtractBoundaryDuration() throws Exception {
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.getBytes(1))
        .thenReturn("10:11:12.123456".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    java.time.Duration result = adapter.extractBoundaryDuration(mockResultSet, 1);
    assertThat(result)
        .isEqualTo(
            java.time.Duration.ofHours(10).plusMinutes(11).plusSeconds(12).plusNanos(123456000));

    // Test negative durations
    ResultSet mockNegativeResultSet = mock(ResultSet.class);
    when(mockNegativeResultSet.getBytes(1))
        .thenReturn("-838:59:59.000000".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    java.time.Duration negativeResult = adapter.extractBoundaryDuration(mockNegativeResultSet, 1);
    assertThat(negativeResult)
        .isEqualTo(java.time.Duration.ofHours(-838).minusMinutes(59).minusSeconds(59));
  }

  @Test
  public void testGetCollationsOrderQuery() {
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    String dbCharset = "utf8mb4";
    String dbCollation = "utf8mb4_0900_ai_ci";
    boolean padSpace = true; // padSpace doesn't affect the query string in MySQL implementation

    String query = adapter.getCollationsOrderQuery(dbCharset, dbCollation, padSpace);

    assertThat(query).contains("'" + dbCharset + "'");
    assertThat(query).contains("'" + dbCollation + "'");
  }

  @Test
  public void testProcessCollationResultSet() throws SQLException {
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    CollationReference collationReference =
        CollationReference.builder()
            .setDbCharacterSet("utf8mb4")
            .setDbCollation("utf8mb4_0900_ai_ci")
            .setPadSpace(false)
            .build();

    ResultSet mockRs = mock(ResultSet.class);
    when(mockRs.next()).thenReturn(true, true, true, false);

    // Mock returning: "b" (weight 0x02), "a" (weight 0x01), "A" (weight 0x01)
    when(mockRs.getString(CollationOrderRow.CollationsOrderQueryColumns.CHARSET_CHAR_COL))
        .thenReturn("b", "a", "A");
    when(mockRs.getBytes(CollationOrderRow.CollationsOrderQueryColumns.WEIGHT_COL))
        .thenReturn(new byte[] {0x02}, new byte[] {0x01}, new byte[] {0x01});
    when(mockRs.getBoolean(CollationOrderRow.CollationsOrderQueryColumns.IS_EMPTY_COL))
        .thenReturn(false);
    when(mockRs.getBoolean(CollationOrderRow.CollationsOrderQueryColumns.IS_SPACE_COL))
        .thenReturn(false);

    List<CollationOrderRow> result = adapter.processCollationResultSet(mockRs, collationReference);

    // Order should be sorted by rank and then charsetChar: "A" (rank 0), "a" (rank 0), then "b"
    // (rank 1)
    assertThat(result).hasSize(3);

    // First row: "A"
    assertThat(result.get(0).charsetChar()).isEqualTo("A");
    assertThat(result.get(0).codepointRank()).isEqualTo(0L);
    assertThat(result.get(0).equivalentChar())
        .isEqualTo("a"); // "a" is equivalent because it appeared first in ResultSet for this weight

    // Second row: "a"
    assertThat(result.get(1).charsetChar()).isEqualTo("a");
    assertThat(result.get(1).codepointRank()).isEqualTo(0L);
    assertThat(result.get(1).equivalentChar()).isEqualTo("a");

    // Third row: "b"
    assertThat(result.get(2).charsetChar()).isEqualTo("b");
    assertThat(result.get(2).codepointRank()).isEqualTo(1L);
    assertThat(result.get(2).equivalentChar()).isEqualTo("b");
  }

  @Test
  public void testEscapeMySql() {
    assertThat(MysqlDialectAdapter.escapeMySql("binary")).isEqualTo("`binary`");
    assertThat(MysqlDialectAdapter.escapeMySql("`binary`")).isEqualTo("`binary`");
  }

  @Test
  public void testSetDataSourceLoginTimeout() {
    BasicDataSource mockBasicDataSource = mock(BasicDataSource.class);
    when(mockBasicDataSource.getUrl()).thenReturn("jdbc://testIp:3306/testDB");

    long timeoutMs = 1000L;
    new MysqlDialectAdapter(MySqlVersion.DEFAULT)
        .setDataSourceLoginTimeout(mockBasicDataSource, timeoutMs);

    verify(mockBasicDataSource).setMaxWaitMillis(timeoutMs);
    verify(mockBasicDataSource).addConnectionProperty("connectTimeout", "1000");
    verify(mockBasicDataSource).addConnectionProperty("socketTimeout", "1000");
  }

  @Test
  public void testSetDataSourceLoginTimeout_doesNotOverrideExistingUrlParams() {
    BasicDataSource mockBasicDataSource = mock(BasicDataSource.class);
    when(mockBasicDataSource.getUrl())
        .thenReturn("jdbc://testIp:3306/testDB?connectTimeout=2000&socketTimeout=2000");

    long timeoutMs = 1000L;
    new MysqlDialectAdapter(MySqlVersion.DEFAULT)
        .setDataSourceLoginTimeout(mockBasicDataSource, timeoutMs);

    verify(mockBasicDataSource).setMaxWaitMillis(timeoutMs);
    verify(mockBasicDataSource, never()).addConnectionProperty(eq("connectTimeout"), anyString());
    verify(mockBasicDataSource, never()).addConnectionProperty(eq("socketTimeout"), anyString());
  }

  @Test
  public void testDiscoverTableSchema_emptyTableList()
      throws SQLException, RetriableSchemaDiscoveryException {
    JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> result =
        adapter.discoverTableSchema(
            com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
            SourceSchemaReference.ofJdbc(sourceSchemaReference),
            ImmutableList.of());
    assertThat(result).isEmpty();
  }

  @Test
  public void testDiscoverTableIndexes_emptyTableList()
      throws SQLException, RetriableSchemaDiscoveryException {
    JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> result =
        adapter.discoverTableIndexes(
            com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
            SourceSchemaReference.ofJdbc(sourceSchemaReference),
            ImmutableList.of());
    assertThat(result).isEmpty();
  }

  @Test
  public void testDiscoverTableSchema_skipsExtraTables()
      throws SQLException, RetriableSchemaDiscoveryException {
    final String table1 = "table1";
    final String extraTable = "extraTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    final ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true, true, false);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(table1, extraTable);
    when(mockResultSet.getString(InformationSchemaCols.NAME_COL)).thenReturn("col1", "col2");
    when(mockResultSet.getString(InformationSchemaCols.TYPE_COL)).thenReturn("int", "int");
    when(mockResultSet.wasNull()).thenReturn(true, true, true, true, true, true);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    ImmutableMap<String, ImmutableMap<String, SourceColumnType>> result =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableSchema(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                ImmutableList.of(table1));

    assertThat(result).hasSize(1);
    assertThat(result).containsKey(table1);
    assertThat(result).doesNotContainKey(extraTable);
  }

  @Test
  public void testDiscoverTableIndexes_skipsExtraTables()
      throws SQLException, RetriableSchemaDiscoveryException {
    final String table1 = "table1";
    final String extraTable = "extraTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    final ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true, true, false);
    when(mockResultSet.getString("TABLE_NAME")).thenReturn(table1, extraTable);
    when(mockResultSet.getMetaData()).thenReturn(mock(ResultSetMetaData.class));
    when(mockResultSet.getString(InformationSchemaStatsCols.COL_NAME_COL))
        .thenReturn("col1", "col2");
    when(mockResultSet.getString(InformationSchemaStatsCols.INDEX_NAME_COL))
        .thenReturn("pk1", "pk2");
    when(mockResultSet.getBoolean(InformationSchemaStatsCols.NON_UNIQ_COL))
        .thenReturn(false, false);
    when(mockResultSet.getLong(InformationSchemaStatsCols.CARDINALITY_COL)).thenReturn(10L, 20L);
    when(mockResultSet.getLong(InformationSchemaStatsCols.ORDINAL_POS_COL)).thenReturn(1L, 1L);
    when(mockResultSet.getString(InformationSchemaStatsCols.TYPE_COL)).thenReturn("int", "int");
    when(mockResultSet.wasNull()).thenReturn(true, true, true, true, true, true);

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, true);
    when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

    ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> result =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .discoverTableIndexes(
                com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(mockDataSource),
                SourceSchemaReference.ofJdbc(sourceSchemaReference),
                ImmutableList.of(table1));

    assertThat(result).hasSize(1);
    assertThat(result).containsKey(table1);
    assertThat(result).doesNotContainKey(extraTable);
  }

  @Test
  public void testGetPadSpaceString() throws SQLException {
    MysqlDialectAdapter adapter = new MysqlDialectAdapter(MySqlVersion.DEFAULT);
    ResultSet mockRs = mock(ResultSet.class);
    ResultSetMetaData mockMd = mock(ResultSetMetaData.class);
    when(mockRs.getMetaData()).thenReturn(mockMd);

    // Case 1: Column exists, returns value
    when(mockMd.getColumnCount()).thenReturn(1);
    when(mockMd.getColumnName(1)).thenReturn(InformationSchemaStatsCols.PAD_SPACE_COL);
    when(mockRs.getString(InformationSchemaStatsCols.PAD_SPACE_COL)).thenReturn("NO PAD");
    assertThat(adapter.getPadSpaceString(mockRs)).isEqualTo("NO PAD");

    // Case 2: Column exists, returns null
    when(mockRs.getString(InformationSchemaStatsCols.PAD_SPACE_COL)).thenReturn(null);
    assertThat(adapter.getPadSpaceString(mockRs)).isNull();

    // Case 3: Column does not exist, returns PAD SPACE
    when(mockMd.getColumnCount()).thenReturn(0);
    assertThat(adapter.getPadSpaceString(mockRs)).isEqualTo(MysqlDialectAdapter.PAD_SPACE);
  }

  @Test
  public void testResultSetToSourceColumnIndexInfo_padSpace()
      throws SQLException, RetriableSchemaDiscoveryException {
    final String testTable = "testTable";
    final JdbcSchemaReference sourceSchemaReference =
        JdbcSchemaReference.builder().setDbName("testDB").build();

    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(anyString())).thenReturn(mockPreparedStatement);
    mockPadAttributeCheck(mockConnection, true);
    doNothing().when(mockPreparedStatement).setString(1, testTable);

    // We'll run this with different padSpace return values
    String[] padSpaceValues = {null, "PAD SPACE", "NO PAD"};
    Boolean[] expectedPadSpace = {false, true, false};

    for (int i = 0; i < padSpaceValues.length; i++) {
      final ResultSet mockResultSet = mock(ResultSet.class);
      ResultSetMetaData mockMd = mock(ResultSetMetaData.class);
      when(mockResultSet.getMetaData()).thenReturn(mockMd);
      when(mockMd.getColumnCount()).thenReturn(1);
      when(mockMd.getColumnName(1)).thenReturn(InformationSchemaStatsCols.PAD_SPACE_COL);
      when(mockResultSet.getString(InformationSchemaStatsCols.PAD_SPACE_COL))
          .thenReturn(padSpaceValues[i]);

      when(mockResultSet.next()).thenReturn(true, false);
      when(mockResultSet.getString("TABLE_NAME")).thenReturn(testTable);
      when(mockResultSet.getString(InformationSchemaStatsCols.COL_NAME_COL)).thenReturn("col1");
      when(mockResultSet.getString(InformationSchemaStatsCols.INDEX_NAME_COL)).thenReturn("pk");
      when(mockResultSet.getBoolean(InformationSchemaStatsCols.NON_UNIQ_COL)).thenReturn(false);
      when(mockResultSet.getLong(InformationSchemaStatsCols.CARDINALITY_COL)).thenReturn(10L);
      when(mockResultSet.getLong(InformationSchemaStatsCols.ORDINAL_POS_COL)).thenReturn(1L);
      when(mockResultSet.getString(InformationSchemaStatsCols.TYPE_COL)).thenReturn("varchar(10)");
      when(mockResultSet.getInt(InformationSchemaStatsCols.CHAR_MAX_LENGTH_COL)).thenReturn(10);
      when(mockResultSet.getString(InformationSchemaStatsCols.CHARACTER_SET_COL))
          .thenReturn("utf8");
      when(mockResultSet.getString(InformationSchemaStatsCols.COLLATION_COL))
          .thenReturn("utf8_general_ci");
      when(mockResultSet.wasNull())
          .thenReturn(false, true, true); // for charMaxLength, scale, precision

      when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

      ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> result =
          new MysqlDialectAdapter(MySqlVersion.DEFAULT)
              .discoverTableIndexes(
                  com.google.cloud.teleport.v2.reader.io.datasource.DataSource.ofJdbc(
                      mockDataSource),
                  SourceSchemaReference.ofJdbc(sourceSchemaReference),
                  ImmutableList.of(testTable));

      assertThat(result.get(testTable).get(0).collationReference().padSpace())
          .isEqualTo(expectedPadSpace[i]);
    }
  }

  private static ResultSet getMockInfoSchemaRs(String tableName) throws SQLException {
    return new MockRSBuilder(
            MockInformationSchema.builder()
                /* Row of Information Schema Table */
                .withTableName(tableName)
                .withColName("int_col")
                .withDataType("int")
                .withCharMaxLength(null)
                .withNumericPrecision(null)
                .withNumericScale(null)
                /* Row of Information Schema Table */
                .withTableName(tableName)
                .withColName("varbinary_col")
                .withDataType("varbinary(10)")
                .withCharMaxLength(10L)
                .withNumericPrecision(null)
                .withNumericScale(null)
                /* Row of Information Schema Table */
                .withTableName(tableName)
                .withColName("dec_precision_col")
                .withDataType("dec(10)")
                .withCharMaxLength(null)
                .withNumericPrecision(10L)
                .withNumericScale(null)
                /* Row of Information Schema Table. */
                .withTableName(tableName)
                .withColName("dec_precision_scale_col")
                .withDataType("dec")
                .withCharMaxLength(null)
                .withNumericPrecision(10L)
                .withNumericScale(5L)
                /* Test DataType normalizations */
                /* Row of Information Schema Table.*/
                .withTableName(tableName)
                .withColName("tinyint_col")
                .withDataType("Tinyint(1)")
                .withCharMaxLength(null)
                .withNumericPrecision(null)
                .withNumericScale(null)

                /* Row of Information Schema Table.*/
                .withTableName(tableName)
                .withColName("bigint_col")
                .withDataType("BIGINT(20)")
                .withCharMaxLength(null)
                .withNumericPrecision(15L)
                .withNumericScale(null)

                /* Row of Information Schema Table.*/
                .withTableName(tableName)
                .withColName("bigint_unsigned_col")
                .withDataType("BIGINT(20) UNSIGNED")
                .withCharMaxLength(null)
                .withNumericPrecision(10L)
                .withNumericScale(null)

                /* Row of Information Schema Table.*/
                .withTableName(tableName)
                .withColName("int_unsigned_col")
                .withDataType("int(20) UNSIGNED")
                .withCharMaxLength(null)
                .withNumericPrecision(null)
                .withNumericScale(null)
                .withTableName(tableName)
                .withColName("tiny_int_unsigned_col")
                .withDataType("tinyint(20) UNSIGNED")
                .withCharMaxLength(null)
                .withNumericPrecision(null)
                .withNumericScale(null)
                .build())
        .createMock();
  }

  private static ImmutableMap<String, ImmutableMap<String, SourceColumnType>>
      getExpectedColumnMapping(String testTable) {

    return ImmutableMap.of(
        testTable,
        ImmutableMap.<String, SourceColumnType>builder()
            .put("int_col", new SourceColumnType("INTEGER", new Long[] {}, null))
            .put("varbinary_col", new SourceColumnType("VARBINARY", new Long[] {10L}, null))
            .put("dec_precision_col", new SourceColumnType("DECIMAL", new Long[] {10L}, null))
            .put(
                "dec_precision_scale_col",
                new SourceColumnType("DECIMAL", new Long[] {10L, 5L}, null))
            .put("tinyint_col", new SourceColumnType("TINYINT", new Long[] {}, null))
            .put("bigint_col", new SourceColumnType("BIGINT", new Long[] {15L}, null))
            .put(
                "bigint_unsigned_col",
                new SourceColumnType("BIGINT UNSIGNED", new Long[] {10L}, null))
            .put("int_unsigned_col", new SourceColumnType("INTEGER UNSIGNED", new Long[] {}, null))
            .put("tiny_int_unsigned_col", new SourceColumnType("TINYINT", new Long[] {}, null))
            .build());
  }

  private void mockPadAttributeCheck(Connection conn, boolean exists) throws SQLException {
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(conn.prepareStatement(
            org.mockito.ArgumentMatchers.eq(
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'COLLATIONS' AND COLUMN_NAME = 'PAD_ATTRIBUTE'")))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true);
    when(rs.getInt(1)).thenReturn(exists ? 1 : 0);
  }
}

class MockRSBuilder {
  private final MockInformationSchema schema;
  private int rowIndex;
  private Boolean wasNull = null;

  MockRSBuilder(MockInformationSchema schema) {
    this.schema = schema;
    this.rowIndex = -1;
  }

  ResultSet createMock() throws SQLException {
    final var rs = mock(ResultSet.class);

    // mock rs.next()
    doAnswer(
            invocation -> {
              rowIndex = rowIndex + 1;
              wasNull = null;
              return rowIndex < schema.colNames().size();
            })
        .when(rs)
        .next();

    // mock rs.getString("TABLE_NAME");
    doAnswer(
            invocation -> {
              return schema.tableNames().get(rowIndex);
            })
        .when(rs)
        .getString("TABLE_NAME");

    // mock rs.getString("COLUMN_NAME");
    doAnswer(
            invocation -> {
              wasNull = null;
              return schema.colNames().get(rowIndex);
            })
        .when(rs)
        .getString(InformationSchemaCols.NAME_COL);

    // mock rs.getString("COLUMN_TYPE");
    doAnswer(
            invocation -> {
              wasNull = null;
              return schema.dataTypes().get(rowIndex);
            })
        .when(rs)
        .getString(InformationSchemaCols.TYPE_COL);

    // mock rs.getString("CHARACTER_MAXIMUM_LENGTH");
    doAnswer(
            invocation -> {
              wasNull = schema.charMaxLengthWasNulls().get(rowIndex);
              return schema.charMaxLengths().get(rowIndex);
            })
        .when(rs)
        .getLong(InformationSchemaCols.CHAR_MAX_LENGTH_COL);

    doAnswer(
            invocation -> {
              wasNull = schema.numericPrecisionWasNulls().get(rowIndex);
              return schema.numericPrecisions().get(rowIndex);
            })
        .when(rs)
        .getLong(InformationSchemaCols.NUMERIC_PRECISION_COL);

    doAnswer(
            invocation -> {
              wasNull = schema.numericScaleWasNulls().get(rowIndex);
              return schema.numericScales().get(rowIndex);
            })
        .when(rs)
        .getLong(InformationSchemaCols.NUMERIC_SCALE_COL);

    doAnswer(invocation -> wasNull).when(rs).wasNull();
    return rs;
  }
}

@AutoValue
abstract class MockInformationSchema {
  abstract ImmutableList<String> tableNames();

  abstract ImmutableList<String> colNames();

  abstract ImmutableList<String> dataTypes();

  abstract ImmutableList<Long> charMaxLengths();

  abstract ImmutableList<Boolean> charMaxLengthWasNulls();

  abstract ImmutableList<Long> numericPrecisions();

  abstract ImmutableList<Boolean> numericPrecisionWasNulls();

  abstract ImmutableList<Long> numericScales();

  abstract ImmutableList<Boolean> numericScaleWasNulls();

  public static Builder builder() {
    return new AutoValue_MockInformationSchema.Builder();
  }

  @AutoValue.Builder
  abstract static class Builder {

    abstract ImmutableList.Builder<String> tableNamesBuilder();

    abstract ImmutableList.Builder<String> colNamesBuilder();

    abstract ImmutableList.Builder<String> dataTypesBuilder();

    abstract ImmutableList.Builder<Long> charMaxLengthsBuilder();

    abstract ImmutableList.Builder<Boolean> charMaxLengthWasNullsBuilder();

    abstract ImmutableList.Builder<Long> numericPrecisionsBuilder();

    abstract ImmutableList.Builder<Boolean> numericPrecisionWasNullsBuilder();

    abstract ImmutableList.Builder<Long> numericScalesBuilder();

    abstract ImmutableList.Builder<Boolean> numericScaleWasNullsBuilder();

    public Builder withTableName(String tableName) {
      this.tableNamesBuilder().add(tableName);
      return this;
    }

    public Builder withColName(String colName) {
      this.colNamesBuilder().add(colName);
      return this;
    }

    public Builder withDataType(String dataType) {
      this.dataTypesBuilder().add(dataType);
      return this;
    }

    public Builder withCharMaxLength(Long charMaxLength) {
      if (charMaxLength == null) {
        this.charMaxLengthsBuilder().add(0L);
        this.charMaxLengthWasNullsBuilder().add(true);
      } else {
        this.charMaxLengthsBuilder().add(charMaxLength);
        this.charMaxLengthWasNullsBuilder().add(false);
      }
      return this;
    }

    public Builder withNumericPrecision(Long precision) {
      if (precision == null) {
        this.numericPrecisionsBuilder().add(0L);
        this.numericPrecisionWasNullsBuilder().add(true);
      } else {
        this.numericPrecisionsBuilder().add(precision);
        this.numericPrecisionWasNullsBuilder().add(false);
      }
      return this;
    }

    public Builder withNumericScale(Long scale) {
      if (scale == null) {
        this.numericScalesBuilder().add(0L);
        this.numericScaleWasNullsBuilder().add(true);
      } else {
        this.numericScalesBuilder().add(scale);
        this.numericScaleWasNullsBuilder().add(false);
      }
      return this;
    }

    public abstract MockInformationSchema build();
  }
}
