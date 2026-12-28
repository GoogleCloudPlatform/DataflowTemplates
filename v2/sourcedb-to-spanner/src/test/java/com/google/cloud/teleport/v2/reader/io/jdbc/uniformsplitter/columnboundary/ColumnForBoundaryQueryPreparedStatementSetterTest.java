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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.columnboundary;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundarySplitterFactory;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.MySqlVersion;
import com.google.cloud.teleport.v2.source.postgres.reader.io.jdbc.dialectadapter.postgresql.PostgreSQLDialectAdapter;
import com.google.cloud.teleport.v2.source.postgres.reader.io.jdbc.dialectadapter.postgresql.PostgreSQLDialectAdapter.PostgreSQLVersion;
import com.google.cloud.teleport.v2.source.sqlserver.reader.io.jdbc.dialectadapter.sqlserver.SqlServerDialectAdapter;
import com.google.cloud.teleport.v2.source.sqlserver.reader.io.jdbc.dialectadapter.sqlserver.SqlServerUniqueIdentifier;
import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalTime;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.MockitoJUnitRunner;
import org.postgresql.util.PGobject;

/** Test class for {@link ColumnForBoundaryQueryPreparedStatementSetter}. */
@RunWith(MockitoJUnitRunner.class)
public class ColumnForBoundaryQueryPreparedStatementSetterTest {

  Connection connection;

  @BeforeClass
  public static void beforeClass() {
    // by default, derby uses a lock timeout of 60 seconds. In order to speed up the test
    // and detect the lock faster, we decrease this timeout
    System.setProperty("derby.locks.waitTimeout", "2");
    System.setProperty("derby.stream.error.file", "build/derby.log");
  }

  @Before
  public void initDerby() throws SQLException, ClassNotFoundException {
    // Creating testDB database
    Class.forName("org.apache.derby.jdbc.EmbeddedDriver");
    connection = DriverManager.getConnection("jdbc:derby:memory:TestingDB;create=true");
    createDerbyTable();
  }

  private void createDerbyTable() throws SQLException {
    Statement stmtCreateTable = connection.createStatement();
    String createTableSQL =
        "CREATE TABLE test_table_column_boundary ("
            + "col1 INT,"
            + "col2 INT,"
            + "PRIMARY KEY (col1, col2)"
            + ")";
    stmtCreateTable.executeUpdate(createTableSQL);

    // Insert Data
    String insertSQL = "INSERT INTO test_table_column_boundary (col1, col2) VALUES (?, ?)";
    try (PreparedStatement stmtInsert = connection.prepareStatement(insertSQL)) {
      stmtInsert.setInt(1, 10);
      stmtInsert.setInt(2, 30);
      stmtInsert.addBatch();

      stmtInsert.setInt(1, 14);
      stmtInsert.setInt(2, 140);
      stmtInsert.addBatch();

      stmtInsert.setInt(1, 15);
      stmtInsert.setInt(2, 135);
      stmtInsert.addBatch();

      stmtInsert.setInt(1, 125);
      stmtInsert.setInt(2, 50);
      stmtInsert.addBatch();

      stmtInsert.executeBatch();
    }
  }

  @Test
  public void testSetParameters_withNullParentRange() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("test_table_column_boundary")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();

    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    ColumnForBoundaryQuery initialColumn =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col1")
            .setColumnClass(Integer.class)
            .setParentRange(null) // explicitly null parent range
            .build();

    setter.setParameters(initialColumn, mockStatement);
    verify(mockStatement, times(1)).setObject(1, false);
    verify(mockStatement, times(1)).setObject(2, null);
    verify(mockStatement, times(1)).setObject(3, null);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, null);
  }

  @Test
  public void testSetParameters_withSingleLevelParentRange() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("test_table_column_boundary")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col2")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    Range parentRange =
        Range.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(10)
            .setEnd(20)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build();

    ColumnForBoundaryQuery query =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col2")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    setter.setParameters(query, mockStatement);

    verify(mockStatement, times(1)).setObject(1, true);
    verify(mockStatement, times(1)).setObject(2, 10);
    verify(mockStatement, times(1)).setObject(3, 20);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, 20);
    verify(mockStatement, times(1)).setObject(6, false);
    verify(mockStatement, times(1)).setObject(7, null);
    verify(mockStatement, times(1)).setObject(8, null);
    verify(mockStatement, times(1)).setObject(9, false);
    verify(mockStatement, times(1)).setObject(10, null);
  }

  @Test
  public void testSetParameters_withMultiLevelParentRange() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("test_table_column_boundary")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col2")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col3")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    Range childRange =
        Range.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColName("col2")
            .setColClass(Integer.class)
            .setStart(100)
            .setEnd(200)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build();

    Range parentRange =
        Range.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(10)
            .setEnd(10)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build()
            .withChildRange(childRange, null);

    ColumnForBoundaryQuery query =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col3")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    setter.setParameters(query, mockStatement);

    verify(mockStatement, times(1)).setObject(1, true);
    verify(mockStatement, times(1)).setObject(2, 10);
    verify(mockStatement, times(1)).setObject(3, 10);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, 10);
    verify(mockStatement, times(1)).setObject(6, true);
    verify(mockStatement, times(1)).setObject(7, 100);
    verify(mockStatement, times(1)).setObject(8, 200);
    verify(mockStatement, times(1)).setObject(9, false);
    verify(mockStatement, times(1)).setObject(10, 200);
    verify(mockStatement, times(1)).setObject(11, false);
    verify(mockStatement, times(1)).setObject(12, null);
    verify(mockStatement, times(1)).setObject(13, null);
    verify(mockStatement, times(1)).setObject(14, false);
    verify(mockStatement, times(1)).setObject(15, null);
  }

  @Test
  public void testSetParameters_withSingleLevelParentRange_mockRange() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("testTable")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col2")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    // Directly mock Range and stub only relevant public methods
    Range mockParentRange = mock(Range.class);
    when(mockParentRange.start()).thenReturn(10);
    when(mockParentRange.end()).thenReturn(20);
    when(mockParentRange.isLast()).thenReturn(false);
    when(mockParentRange.childRange()).thenReturn(null);
    when(mockParentRange.colName()).thenReturn("col1");

    ColumnForBoundaryQuery columnWithinRange =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col2")
            .setColumnClass(Integer.class)
            .setParentRange(mockParentRange)
            .build();

    setter.setParameters(columnWithinRange, mockStatement);

    verify(mockStatement, times(1)).setObject(1, true);
    verify(mockStatement, times(1)).setObject(2, 10);
    verify(mockStatement, times(1)).setObject(3, 20);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, 20);

    // Verify padding for the second column
    verify(mockStatement, times(1)).setObject(6, false);
    verify(mockStatement, times(1)).setObject(7, null);
    verify(mockStatement, times(1)).setObject(8, null);
    verify(mockStatement, times(1)).setObject(9, false);
    verify(mockStatement, times(1)).setObject(10, null);
  }

  @Test
  public void testSetParameters_withMultiLevelParentRange_mockRange() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("testTable")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col2")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col3")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    // Directly mock child Range
    Range mockChildRange = mock(Range.class);
    when(mockChildRange.start()).thenReturn(100);
    when(mockChildRange.end()).thenReturn(200);
    when(mockChildRange.isLast()).thenReturn(true);
    when(mockChildRange.childRange()).thenReturn(null);
    when(mockChildRange.colName()).thenReturn("col2");

    // Directly mock parent Range, making its child the mocked child Range
    Range mockParentRange = mock(Range.class);
    when(mockParentRange.start()).thenReturn(10);
    when(mockParentRange.end()).thenReturn(50);
    when(mockParentRange.isLast()).thenReturn(false);
    when(mockParentRange.childRange()).thenReturn(mockChildRange);
    when(mockParentRange.colName()).thenReturn("col1");

    ColumnForBoundaryQuery columnWithinRange =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col3")
            .setColumnClass(Integer.class)
            .setParentRange(mockParentRange)
            .build();

    setter.setParameters(columnWithinRange, mockStatement);

    verify(mockStatement, times(1)).setObject(1, true);
    verify(mockStatement, times(1)).setObject(2, 10);
    verify(mockStatement, times(1)).setObject(3, 50);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, 50);

    verify(mockStatement, times(1)).setObject(6, true);
    verify(mockStatement, times(1)).setObject(7, 100);
    verify(mockStatement, times(1)).setObject(8, 200);
    verify(mockStatement, times(1)).setObject(9, true);
    verify(mockStatement, times(1)).setObject(10, 200);

    // Verify padding for the third column
    verify(mockStatement, times(1)).setObject(11, false);
    verify(mockStatement, times(1)).setObject(12, null);
    verify(mockStatement, times(1)).setObject(13, null);
    verify(mockStatement, times(1)).setObject(14, false);
    verify(mockStatement, times(1)).setObject(15, null);
  }

  @Test
  public void testSetParameters_withDbIntegration() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("test_table_column_boundary")
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(
                TableSplitSpecification.builder()
                    .setTableIdentifier(tableId)
                    .setPartitionColumns(
                        ImmutableList.of(
                            PartitionColumn.builder()
                                .setColumnTypeName("dummy")
                                .setColumnName("col1")
                                .setColumnClass(Integer.class)
                                .build(),
                            PartitionColumn.builder()
                                .setColumnTypeName("dummy")
                                .setColumnName("col2")
                                .setColumnClass(Integer.class)
                                .build()))
                    .setApproxRowCount(1L)
                    .setSplitStagesCount(1L)
                    .setInitialSplitHeight(1L)
                    .build()),
            new MysqlDialectAdapter(MySqlVersion.DEFAULT));
    ColumnForBoundaryQuery initialColumn =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(tableId)
            .setColumnName("col1")
            .setColumnClass(Integer.class)
            .build();

    String boundaryQueryCol1 =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .getBoundaryQuery(
                "test_table_column_boundary", ImmutableList.of("col1", "col2"), "col1");
    try (PreparedStatement boundaryStmtCol1 = connection.prepareStatement(boundaryQueryCol1)) {
      setter.setParameters(initialColumn, boundaryStmtCol1);
      try (ResultSet rs = boundaryStmtCol1.executeQuery()) {
        rs.next();
        assertThat(rs.getInt(1)).isEqualTo(10);
        assertThat(rs.getInt(2)).isEqualTo(125);
      }
    }

    Range parentRange =
        Range.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(tableId)
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(14)
            .setEnd(15)
            .setIsLast(true)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .build();
    ColumnForBoundaryQuery columnWithinRange =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(tableId)
            .setColumnName("col2")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    String boundaryQueryCol2 =
        new MysqlDialectAdapter(MySqlVersion.DEFAULT)
            .getBoundaryQuery(
                "test_table_column_boundary", ImmutableList.of("col1", "col2"), "col2");
    try (PreparedStatement boundaryStmtCol2 = connection.prepareStatement(boundaryQueryCol2)) {
      setter.setParameters(columnWithinRange, boundaryStmtCol2);
      try (ResultSet rs = boundaryStmtCol2.executeQuery()) {
        rs.next();
        assertThat(rs.getInt(1)).isEqualTo(135);
        assertThat(rs.getInt(2)).isEqualTo(140);
      }
    }
  }

  @Test
  public void testSetParameters_withDbIntegration_literalSql() throws Exception {
    TableIdentifier testTableIdentifier =
        TableIdentifier.builder()
            .setDataSourceId("b1a1ec3b-195d-4755-b04b-02bc64dc4458")
            .setTableName("test_table_column_boundary")
            .build();
    TableSplitSpecification tableSplitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(testTableIdentifier)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .build(),
                    PartitionColumn.builder()
                        .setColumnTypeName("dummy")
                        .setColumnName("col2")
                        .setColumnClass(Integer.class)
                        .build()))
            .setApproxRowCount(1L)
            .setSplitStagesCount(1L)
            .setInitialSplitHeight(1L)
            .build();
    ColumnForBoundaryQueryPreparedStatementSetter columnForBoundaryQueryPreparedStatementSetter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(tableSplitSpec), new MysqlDialectAdapter(MySqlVersion.DEFAULT));

    // Test for initial column boundary discovery (no parent range)
    ColumnForBoundaryQuery initialColumn =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col1")
            .setColumnClass(Integer.class)
            .setParentRange(null) // Explicitly set null parent range
            .build();

    // Boundary query for col1 with parameters that are filled with disabled flags for the second
    // column.
    String boundaryQueryCol1 =
        "SELECT MIN(col1), MAX(col1) FROM test_table_column_boundary WHERE ((? = FALSE) OR (col1 >= ? AND (col1 < ? OR (? = TRUE AND col1 = ?)))) AND ((? = FALSE) OR (col2 >= ? AND (col2 < ? OR (? = TRUE AND col2 = ?))))";
    try (PreparedStatement boundaryStmtCol1 = connection.prepareStatement(boundaryQueryCol1)) {
      columnForBoundaryQueryPreparedStatementSetter.setParameters(initialColumn, boundaryStmtCol1);
      try (ResultSet fullBoundaryResultSet = boundaryStmtCol1.executeQuery()) {
        fullBoundaryResultSet.next();
        Pair<Integer, Integer> initialBoundary =
            Pair.of(fullBoundaryResultSet.getInt(1), fullBoundaryResultSet.getInt(2));
        assertThat(initialBoundary).isEqualTo(Pair.of(10, 125));
      }
    }

    // Test for column boundary discovery within a parent range
    Range parentRange =
        Range.<Integer>builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setBoundarySplitter(BoundarySplitterFactory.create(Integer.class))
            .setColName("col1")
            .setColClass(Integer.class)
            .setStart(14)
            .setEnd(15)
            .setIsFirst(true)
            .setIsLast(true)
            .build();

    ColumnForBoundaryQuery columnWithinRange =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(testTableIdentifier)
            .setColumnName("col2")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    // Boundary query for col2 with parent range conditions.
    String boundaryQueryCol2 =
        "SELECT MIN(col2), MAX(col2) FROM test_table_column_boundary WHERE ((? = FALSE) OR (col1 >= ? AND (col1 < ? OR (? = TRUE AND col1 = ?)))) AND ((? = FALSE) OR (col2 >= ? AND (col2 < ? OR (? = TRUE AND col2 = ?))))";
    try (PreparedStatement boundaryStmtCol2 = connection.prepareStatement(boundaryQueryCol2)) {
      columnForBoundaryQueryPreparedStatementSetter.setParameters(
          columnWithinRange, boundaryStmtCol2);
      try (ResultSet columnWithinRangeResultSet = boundaryStmtCol2.executeQuery()) {
        columnWithinRangeResultSet.next();
        Pair<Integer, Integer> columnWithinRangeBoundary =
            Pair.of(columnWithinRangeResultSet.getInt(1), columnWithinRangeResultSet.getInt(2));
        assertThat(columnWithinRangeBoundary).isEqualTo(Pair.of(135, 140));
      }
    }
  }

  @Test
  public void testSetParameters_withUuidColumn() throws Exception {
    byte[] startBytes = new byte[16];
    byte[] endBytes = new byte[16];
    java.util.Arrays.fill(endBytes, (byte) 0xFF);

    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("test_ds")
            .setTableName("test_uuid_table")
            .build();
    PartitionColumn col =
        PartitionColumn.builder()
            .setColumnName("uuid_col")
            .setColumnClass(byte[].class)
            .setColumnTypeName("uuid")
            .build();

    TableSplitSpecification splitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of(col))
            .setApproxRowCount(1000L)
            .build();

    Range parentRange =
        Range.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(tableId)
            .setBoundarySplitter(BoundarySplitterFactory.create(byte[].class))
            .setColName("uuid_col")
            .setColClass(byte[].class)
            .setStart(startBytes)
            .setEnd(endBytes)
            .setCount(1000L)
            .setIsFirst(true)
            .setIsLast(true)
            .build();

    ColumnForBoundaryQuery query =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("dummy")
            .setTableIdentifier(tableId)
            .setColumnName("col2")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    PreparedStatement mockStatement = mock(PreparedStatement.class);
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(splitSpec), new PostgreSQLDialectAdapter(PostgreSQLVersion.DEFAULT));
    setter.setParameters(query, mockStatement);

    verify(mockStatement, times(1)).setObject(2, new java.util.UUID(0L, 0L));
    verify(mockStatement, times(1)).setObject(3, new java.util.UUID(-1L, -1L));
  }

  /**
   * Composite key whose leading column is a SQL Server {@code uniqueidentifier}: the parent range's
   * byte[] boundaries (held in SQL Server comparison order) must be bound as canonical UUID
   * strings, not as raw VARBINARY.
   */
  @Test
  public void testSetParameters_withSqlServerUniqueIdentifierParentColumn() throws Exception {
    // Non-symmetric GUIDs so that any byte-order mistake changes the rendered string.
    String startGuid = "01020304-0506-0708-090a-0b0c0d0e0f10";
    String endGuid = "f1e2d3c4-b5a6-9788-7968-5a4b3c2d1e0f";
    byte[] startBytes = sqlServerSortableBytes(startGuid);
    byte[] endBytes = sqlServerSortableBytes(endGuid);

    TableIdentifier tableId =
        TableIdentifier.builder()
            .setDataSourceId("test_ds")
            .setTableName("test_guid_composite_table")
            .build();
    PartitionColumn guidCol =
        PartitionColumn.builder()
            .setColumnName("guid_col")
            .setColumnClass(byte[].class)
            .setColumnTypeName("uniqueidentifier")
            .build();
    PartitionColumn intCol =
        PartitionColumn.builder()
            .setColumnName("int_col")
            .setColumnClass(Integer.class)
            .setColumnTypeName("int")
            .build();

    TableSplitSpecification splitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of(guidCol, intCol))
            .setApproxRowCount(1000L)
            .build();

    Range parentRange =
        Range.builder()
            .setColumnTypeName("uniqueidentifier")
            .setTableIdentifier(tableId)
            .setBoundarySplitter(BoundarySplitterFactory.create(byte[].class))
            .setColName("guid_col")
            .setColClass(byte[].class)
            .setStart(startBytes)
            .setEnd(endBytes)
            .setCount(1000L)
            .setIsFirst(true)
            .setIsLast(false)
            .build();

    ColumnForBoundaryQuery query =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("int")
            .setTableIdentifier(tableId)
            .setColumnName("int_col")
            .setColumnClass(Integer.class)
            .setParentRange(parentRange)
            .build();

    PreparedStatement mockStatement = mock(PreparedStatement.class);
    ColumnForBoundaryQueryPreparedStatementSetter setter =
        new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(splitSpec), new SqlServerDialectAdapter());
    setter.setParameters(query, mockStatement);

    // Parameters for guid_col: enabled, start, end, isLast, end.
    verify(mockStatement, times(1)).setObject(1, true);
    verify(mockStatement, times(1)).setObject(2, startGuid);
    verify(mockStatement, times(1)).setObject(3, endGuid);
    verify(mockStatement, times(1)).setObject(4, false);
    verify(mockStatement, times(1)).setObject(5, endGuid);
    // Raw bytes must never be bound.
    verify(mockStatement, never()).setObject(anyInt(), eq(startBytes));
    verify(mockStatement, never()).setObject(anyInt(), eq(endBytes));
  }

  /** Mirrors the extraction performed by {@code SqlServerDialectAdapter} for uniqueidentifier. */
  private static byte[] sqlServerSortableBytes(String guid) {
    return SqlServerUniqueIdentifier.toSortableBytes(guid);
  }

  /**
   * Composite key whose leading column is a Postgres {@code time}: a parent range ending at {@link
   * LocalTime#MAX} (the stand-in for 24:00:00) must be bound as a PGobject with "24:00:00".
   */
  @Test
  public void testSetParameters_withPostgresTimeParentColumnAtEndOfDay() throws Exception {
    PGobject end =
        (PGobject)
            boundParentEnd(
                PartitionColumn.builder()
                    .setColumnName("time_col")
                    .setColumnClass(LocalTime.class)
                    .setColumnTypeName("time")
                    .setDatetimePrecision(6)
                    .build(),
                Range.builder()
                    .setBoundarySplitter(BoundarySplitterFactory.create(LocalTime.class))
                    .setColClass(LocalTime.class)
                    .setStart(LocalTime.NOON)
                    .setEnd(LocalTime.MAX));

    assertThat(end.getType()).isEqualTo("time");
    assertThat(end.getValue()).isEqualTo("24:00:00");
  }

  /**
   * Composite key whose leading column is a Postgres {@code bit}: parent range values must be bound
   * as PGobjects of type bit, not as varchar.
   */
  @Test
  public void testSetParameters_withPostgresBitParentColumn() throws Exception {
    PGobject end =
        (PGobject)
            boundParentEnd(
                PartitionColumn.builder()
                    .setColumnName("bit_col")
                    .setColumnClass(String.class)
                    .setColumnTypeName("bit")
                    .build(),
                Range.builder()
                    .setBoundarySplitter(BoundarySplitterFactory.createBitSplitter())
                    .setColClass(String.class)
                    .setStart("0001")
                    .setEnd("1110"));

    assertThat(end.getType()).isEqualTo("bit");
    assertThat(end.getValue()).isEqualTo("1110");
  }

  /**
   * Builds a boundary query on {@code int_col} under a parent range on {@code parentColumn}, binds
   * it with the Postgres adapter, and returns the object bound for the parent range's end
   * (parameters 3 and 5 must match).
   */
  private static Object boundParentEnd(PartitionColumn parentColumn, Range.Builder parentRange)
      throws Exception {
    TableIdentifier tableId =
        TableIdentifier.builder().setDataSourceId("test_ds").setTableName("test_pg_table").build();
    PartitionColumn intCol =
        PartitionColumn.builder()
            .setColumnName("int_col")
            .setColumnClass(Integer.class)
            .setColumnTypeName("int")
            .build();
    TableSplitSpecification splitSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(tableId)
            .setPartitionColumns(ImmutableList.of(parentColumn, intCol))
            .setApproxRowCount(1000L)
            .build();
    ColumnForBoundaryQuery query =
        ColumnForBoundaryQuery.builder()
            .setColumnTypeName("int")
            .setTableIdentifier(tableId)
            .setColumnName("int_col")
            .setColumnClass(Integer.class)
            .setParentRange(
                parentRange
                    .setTableIdentifier(tableId)
                    .setColName(parentColumn.columnName())
                    .setColumnTypeName(parentColumn.columnTypeName())
                    .setIsFirst(true)
                    .setIsLast(false)
                    .build())
            .build();
    PreparedStatement mockStatement = mock(PreparedStatement.class);

    new ColumnForBoundaryQueryPreparedStatementSetter(
            ImmutableList.of(splitSpec), new PostgreSQLDialectAdapter(PostgreSQLVersion.DEFAULT))
        .setParameters(query, mockStatement);

    ArgumentCaptor<Object> end = ArgumentCaptor.forClass(Object.class);
    ArgumentCaptor<Object> endAgain = ArgumentCaptor.forClass(Object.class);
    verify(mockStatement).setObject(eq(3), end.capture());
    verify(mockStatement).setObject(eq(5), endAgain.capture());
    assertThat(end.getValue()).isInstanceOf(PGobject.class);
    assertThat(endAgain.getValue()).isEqualTo(end.getValue());
    return end.getValue();
  }

  @After
  public void exitDerby() throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.executeUpdate("drop table test_table_column_boundary");
    }
    connection.close();
  }
}
