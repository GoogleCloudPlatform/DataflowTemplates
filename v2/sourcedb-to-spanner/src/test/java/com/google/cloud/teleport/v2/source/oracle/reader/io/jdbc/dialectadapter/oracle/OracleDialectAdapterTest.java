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
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo.IndexType;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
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
    when(mockDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.getMetaData()).thenReturn(mockMetaData);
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
}
