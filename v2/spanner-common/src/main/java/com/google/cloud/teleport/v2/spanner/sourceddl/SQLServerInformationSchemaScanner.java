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
package com.google.cloud.teleport.v2.spanner.sourceddl;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

public class SQLServerInformationSchemaScanner implements SourceSchemaScanner {
  /**
   * Collation and code page of the character columns of the tables of a schema (the default schema
   * of the connection when the schema is {@code NULL}).
   */
  private static final String COLLATIONS_QUERY =
      "SELECT t.name, c.name, c.collation_name,"
          + " CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS INT)"
          + " FROM sys.columns c JOIN sys.tables t ON c.object_id = t.object_id"
          + " WHERE t.schema_id = SCHEMA_ID(COALESCE(?, SCHEMA_NAME()))"
          + " AND c.collation_name IS NOT NULL";

  /** Collation of a character column and its code page. */
  private record ColumnCollation(String collation, @Nullable Integer codePage) {}

  private final Connection connection;
  private final String databaseName;

  public SQLServerInformationSchemaScanner(Connection connection, String databaseName) {
    this.connection = connection;
    this.databaseName = databaseName;
  }

  @Override
  public SourceSchema scan() {
    Map<String, SourceTable> tablesMap = new HashMap<>();
    SourceSchema.Builder builder =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER).databaseName(databaseName);
    try {
      DatabaseMetaData metaData = connection.getMetaData();
      String schemaPattern = connection.getSchema();
      Map<String, Map<String, ColumnCollation>> collations = scanCollations(schemaPattern);

      try (ResultSet rs = metaData.getTables(null, schemaPattern, "%", new String[] {"TABLE"})) {
        while (rs.next()) {
          String tableName = rs.getString("TABLE_NAME");
          SourceTable table =
              scanTable(
                  metaData, schemaPattern, tableName, collations.getOrDefault(tableName, Map.of()));
          tablesMap.put(tableName, table);
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException("Failed to scan SQL Server information schema", e);
    }
    return builder.tables(ImmutableMap.copyOf(tablesMap)).build();
  }

  /**
   * Returns the collation and code page of the character columns of the tables of {@code
   * schemaName}, by table and column name.
   */
  private Map<String, Map<String, ColumnCollation>> scanCollations(String schemaName)
      throws SQLException {
    Map<String, Map<String, ColumnCollation>> collations = new HashMap<>();
    try (PreparedStatement statement = connection.prepareStatement(COLLATIONS_QUERY)) {
      statement.setString(1, schemaName);
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          String tableName = rs.getString(1);
          String columnName = rs.getString(2);
          String collation = rs.getString(3);
          int codePage = rs.getInt(4);
          Integer nullableCodePage = rs.wasNull() ? null : codePage;
          collations
              .computeIfAbsent(tableName, k -> new HashMap<>())
              .put(columnName, new ColumnCollation(collation, nullableCodePage));
        }
      }
    }
    return collations;
  }

  private SourceTable scanTable(
      DatabaseMetaData metaData,
      String schemaPattern,
      String tableName,
      Map<String, ColumnCollation> collations)
      throws SQLException {
    SourceTable.Builder tableBuilder =
        SourceTable.builder(SourceDatabaseType.SQLSERVER).name(tableName).schema(schemaPattern);

    ImmutableList.Builder<String> pksBuilder = ImmutableList.builder();
    Set<String> pkSet = new HashSet<>();
    List<Map.Entry<Integer, String>> pkList = new ArrayList<>();
    try (ResultSet pkResultSet = metaData.getPrimaryKeys(null, schemaPattern, tableName)) {
      while (pkResultSet.next()) {
        String pkCol = pkResultSet.getString("COLUMN_NAME");
        if (pkCol != null) {
          int keySeq = pkResultSet.getInt("KEY_SEQ");
          pkList.add(Map.entry(keySeq, pkCol));
          pkSet.add(pkCol);
        }
      }
    }
    pkList.sort(Map.Entry.comparingByKey());
    for (Map.Entry<Integer, String> entry : pkList) {
      pksBuilder.add(entry.getValue());
    }

    ImmutableList.Builder<SourceColumn> columnsBuilder = ImmutableList.builder();
    try (ResultSet colsRs = metaData.getColumns(null, schemaPattern, tableName, "%")) {
      while (colsRs.next()) {
        String columnName = colsRs.getString("COLUMN_NAME");
        String dataType = colsRs.getString("TYPE_NAME");

        SourceColumn.Builder colBuilder =
            SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                .name(columnName)
                .type(dataType)
                .isNullable("YES".equalsIgnoreCase(colsRs.getString("IS_NULLABLE")))
                .isPrimaryKey(pkSet.contains(columnName));

        boolean isGenerated = "YES".equalsIgnoreCase(colsRs.getString("IS_GENERATEDCOLUMN"));
        colBuilder.isGenerated(isGenerated);
        ColumnCollation collation = collations.get(columnName);
        if (collation != null) {
          colBuilder.collation(collation.collation()).codePage(collation.codePage());
        }
        columnsBuilder.add(colBuilder.build());
      }
    }

    tableBuilder.columns(columnsBuilder.build());
    tableBuilder.primaryKeyColumns(pksBuilder.build());
    return tableBuilder.build();
  }
}
