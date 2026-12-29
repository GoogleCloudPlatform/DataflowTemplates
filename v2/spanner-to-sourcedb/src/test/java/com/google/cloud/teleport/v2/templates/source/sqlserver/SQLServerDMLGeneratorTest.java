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
package com.google.cloud.teleport.v2.templates.source.sqlserver;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SessionBasedMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceDatabaseType;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceSchema;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.templates.dbutils.dml.ColumnBinding;
import com.google.cloud.teleport.v2.templates.dbutils.dml.PreparedStatementValue;
import com.google.cloud.teleport.v2.templates.exceptions.InvalidDMLGenerationException;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorRequest;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.google.cloud.teleport.v2.templates.utils.SchemaUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import org.json.JSONObject;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class SQLServerDMLGeneratorTest {

  private static final String ALL_MATCH_SESSION = "src/test/resources/allMatchSession.json";

  private static final PreparedStatementValue VARCHAR_NULL =
      PreparedStatementValue.nullValue(Types.VARCHAR);

  private static DMLGeneratorResponse generate(
      String sessionFile,
      String modType,
      String tableName,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      Map<String, Object> customResponse) {
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);
    return new SQLServerDMLGenerator()
        .getDMLStatement(
            new DMLGeneratorRequest.Builder(
                    modType, tableName, newValuesJson, keyValuesJson, "+00:00")
                .setSchemaMapper(schemaMapper)
                .setDdl(ddl)
                .setSourceSchema(sourceSchema)
                .setCustomTransformationResponse(customResponse)
                .build());
  }

  private static SourceColumn sourceColumn(String name, String type) {
    return SourceColumn.builder(SourceDatabaseType.SQLSERVER).name(name).type(type).build();
  }

  private static ColumnBinding binding(PreparedStatementValue value) {
    return ColumnBinding.of(value);
  }

  @Test
  public void testUpsertBasicTable() {
    DMLGeneratorResponse response =
        generate(
            ALL_MATCH_SESSION,
            "INSERT",
            "Singers",
            new JSONObject("{\"FirstName\":\"John\",\"LastName\":\"Doe\"}"),
            new JSONObject("{\"SingerId\":\"999\"}"),
            null);

    assertEquals(
        "MERGE INTO [Singers] WITH (HOLDLOCK, UPDLOCK) AS target USING (SELECT ? AS [SingerId],"
            + " ? AS [FirstName], ? AS [LastName]) AS source ON (target.[SingerId] ="
            + " source.[SingerId]) WHEN MATCHED THEN UPDATE SET target.[FirstName] ="
            + " source.[FirstName], target.[LastName] = source.[LastName] WHEN NOT MATCHED THEN"
            + " INSERT ([SingerId], [FirstName], [LastName]) VALUES (source.[SingerId],"
            + " source.[FirstName], source.[LastName]);",
        response.getDmlStatement());
    // Each value is bound once.
    assertEquals(
        List.of(
            PreparedStatementValue.ofLong(999L),
            PreparedStatementValue.ofString("John"),
            PreparedStatementValue.ofString("Doe")),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testDeleteBasicTable() {
    DMLGeneratorResponse response =
        generate(
            ALL_MATCH_SESSION,
            "DELETE",
            "Singers",
            new JSONObject("{}"),
            new JSONObject("{\"SingerId\":\"999\"}"),
            null);

    assertEquals("DELETE FROM [Singers] WHERE [SingerId] = ?", response.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofLong(999L)), response.getPreparedStatementParameters());
  }

  @Test
  public void testDeleteMultiplePKColumns() {
    DMLGeneratorResponse response =
        generate(
            "src/test/resources/MultiColmPKSession.json",
            "DELETE",
            "Singers",
            new JSONObject("{\"LastName\":null}"),
            new JSONObject("{\"SingerId\":\"999\",\"FirstName\":\"John\"}"),
            null);

    assertEquals(
        "DELETE FROM [Singers] WHERE [SingerId] = ? AND [FirstName] = ?",
        response.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofLong(999L), PreparedStatementValue.ofString("John")),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testValuesAreNeverPartOfTheSql() {
    String injection = "x'); DROP TABLE [Singers]; --";
    DMLGeneratorResponse response =
        generate(
            ALL_MATCH_SESSION,
            "UPDATE",
            "Singers",
            new JSONObject().put("FirstName", injection).put("LastName", "O'Connor\0"),
            new JSONObject("{\"SingerId\":\"1; DROP TABLE x\"}"),
            null);

    String sql = response.getDmlStatement();
    assertFalse(sql.contains("DROP"));
    assertFalse(sql.contains("Connor"));
    assertEquals(
        List.of(
            PreparedStatementValue.ofString("1; DROP TABLE x"),
            PreparedStatementValue.ofString(injection),
            // NUL characters are removed, quotes are kept as data.
            PreparedStatementValue.ofString("O'Connor")),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testCustomTransformationValuesAreBoundAsReturned() {
    Map<String, Object> customResponse = new HashMap<>();
    customResponse.put("FirstName", "'CustomJohn'");
    customResponse.put("LastName", null);
    customResponse.put("SingerId", 7L);

    DMLGeneratorResponse response =
        generate(
            ALL_MATCH_SESSION,
            "UPDATE",
            "Singers",
            new JSONObject("{\"FirstName\":\"John\",\"LastName\":\"Doe\"}"),
            new JSONObject("{\"SingerId\":\"999\"}"),
            customResponse);

    assertFalse(response.getDmlStatement().contains("CustomJohn"));
    assertEquals(
        List.of(
            PreparedStatementValue.ofLong(7L),
            // Quotes returned by the custom transformation are data, not SQL.
            PreparedStatementValue.ofString("'CustomJohn'"),
            VARCHAR_NULL),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testCustomValueBinding() {
    SourceColumn nvarcharCol = sourceColumn("c", "nvarchar");
    SourceColumn varcharCol = sourceColumn("c", "varchar");
    SourceColumn varbinaryCol = sourceColumn("c", "varbinary");
    SourceColumn bitCol = sourceColumn("c", "bit");

    assertEquals(
        binding(PreparedStatementValue.ofNString("名前")),
        SQLServerDMLGenerator.getCustomValueBinding(nvarcharCol, "名前"));
    assertEquals(
        binding(PreparedStatementValue.ofString("abc")),
        SQLServerDMLGenerator.getCustomValueBinding(varcharCol, "abc"));
    byte[] bytes = {1, 2, 3};
    assertEquals(
        binding(PreparedStatementValue.ofBytes(bytes)),
        SQLServerDMLGenerator.getCustomValueBinding(varbinaryCol, bytes));
    assertEquals(
        binding(PreparedStatementValue.ofBoolean(true)),
        SQLServerDMLGenerator.getCustomValueBinding(bitCol, true));
    assertEquals(
        binding(PreparedStatementValue.ofLong(5L)),
        SQLServerDMLGenerator.getCustomValueBinding(varcharCol, 5));
    // Nulls are typed by the column type.
    assertEquals(
        binding(PreparedStatementValue.nullValue(Types.VARBINARY)),
        SQLServerDMLGenerator.getCustomValueBinding(varbinaryCol, null));
    assertEquals(
        binding(PreparedStatementValue.ofNString(null)),
        SQLServerDMLGenerator.getCustomValueBinding(nvarcharCol, JSONObject.NULL));
    assertEquals(
        binding(PreparedStatementValue.nullValue(Types.BOOLEAN)),
        SQLServerDMLGenerator.getCustomValueBinding(bitCol, null));
    assertEquals(
        binding(VARCHAR_NULL), SQLServerDMLGenerator.getCustomValueBinding(varcharCol, null));
  }

  @Test
  public void testCustomStringForBinaryColumnIsHexText() {
    byte[] expected = {(byte) 0xAB, (byte) 0xCD};
    for (String type : List.of("binary", "varbinary", "image")) {
      for (String hex : List.of("ABCD", "0xabcd", "0XABCD")) {
        assertEquals(
            binding(PreparedStatementValue.ofBytes(expected)),
            SQLServerDMLGenerator.getCustomValueBinding(sourceColumn("c", type), hex));
      }
    }
    assertEquals(
        binding(PreparedStatementValue.ofBytes(new byte[0])),
        SQLServerDMLGenerator.getCustomValueBinding(sourceColumn("c", "varbinary"), ""));
    assertEquals(
        binding(PreparedStatementValue.ofBytes(new byte[] {(byte) 0x0A, (byte) 0xBC})),
        SQLServerDMLGenerator.getCustomValueBinding(sourceColumn("c", "varbinary"), "0xABC"));
    InvalidDMLGenerationException e =
        assertThrows(
            InvalidDMLGenerationException.class,
            () ->
                SQLServerDMLGenerator.getCustomValueBinding(
                    sourceColumn("photo", "varbinary"), "not hex"));
    assertTrue(e.getMessage().contains("returns byte[] or hexadecimal text for column photo"));
    // Other column types keep the string.
    assertEquals(
        binding(PreparedStatementValue.ofString("ABCD")),
        SQLServerDMLGenerator.getCustomValueBinding(sourceColumn("c", "varchar"), "ABCD"));
  }

  @Test
  public void testNullColumnBinding() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("s")
            .string()
            .max()
            .endColumn()
            .column("ts")
            .timestamp()
            .endColumn()
            .column("pg_ts")
            .pgTimestamptz()
            .endColumn()
            .column("b")
            .bytes()
            .max()
            .endColumn()
            .endTable()
            .build();
    Column s = ddl.table("T").column("s");
    Column ts = ddl.table("T").column("ts");
    Column pgTs = ddl.table("T").column("pg_ts");
    Column b = ddl.table("T").column("b");

    // Same parameter type as the non-null values of the column.
    Map<String, PreparedStatementValue> expected =
        Map.ofEntries(
            Map.entry("binary", PreparedStatementValue.nullValue(Types.VARBINARY)),
            Map.entry("IMAGE", PreparedStatementValue.nullValue(Types.VARBINARY)),
            Map.entry("nchar", PreparedStatementValue.ofNString(null)),
            Map.entry("nvarchar", PreparedStatementValue.ofNString(null)),
            Map.entry("tinyint", PreparedStatementValue.nullValue(Types.BIGINT)),
            Map.entry("smallint", PreparedStatementValue.nullValue(Types.BIGINT)),
            Map.entry("int", PreparedStatementValue.nullValue(Types.BIGINT)),
            Map.entry("bigint", PreparedStatementValue.nullValue(Types.BIGINT)),
            Map.entry("bit", PreparedStatementValue.nullValue(Types.BOOLEAN)),
            Map.entry("float", PreparedStatementValue.nullValue(Types.DOUBLE)),
            Map.entry("real", PreparedStatementValue.nullValue(Types.DOUBLE)),
            Map.entry("decimal", PreparedStatementValue.nullValue(Types.DECIMAL)),
            Map.entry("numeric", PreparedStatementValue.nullValue(Types.DECIMAL)),
            Map.entry("money", PreparedStatementValue.nullValue(Types.DECIMAL)),
            Map.entry("smallmoney", PreparedStatementValue.nullValue(Types.DECIMAL)),
            Map.entry("varchar", VARCHAR_NULL),
            Map.entry("datetime2", VARCHAR_NULL),
            Map.entry("date", VARCHAR_NULL),
            Map.entry("uniqueidentifier", VARCHAR_NULL),
            Map.entry("geography", VARCHAR_NULL));
    for (Map.Entry<String, PreparedStatementValue> entry : expected.entrySet()) {
      assertEquals(
          entry.getKey(),
          binding(entry.getValue()),
          SQLServerDMLGenerator.getNullColumnBinding(
              s, sourceColumn("c", entry.getKey()), "+05:30"));
      // Custom transformation NULLs are typed by the column only.
      assertEquals(
          entry.getKey(),
          binding(entry.getValue()),
          SQLServerDMLGenerator.getCustomValueBinding(sourceColumn("c", entry.getKey()), null));
    }

    // Timestamps converted to the source timezone keep the SQL text of non-null values.
    assertEquals(
        ColumnBinding.of(
            "CAST(SWITCHOFFSET(?, ?) AS DATETIME2)",
            ImmutableList.of(VARCHAR_NULL, PreparedStatementValue.ofString("+05:30"))),
        SQLServerDMLGenerator.getNullColumnBinding(ts, sourceColumn("c", "datetime2"), "+05:30"));
    assertEquals(
        ColumnBinding.of(
            "CAST(SWITCHOFFSET(?, ?) AS DATETIMEOFFSET)",
            ImmutableList.of(VARCHAR_NULL, PreparedStatementValue.ofString("-08:00"))),
        SQLServerDMLGenerator.getNullColumnBinding(
            pgTs, sourceColumn("c", "datetimeoffset"), "-08:00"));
    assertEquals(
        binding(VARCHAR_NULL),
        SQLServerDMLGenerator.getNullColumnBinding(ts, sourceColumn("c", "datetime2"), ""));

    // Spanner BYTES values cast to text / uniqueidentifier keep the cast.
    PreparedStatementValue nullBytes = PreparedStatementValue.nullValue(Types.VARBINARY);
    assertEquals(
        ColumnBinding.of(SQLServerDMLGenerator.VARCHAR_FROM_BYTES, ImmutableList.of(nullBytes)),
        SQLServerDMLGenerator.getNullColumnBinding(b, sourceColumn("c", "varchar"), "+05:30"));
    assertEquals(
        ColumnBinding.of(SQLServerDMLGenerator.NVARCHAR_FROM_BYTES, ImmutableList.of(nullBytes)),
        SQLServerDMLGenerator.getNullColumnBinding(b, sourceColumn("c", "nvarchar"), "+05:30"));
    assertEquals(
        ColumnBinding.of(
            SQLServerDMLGenerator.UNIQUEIDENTIFIER_FROM_BYTES, ImmutableList.of(nullBytes)),
        SQLServerDMLGenerator.getNullColumnBinding(
            b, sourceColumn("c", "uniqueidentifier"), "+05:30"));
    assertEquals(
        binding(PreparedStatementValue.nullValue(Types.BOOLEAN)),
        SQLServerDMLGenerator.getNullColumnBinding(b, sourceColumn("c", "bit"), "+05:30"));
    assertEquals(
        binding(nullBytes),
        SQLServerDMLGenerator.getNullColumnBinding(b, sourceColumn("c", "int"), "+05:30"));
  }

  @Test
  public void testNullTimestampWithOffsetInStatements() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("id")
            .int64()
            .endColumn()
            .column("ts")
            .timestamp()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    Table table = ddl.table("T");
    ColumnBinding nullTs =
        SQLServerDMLGenerator.getNullColumnBinding(
            table.column("ts"), sourceColumn("ts", "datetime2"), "+05:30");
    Map<String, ColumnBinding> bindings = new LinkedHashMap<>();
    bindings.put("id", binding(PreparedStatementValue.ofLong(1L)));
    bindings.put("ts", nullTs);

    DMLGeneratorResponse upsert =
        SQLServerDMLGenerator.getUpsertStatement("T", bindings, Set.of("id"), Set.of("id"));
    assertEquals(
        "MERGE INTO [T] WITH (HOLDLOCK, UPDLOCK) AS target USING (SELECT ? AS [id],"
            + " CAST(SWITCHOFFSET(?, ?) AS DATETIME2) AS [ts]) AS source ON (target.[id] ="
            + " source.[id]) WHEN MATCHED THEN UPDATE SET target.[ts] = source.[ts] WHEN NOT"
            + " MATCHED THEN INSERT ([id], [ts]) VALUES (source.[id], source.[ts]);",
        upsert.getDmlStatement());
    assertEquals(
        List.of(
            PreparedStatementValue.ofLong(1L),
            VARCHAR_NULL,
            PreparedStatementValue.ofString("+05:30")),
        upsert.getPreparedStatementParameters());

    // A NULL key with the cast is still compared with IS NULL, without parameters.
    DMLGeneratorResponse delete =
        SQLServerDMLGenerator.getDeleteStatement("T", Map.of("ts", nullTs));
    assertEquals("DELETE FROM [T] WHERE [ts] IS NULL", delete.getDmlStatement());
    assertTrue(delete.getPreparedStatementParameters().isEmpty());
  }

  @Test
  public void testQuoteIdentifier() {
    assertEquals("[Users]", SQLServerDMLGenerator.quoteIdentifier("Users"));
    assertEquals("[col]]name]", SQLServerDMLGenerator.quoteIdentifier("col]name"));
    assertEquals("[a]]b]]c]", SQLServerDMLGenerator.quoteIdentifier("a]b]c"));
    assertEquals("", SQLServerDMLGenerator.quoteIdentifier(null));
  }

  @Test
  public void testUpsertStatementWithSpecialIdentifierCharacters() {
    Map<String, ColumnBinding> allColumns = new LinkedHashMap<>();
    allColumns.put("col]1", binding(PreparedStatementValue.ofString("val1")));
    allColumns.put("col2", binding(PreparedStatementValue.ofString("val2")));

    DMLGeneratorResponse response =
        SQLServerDMLGenerator.getUpsertStatement(
            "my]table", allColumns, Set.of("col]1"), Set.of("col]1"));

    assertEquals(
        "MERGE INTO [my]]table] WITH (HOLDLOCK, UPDLOCK) AS target USING (SELECT ? AS [col]]1], ?"
            + " AS [col2]) AS source ON (target.[col]]1] = source.[col]]1]) WHEN MATCHED THEN"
            + " UPDATE SET target.[col2] = source.[col2] WHEN NOT MATCHED THEN INSERT ([col]]1],"
            + " [col2]) VALUES (source.[col]]1], source.[col2]);",
        response.getDmlStatement());
  }

  @Test
  public void testUpsertWithOnlyPrimaryKeyColumnsHasNoUpdate() {
    Map<String, ColumnBinding> allColumns =
        ImmutableMap.of("id", binding(PreparedStatementValue.ofLong(1L)));

    String sql =
        SQLServerDMLGenerator.getUpsertStatement("t", allColumns, Set.of("id"), Set.of("id"))
            .getDmlStatement();

    assertFalse(sql.contains("WHEN MATCHED"));
    assertTrue(sql.endsWith("WHEN NOT MATCHED THEN INSERT ([id]) VALUES (source.[id]);"));
    assertThrows(
        InvalidDMLGenerationException.class,
        () -> SQLServerDMLGenerator.getUpsertStatement("t", Map.of(), Set.of(), Set.of()));
  }

  @Test
  public void testUpsertStatementWithIdentityColumn() {
    Map<String, ColumnBinding> allColumns = new LinkedHashMap<>();
    allColumns.put("id", binding(PreparedStatementValue.ofLong(10L)));
    allColumns.put("v", binding(PreparedStatementValue.ofString("first")));
    DMLGeneratorResponse merge =
        SQLServerDMLGenerator.getUpsertStatement("items", allColumns, Set.of("id"), Set.of("id"));

    DMLGeneratorResponse response =
        SQLServerDMLGenerator.getUpsertStatement(
            "items", allColumns, Set.of("id"), Set.of("id"), Set.of("id"));

    // The MERGE writes the identity column, so IDENTITY_INSERT is turned on around it and turned
    // off again whether or not the MERGE fails.
    assertEquals(
        "SET NOCOUNT ON; SET IDENTITY_INSERT [items] ON; BEGIN TRY "
            + merge.getDmlStatement()
            + " END TRY BEGIN CATCH SET IDENTITY_INSERT [items] OFF; SET NOCOUNT OFF; THROW;"
            + " END CATCH; SET IDENTITY_INSERT [items] OFF; SET NOCOUNT OFF;",
        response.getDmlStatement());
    assertEquals(merge.getPreparedStatementParameters(), response.getPreparedStatementParameters());
  }

  @Test
  public void testUpsertStatementWithNonKeyIdentityColumn() {
    Map<String, ColumnBinding> allColumns = new LinkedHashMap<>();
    allColumns.put("id", binding(PreparedStatementValue.ofLong(1L)));
    allColumns.put("seq", binding(PreparedStatementValue.ofLong(7L)));

    String sql =
        SQLServerDMLGenerator.getUpsertStatement(
                "my]table", allColumns, Set.of("id"), Set.of("id"), Set.of("seq"))
            .getDmlStatement();

    // A non-key identity column is inserted but never updated: SQL Server rejects an UPDATE of
    // an identity column with error 8102, even with IDENTITY_INSERT ON.
    assertEquals(
        "SET NOCOUNT ON; SET IDENTITY_INSERT [my]]table] ON; BEGIN TRY MERGE INTO [my]]table] WITH"
            + " (HOLDLOCK, UPDLOCK) AS target USING (SELECT ? AS [id], ? AS [seq]) AS source ON"
            + " (target.[id] = source.[id]) WHEN NOT MATCHED THEN INSERT ([id], [seq]) VALUES"
            + " (source.[id], source.[seq]); END TRY BEGIN CATCH SET IDENTITY_INSERT [my]]table]"
            + " OFF; SET NOCOUNT OFF; THROW; END CATCH; SET IDENTITY_INSERT [my]]table] OFF; SET"
            + " NOCOUNT OFF;",
        sql);
  }

  @Test
  public void testUpsertStatementWithIdentityColumnNotWritten() {
    // IDENTITY_INSERT ON with the identity column missing from the INSERT list fails with error
    // 545, so the MERGE is left unchanged when the identity column is not written.
    Map<String, ColumnBinding> allColumns = new LinkedHashMap<>();
    allColumns.put("code", binding(PreparedStatementValue.ofString("a")));
    allColumns.put("v", binding(PreparedStatementValue.ofString("b")));

    String sql =
        SQLServerDMLGenerator.getUpsertStatement(
                "items", allColumns, Set.of("code"), Set.of("code"), Set.of("id"))
            .getDmlStatement();

    assertEquals(
        SQLServerDMLGenerator.getUpsertStatement(
                "items", allColumns, Set.of("code"), Set.of("code"))
            .getDmlStatement(),
        sql);
    assertTrue(sql.startsWith("MERGE INTO [items]"));
  }

  @Test
  public void testDeleteStatementWithSpecialIdentifierCharacters() {
    DMLGeneratorResponse response =
        SQLServerDMLGenerator.getDeleteStatement(
            "my]table", ImmutableMap.of("col]1", binding(PreparedStatementValue.ofString("v"))));

    assertEquals("DELETE FROM [my]]table] WHERE [col]]1] = ?", response.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofString("v")), response.getPreparedStatementParameters());
  }

  @Test
  public void testParameterLimit() {
    Map<String, ColumnBinding> atLimit = new LinkedHashMap<>();
    for (int i = 0; i < SQLServerDMLGenerator.MAX_PARAMETERS; i++) {
      atLimit.put("c" + i, binding(PreparedStatementValue.ofLong((long) i)));
    }
    assertEquals(
        SQLServerDMLGenerator.MAX_PARAMETERS,
        SQLServerDMLGenerator.getUpsertStatement("t", atLimit, Set.of("c0"), Set.of("c0"))
            .getPreparedStatementParameters()
            .size());

    Map<String, ColumnBinding> overLimit = new LinkedHashMap<>(atLimit);
    overLimit.put("extra", binding(PreparedStatementValue.ofLong(0L)));
    InvalidDMLGenerationException e =
        assertThrows(
            InvalidDMLGenerationException.class,
            () ->
                SQLServerDMLGenerator.getUpsertStatement(
                    "t", overLimit, Set.of("c0"), Set.of("c0")));
    assertTrue(e.getMessage().contains("2099 parameters"));
  }

  @Test
  public void testNullDmlGeneratorRequestThrowsException() {
    SQLServerDMLGenerator generator = new SQLServerDMLGenerator();
    assertThrows(InvalidDMLGenerationException.class, () -> generator.getDMLStatement(null));
  }

  @Test
  public void testMissingTableThrowsException() {
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generate(
                ALL_MATCH_SESSION,
                "INSERT",
                "NonExistentTable",
                new JSONObject("{}"),
                new JSONObject("{}"),
                null));
  }

  @Test
  public void testUnsupportedModTypeThrowsException() {
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generate(
                ALL_MATCH_SESSION,
                "DROP",
                "Singers",
                new JSONObject("{\"FirstName\":\"John\"}"),
                new JSONObject("{\"SingerId\":\"999\"}"),
                null));
  }

  @Test
  public void testTextColumnBindings() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("s")
            .string()
            .max()
            .endColumn()
            .column("json_col")
            .type(Type.json())
            .endColumn()
            .column("pg_jsonb_col")
            .type(Type.pgJsonb())
            .endColumn()
            .column("vec_col")
            .type(Type.array(Type.float64()))
            .endColumn()
            .column("pg_vec_col")
            .type(Type.pgArray(Type.pgFloat8()))
            .endColumn()
            .column("arr_col")
            .type(Type.array(Type.string()))
            .endColumn()
            .endTable()
            .build();
    Table table = ddl.table("T");
    String jsonVal = "{\"key\":\"value\",\"num\":123}";
    JSONObject values =
        new JSONObject()
            .put("s", "Zürich 名前")
            .put("json_col", jsonVal)
            .put("pg_jsonb_col", jsonVal)
            .put("vec_col", new org.json.JSONArray("[1.5,2.5,3.5]"))
            .put("pg_vec_col", new org.json.JSONArray("[1.5,2.5,3.5]"))
            .put("arr_col", "raw_str");

    // National character types are bound as national strings, the others as varchar strings.
    for (String type : List.of("nvarchar", "nchar", "ntext", "NVARCHAR")) {
      assertEquals(
          binding(PreparedStatementValue.ofNString("Zürich 名前")),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("s"), sourceColumn("s", type), values, "+00:00"));
    }
    // Non-ASCII text for character columns of unknown collation is sent as Unicode (see
    // testGetStringBinding), sysname is nvarchar.
    for (String type : List.of("varchar", "char", "text", "sysname")) {
      assertEquals(
          binding(PreparedStatementValue.ofNString("Zürich 名前")),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("s"), sourceColumn("s", type), values, "+00:00"));
    }
    for (String type : List.of("date", "time", "uniqueidentifier")) {
      assertEquals(
          binding(PreparedStatementValue.ofString("Zürich 名前")),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("s"), sourceColumn("s", type), values, "+00:00"));
    }
    // Non-ASCII XML is sent as UTF-8 bytes, json as Unicode (see testGetStringBinding).
    assertEquals(
        ColumnBinding.of(
            SQLServerDMLGenerator.XML_FROM_BYTES,
            ImmutableList.of(
                PreparedStatementValue.ofBytes("Zürich 名前".getBytes(StandardCharsets.UTF_8)))),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("s"), sourceColumn("s", "xml"), values, "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofNString("Zürich 名前")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("s"), sourceColumn("s", "json"), values, "+00:00"));
    // JSON and vector columns.
    for (String col : List.of("json_col", "pg_jsonb_col")) {
      assertEquals(
          binding(PreparedStatementValue.ofString(jsonVal)),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column(col), sourceColumn(col, "json"), values, "+00:00"));
    }
    for (String col : List.of("vec_col", "pg_vec_col")) {
      assertEquals(
          binding(PreparedStatementValue.ofString("[1.5,2.5,3.5]")),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column(col), sourceColumn(col, "vector"), values, "+00:00"));
    }
    // A string array value that is not a JSON array is written as is.
    assertEquals(
        binding(PreparedStatementValue.ofString("raw_str")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("arr_col"), sourceColumn("arr_col", "varchar"), values, "+00:00"));
    // The text "null" is a value, not NULL.
    assertEquals(
        binding(PreparedStatementValue.ofString("null")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("s"),
            sourceColumn("s", "varchar"),
            new JSONObject().put("s", "null"),
            "+00:00"));
  }

  @Test
  public void testDateTimeBindings() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("ts")
            .timestamp()
            .endColumn()
            .column("pg_ts")
            .pgTimestamptz()
            .endColumn()
            .column("s")
            .string()
            .max()
            .endColumn()
            .endTable()
            .build();
    Table table = ddl.table("T");
    JSONObject values =
        new JSONObject()
            .put("ts", "2026-01-01T00:00:00Z")
            .put("pg_ts", "2026-01-01T00:00:00Z")
            .put("s", "2026-01-01 10:00:00");

    assertEquals(
        ColumnBinding.of(
            "CAST(SWITCHOFFSET(?, ?) AS DATETIMEOFFSET)",
            ImmutableList.of(
                PreparedStatementValue.ofString("2026-01-01T00:00:00Z"),
                PreparedStatementValue.ofString("+05:30"))),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("ts"), sourceColumn("ts", "datetimeoffset"), values, "+05:30"));
    for (String type : List.of("datetime2", "datetime", "smalldatetime")) {
      assertEquals(
          ColumnBinding.of(
              "CAST(SWITCHOFFSET(?, ?) AS " + type.toUpperCase() + ")",
              ImmutableList.of(
                  PreparedStatementValue.ofString("2026-01-01T00:00:00Z"),
                  PreparedStatementValue.ofString("-08:00"))),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("pg_ts"), sourceColumn("pg_ts", type), values, "-08:00"));
    }
    // No offset, or a non-timestamp Spanner column: written as is.
    assertEquals(
        binding(PreparedStatementValue.ofString("2026-01-01T00:00:00Z")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("ts"), sourceColumn("ts", "datetime2"), values, ""));
    assertEquals(
        binding(PreparedStatementValue.ofString("2026-01-01 10:00:00")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("s"), sourceColumn("s", "datetime"), values, "+05:30"));
  }

  @Test
  public void testBytesBindings() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("b")
            .bytes()
            .max()
            .endColumn()
            .column("pg_b")
            .pgBytea()
            .endColumn()
            .endTable()
            .build();
    Table table = ddl.table("T");
    byte[] hello = "Hello".getBytes(StandardCharsets.UTF_8);
    JSONObject values = new JSONObject().put("b", "SGVsbG8=").put("pg_b", "SGVsbG8=");
    PreparedStatementValue bytes = PreparedStatementValue.ofBytes(hello);

    for (String type : List.of("binary", "varbinary", "image", "int", "unknown_type")) {
      assertEquals(
          binding(bytes),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("b"), sourceColumn("b", type), values, "+00:00"));
    }
    assertEquals(
        ColumnBinding.of(SQLServerDMLGenerator.VARCHAR_FROM_BYTES, ImmutableList.of(bytes)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("pg_b"), sourceColumn("pg_b", "varchar"), values, "+00:00"));
    assertEquals(
        ColumnBinding.of(SQLServerDMLGenerator.VARCHAR_FROM_BYTES, ImmutableList.of(bytes)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), sourceColumn("b", "datetime2"), values, "+05:30"));
    assertEquals(
        ColumnBinding.of(SQLServerDMLGenerator.NVARCHAR_FROM_BYTES, ImmutableList.of(bytes)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), sourceColumn("b", "nchar"), values, "+00:00"));
    assertEquals(
        ColumnBinding.of(
            SQLServerDMLGenerator.UNIQUEIDENTIFIER_FROM_BYTES, ImmutableList.of(bytes)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), sourceColumn("b", "uniqueidentifier"), values, "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofBoolean(false)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), sourceColumn("b", "bit"), values, "+00:00"));
  }

  @Test
  public void testBinaryColumnFromHexText() {
    Ddl ddl =
        Ddl.builder().createTable("T").column("s").string().max().endColumn().endTable().build();
    Column col = ddl.table("T").column("s");
    byte[] expected = {(byte) 0xAB, (byte) 0xCD};

    for (String hex : List.of("ABCD", "0xabcd", "0XABCD")) {
      assertEquals(
          binding(PreparedStatementValue.ofBytes(expected)),
          SQLServerDMLGenerator.getMappedColumnBinding(
              col, sourceColumn("s", "varbinary"), new JSONObject().put("s", hex), "+00:00"));
    }
    // An odd number of digits is read with a leading zero, like a SQL Server binary constant.
    for (String hex : List.of("ABC", "0xABC")) {
      assertEquals(
          binding(PreparedStatementValue.ofBytes(new byte[] {(byte) 0x0A, (byte) 0xBC})),
          SQLServerDMLGenerator.getMappedColumnBinding(
              col, sourceColumn("s", "varbinary"), new JSONObject().put("s", hex), "+00:00"));
    }
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            SQLServerDMLGenerator.getMappedColumnBinding(
                col, sourceColumn("s", "binary"), new JSONObject().put("s", "xyz"), "+00:00"));
  }

  @Test
  public void testBitBindings() {
    Ddl ddl =
        Ddl.builder()
            .createTable("T")
            .column("b")
            .bool()
            .endColumn()
            .column("s")
            .string()
            .max()
            .endColumn()
            .endTable()
            .build();
    Table table = ddl.table("T");
    SourceColumn bit = sourceColumn("c", "bit");

    assertEquals(
        binding(PreparedStatementValue.ofBoolean(true)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), bit, new JSONObject().put("b", true), "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofBoolean(false)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b"), bit, new JSONObject().put("b", false), "+00:00"));
    for (String text : List.of("true", "TRUE", "1")) {
      assertEquals(
          binding(PreparedStatementValue.ofBoolean(true)),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("s"), bit, new JSONObject().put("s", text), "+00:00"));
    }
    for (String text : List.of("false", "0", "5")) {
      assertEquals(
          binding(PreparedStatementValue.ofBoolean(false)),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("s"), bit, new JSONObject().put("s", text), "+00:00"));
    }
  }

  @Test
  public void testNumericBindings() {
    Ddl ddl =
        Ddl.builder()
            .createTable("types_table")
            .column("f_col")
            .float64()
            .endColumn()
            .column("f32_col")
            .float32()
            .endColumn()
            .column("num_col")
            .numeric()
            .endColumn()
            .column("pg_num_col")
            .pgNumeric()
            .endColumn()
            .column("pg_f8_col")
            .pgFloat8()
            .endColumn()
            .column("i_col")
            .int64()
            .endColumn()
            .column("b_col")
            .bool()
            .endColumn()
            .endTable()
            .build();
    Table table = ddl.table("types_table");
    JSONObject values =
        new JSONObject(
            "{\"f_col\":123.45,\"f32_col\":1.5,\"num_col\":\"52.67\",\"pg_num_col\":\"52.67\","
                + "\"pg_f8_col\":10.0,\"i_col\":\"9007199254740993\",\"b_col\":true}");

    // float / real columns always receive a float parameter.
    assertEquals(
        binding(PreparedStatementValue.ofDouble(123.45)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("f_col"), sourceColumn("f_col", "float"), values, "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofDouble(1.5)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("f32_col"), sourceColumn("f32_col", "real"), values, "+00:00"));
    for (String type : List.of("float", "real")) {
      for (String col : List.of("num_col", "pg_num_col")) {
        assertEquals(
            binding(PreparedStatementValue.ofDouble(52.67)),
            SQLServerDMLGenerator.getMappedColumnBinding(
                table.column(col), sourceColumn(col, type), values, "+00:00"));
      }
      assertEquals(
          binding(PreparedStatementValue.ofDouble(9007199254740993.0)),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("i_col"), sourceColumn("i_col", type), values, "+00:00"));
    }
    // Exact numeric columns always receive a decimal parameter.
    for (String type : List.of("decimal", "numeric", "money", "smallmoney")) {
      for (String col : List.of("num_col", "pg_num_col")) {
        assertEquals(
            binding(PreparedStatementValue.ofBigDecimal(new BigDecimal("52.67"))),
            SQLServerDMLGenerator.getMappedColumnBinding(
                table.column(col), sourceColumn(col, type), values, "+00:00"));
      }
      assertEquals(
          binding(PreparedStatementValue.ofBigDecimal(new BigDecimal("9007199254740993"))),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("i_col"), sourceColumn("i_col", type), values, "+00:00"));
    }
    for (String type : List.of("tinyint", "smallint", "int", "bigint")) {
      assertEquals(
          binding(PreparedStatementValue.ofBigDecimal(new BigDecimal("10.0"))),
          SQLServerDMLGenerator.getMappedColumnBinding(
              table.column("pg_f8_col"), sourceColumn("pg_f8_col", type), values, "+00:00"));
    }
    // INT64 values are bound exactly.
    assertEquals(
        binding(PreparedStatementValue.ofLong(9007199254740993L)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("i_col"), sourceColumn("i_col", "bigint"), values, "+00:00"));
    // BOOL into a numeric column: 1 / 0.
    assertEquals(
        binding(PreparedStatementValue.ofLong(1L)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("b_col"), sourceColumn("b_col", "int"), values, "+00:00"));
    // NaN / Infinity cannot be stored by SQL Server numeric columns.
    for (String type : List.of("float", "decimal", "int")) {
      assertThrows(
          InvalidDMLGenerationException.class,
          () ->
              SQLServerDMLGenerator.getMappedColumnBinding(
                  table.column("f_col"),
                  sourceColumn("f_col", type),
                  new JSONObject().put("f_col", "NaN"),
                  "+00:00"));
    }
    // Character columns receive the text.
    assertEquals(
        binding(PreparedStatementValue.ofString("NaN")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("f_col"),
            sourceColumn("f_col", "varchar"),
            new JSONObject().put("f_col", "NaN"),
            "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofNString("-Infinity")),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("num_col"),
            sourceColumn("num_col", "nvarchar"),
            new JSONObject().put("num_col", "-Infinity"),
            "+00:00"));

    // More than 38 digits: text for exact numeric columns (parsed by SQL Server at the precision
    // of the column), a float for float columns and through float for integer columns.
    String digits39 = "1.23456789012345678901234567890123456789";
    JSONObject wide = new JSONObject().put("num_col", digits39);
    assertEquals(
        binding(PreparedStatementValue.ofString(digits39)),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("num_col"), sourceColumn("num_col", "decimal"), wide, "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofDouble(Double.parseDouble(digits39))),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("num_col"), sourceColumn("num_col", "float"), wide, "+00:00"));
    assertEquals(
        binding(PreparedStatementValue.ofDouble(Double.parseDouble(digits39))),
        SQLServerDMLGenerator.getMappedColumnBinding(
            table.column("num_col"), sourceColumn("num_col", "int"), wide, "+00:00"));
  }

  @Test
  public void testToNumericValue() {
    assertEquals(PreparedStatementValue.ofLong(42L), SQLServerDMLGenerator.toNumericValue(" 42 "));
    assertEquals(PreparedStatementValue.ofLong(-7L), SQLServerDMLGenerator.toNumericValue("-7"));
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("99999999999999999999")),
        SQLServerDMLGenerator.toNumericValue("99999999999999999999"));
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("0.25")),
        SQLServerDMLGenerator.toNumericValue("0.25"));
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("1200")),
        SQLServerDMLGenerator.toNumericValue("1.2E+3"));
    // Too many digits for a decimal: bound as a double.
    assertEquals(
        PreparedStatementValue.ofDouble(1.7976931348623157E308),
        SQLServerDMLGenerator.toNumericValue("1.7976931348623157E+308"));
    assertEquals(
        PreparedStatementValue.ofDouble(1.0E-50), SQLServerDMLGenerator.toNumericValue("1E-50"));
    // Plain numbers with more than 38 digits are bound as text, not truncated to a double.
    assertEquals(
        PreparedStatementValue.ofString("1.23456789012345678901234567890123456789"),
        SQLServerDMLGenerator.toNumericValue("1.23456789012345678901234567890123456789"));
    assertEquals(
        PreparedStatementValue.ofString("123456789012345678901234567890123456789"),
        SQLServerDMLGenerator.toNumericValue("123456789012345678901234567890123456789"));
    // Trailing zeros do not count.
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("1")),
        SQLServerDMLGenerator.toNumericValue("1.0000000000000000000000000000000000000000"));
    // Anything else is bound as a string.
    assertEquals(
        PreparedStatementValue.ofString("POINT(1 2)"),
        SQLServerDMLGenerator.toNumericValue("POINT(1 2)"));
    assertEquals(
        PreparedStatementValue.ofString("1; DROP TABLE x"),
        SQLServerDMLGenerator.toNumericValue("1; DROP TABLE x"));
    // Blank text is rejected instead of being converted to 0 by SQL Server.
    for (String blank : List.of("", "  ")) {
      assertThrows(
          InvalidDMLGenerationException.class, () -> SQLServerDMLGenerator.toNumericValue(blank));
    }
  }

  @Test
  public void testGeneratedPkColumnUpsertAndDelete() {
    Ddl ddl =
        Ddl.builder()
            .createTable("generated_pk_column_table")
            .column("first_name_col")
            .type(Type.string())
            .endColumn()
            .column("last_name_col")
            .type(Type.string())
            .endColumn()
            .column("generated_column_col")
            .type(Type.string())
            .endColumn()
            .primaryKey()
            .asc("generated_column_col")
            .end()
            .endTable()
            .build();

    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.SQLSERVER)
            .name("generated_pk_column_table")
            .columns(
                ImmutableList.of(
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("first_name_col")
                        .type("varchar")
                        .isGenerated(false)
                        .build(),
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("last_name_col")
                        .type("varchar")
                        .isGenerated(false)
                        .build(),
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("generated_column_col")
                        .type("varchar")
                        .isGenerated(true)
                        .build()))
            .primaryKeyColumns(ImmutableList.of("generated_column_col"))
            .build();

    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of("generated_pk_column_table", sourceTable))
            .build();

    ISchemaMapper schemaMapper = new IdentityMapper(ddl);
    SQLServerDMLGenerator generator = new SQLServerDMLGenerator();

    // 1. UPDATE with a generated PK column: all non-generated columns are compared in ON.
    DMLGeneratorResponse upsertResponse =
        generator.getDMLStatement(
            new DMLGeneratorRequest.Builder(
                    "UPDATE",
                    "generated_pk_column_table",
                    new JSONObject("{\"first_name_col\":\"a\",\"last_name_col\":null}"),
                    new JSONObject("{\"generated_column_col\":\"a \"}"),
                    "+00:00")
                .setSchemaMapper(schemaMapper)
                .setDdl(ddl)
                .setSourceSchema(sourceSchema)
                .build());

    assertEquals(
        "MERGE INTO [generated_pk_column_table] WITH (HOLDLOCK, UPDLOCK) AS target USING (SELECT"
            + " ? AS [first_name_col], ? AS [last_name_col]) AS source ON"
            + " (target.[first_name_col] = source.[first_name_col] AND target.[last_name_col] IS"
            + " NULL) WHEN MATCHED THEN UPDATE SET target.[first_name_col] ="
            + " source.[first_name_col], target.[last_name_col] = source.[last_name_col] WHEN NOT"
            + " MATCHED THEN INSERT ([first_name_col], [last_name_col]) VALUES"
            + " (source.[first_name_col], source.[last_name_col]);",
        upsertResponse.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofString("a"), VARCHAR_NULL),
        upsertResponse.getPreparedStatementParameters());

    // 2. DELETE with a null non-PK column value in a generated PK table.
    DMLGeneratorResponse deleteResponse =
        generator.getDMLStatement(
            new DMLGeneratorRequest.Builder(
                    "DELETE",
                    "generated_pk_column_table",
                    new JSONObject("{\"first_name_col\":\"b\",\"last_name_col\":null}"),
                    new JSONObject("{\"generated_column_col\":\"b \"}"),
                    "+00:00")
                .setSchemaMapper(schemaMapper)
                .setDdl(ddl)
                .setSourceSchema(sourceSchema)
                .build());

    assertEquals(
        "DELETE FROM [generated_pk_column_table] WHERE [first_name_col] = ? AND [last_name_col]"
            + " IS NULL",
        deleteResponse.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofString("b")),
        deleteResponse.getPreparedStatementParameters());
  }

  @Test
  public void testUpsertWithNullPkInOnCondition() {
    Ddl ddl =
        Ddl.builder()
            .createTable("null_pk_table")
            .column("id_col")
            .int64()
            .endColumn()
            .column("name_col")
            .string()
            .endColumn()
            .primaryKey()
            .asc("id_col")
            .end()
            .endTable()
            .build();

    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.SQLSERVER)
            .name("null_pk_table")
            .columns(
                ImmutableList.of(
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("id_col")
                        .type("bigint")
                        .isPrimaryKey(true)
                        .build(),
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("name_col")
                        .type("varchar")
                        .isPrimaryKey(true)
                        .build()))
            .primaryKeyColumns(ImmutableList.of("id_col", "name_col"))
            .build();

    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of("null_pk_table", sourceTable))
            .build();

    DMLGeneratorResponse response =
        new SQLServerDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "UPDATE",
                        "null_pk_table",
                        new JSONObject("{\"name_col\":null}"),
                        new JSONObject("{\"id_col\":\"10\"}"),
                        "+00:00")
                    .setSchemaMapper(new IdentityMapper(ddl))
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());

    String sql = response.getDmlStatement();
    assertTrue(
        sql.contains("ON (target.[id_col] = source.[id_col] AND target.[name_col] IS NULL)"));
    assertFalse(sql.contains("WHEN MATCHED"));
    assertEquals(
        List.of(PreparedStatementValue.ofLong(10L), VARCHAR_NULL),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testGetDMLStatementWithIdentityColumnFromSourceSchema() {
    Ddl ddl =
        Ddl.builder()
            .createTable("items")
            .column("id")
            .type(Type.int64())
            .endColumn()
            .column("seq")
            .type(Type.int64())
            .endColumn()
            .column("v")
            .type(Type.string())
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.SQLSERVER)
            .name("items")
            .columns(
                ImmutableList.of(
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("id")
                        .type("int")
                        .isIdentity(true)
                        .build(),
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("seq")
                        .type("int")
                        .build(),
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("v")
                        .type("varchar")
                        .build()))
            .primaryKeyColumns(ImmutableList.of("id"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of("items", sourceTable))
            .build();
    SQLServerDMLGenerator generator = new SQLServerDMLGenerator();

    for (String modType : new String[] {"INSERT", "UPDATE"}) {
      DMLGeneratorResponse response =
          generator.getDMLStatement(
              new DMLGeneratorRequest.Builder(
                      modType,
                      "items",
                      new JSONObject("{\"seq\":\"7\",\"v\":\"first\"}"),
                      new JSONObject("{\"id\":\"1\"}"),
                      "+00:00")
                  .setSchemaMapper(new IdentityMapper(ddl))
                  .setDdl(ddl)
                  .setSourceSchema(sourceSchema)
                  .build());
      String sql = response.getDmlStatement();

      // The identity flag comes from the scanned source schema.
      assertTrue(sql, sql.startsWith("SET NOCOUNT ON; SET IDENTITY_INSERT [items] ON; BEGIN TRY"));
      assertTrue(
          sql,
          sql.contains(
              "WHEN MATCHED THEN UPDATE SET target.[seq] = source.[seq], target.[v] = source.[v]"));
      assertTrue(sql, sql.endsWith("SET IDENTITY_INSERT [items] OFF; SET NOCOUNT OFF;"));
      // The identity key is still bound as an integer.
      assertEquals(
          PreparedStatementValue.ofLong(1L), response.getPreparedStatementParameters().get(0));
    }
  }

  @Test
  public void testValidationAndErrorBranches() {
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(ALL_MATCH_SESSION);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(ALL_MATCH_SESSION);
    ISchemaMapper schemaMapper = new SessionBasedMapper(ALL_MATCH_SESSION, ddl);
    SQLServerDMLGenerator generator = new SQLServerDMLGenerator();

    // 1. Null schemaMapper
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));

    // 2. Null spannerDdl
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setSourceSchema(sourceSchema)
                    .build()));

    // 3. Null sourceSchema
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .build()));

    // 4. SchemaMapper throws NoSuchElementException
    ISchemaMapper throwingMapper = mock(ISchemaMapper.class);
    when(throwingMapper.getSourceTableName("", "Singers"))
        .thenThrow(new NoSuchElementException("missing"));
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(throwingMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));

    // 5. SourceTable not found in sourceSchema
    SourceSchema emptySourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of())
            .build();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(emptySourceSchema)
                    .build()));

    // 6. SourceTable has no primary key columns
    SourceTable noPkTable =
        SourceTable.builder(SourceDatabaseType.SQLSERVER)
            .name("Singers")
            .columns(ImmutableList.of())
            .primaryKeyColumns(ImmutableList.of())
            .build();
    SourceSchema noPkSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of("Singers", noPkTable))
            .build();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(noPkSchema)
                    .build()));

    // 7. Missing PK value in keyValuesJson / newValuesJson
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", new JSONObject("{}"), new JSONObject("{}"), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));
  }

  @Test
  public void testParametersAreObjects() {
    // JdbcDao binds PreparedStatementValue parameters with their typed setter.
    DMLGeneratorResponse response =
        generate(
            ALL_MATCH_SESSION,
            "INSERT",
            "Singers",
            new JSONObject("{\"FirstName\":\"John\",\"LastName\":null}"),
            new JSONObject("{\"SingerId\":\"1\"}"),
            null);
    List<Object> params = new ArrayList<>(response.getPreparedStatementParameters());
    assertTrue(params.stream().allMatch(p -> p instanceof PreparedStatementValue));
    assertEquals(VARCHAR_NULL, params.get(2));
  }

  /** A SQL Server character column with its collation and code page, as the schema scan reads. */
  private static SourceColumn collatedColumn(
      String name, String type, String collation, Integer codePage) {
    return SourceColumn.builder(SourceDatabaseType.SQLSERVER)
        .name(name)
        .type(type)
        .collation(collation)
        .codePage(codePage)
        .build();
  }

  /**
   * Table {@code items}: {@code id} BIGINT primary key and VARCHAR columns with a Latin1, a
   * Japanese and a UTF-8 collation, plus an NVARCHAR column.
   */
  private static DMLGeneratorResponse generateItems(
      String modType, JSONObject newValuesJson, Map<String, Object> customResponse) {
    Ddl ddl =
        Ddl.builder()
            .createTable("items")
            .column("id")
            .int64()
            .endColumn()
            .column("name_latin")
            .string()
            .max()
            .endColumn()
            .column("name_jp")
            .string()
            .max()
            .endColumn()
            .column("name_utf8")
            .string()
            .max()
            .endColumn()
            .column("name_n")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.SQLSERVER)
            .name("items")
            .columns(
                ImmutableList.of(
                    SourceColumn.builder(SourceDatabaseType.SQLSERVER)
                        .name("id")
                        .type("bigint")
                        .isPrimaryKey(true)
                        .build(),
                    collatedColumn("name_latin", "varchar", "SQL_Latin1_General_CP1_CI_AS", 1252),
                    collatedColumn("name_jp", "varchar", "Japanese_CI_AS", 932),
                    collatedColumn(
                        "name_utf8", "varchar", "Latin1_General_100_CI_AS_SC_UTF8", 65001),
                    collatedColumn("name_n", "nvarchar", "SQL_Latin1_General_CP1_CI_AS", 1252)))
            .primaryKeyColumns(ImmutableList.of("id"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(ImmutableMap.of("items", sourceTable))
            .build();
    return new SQLServerDMLGenerator()
        .getDMLStatement(
            new DMLGeneratorRequest.Builder(
                    modType, "items", newValuesJson, new JSONObject("{\"id\":\"2\"}"), "+00:00")
                .setSchemaMapper(new IdentityMapper(ddl))
                .setDdl(ddl)
                .setSourceSchema(sourceSchema)
                .setCustomTransformationResponse(customResponse)
                .build());
  }

  @Test
  public void testNonAsciiTextIsConvertedWithTheCollationOfTheColumn() {
    DMLGeneratorResponse response =
        generateItems(
            "INSERT",
            new JSONObject()
                .put("name_latin", "café €")
                .put("name_jp", "日本語")
                .put("name_utf8", "日本語 ā")
                .put("name_n", "日本語"),
            null);

    // Sent as Unicode and converted to varchar with the collation of the column (the driver would
    // convert it to the code page of the database), so the text is stored exactly.
    assertTrue(
        response.getDmlStatement(),
        response
            .getDmlStatement()
            .contains(
                "USING (SELECT ? AS [id],"
                    + " CAST(? COLLATE SQL_Latin1_General_CP1_CI_AS AS VARCHAR(MAX)) AS"
                    + " [name_latin], CAST(? COLLATE Japanese_CI_AS AS VARCHAR(MAX)) AS [name_jp],"
                    + " CAST(? COLLATE Latin1_General_100_CI_AS_SC_UTF8 AS VARCHAR(MAX)) AS"
                    + " [name_utf8], ? AS [name_n]) AS source"));
    assertEquals(
        List.of(
            PreparedStatementValue.ofLong(2L),
            PreparedStatementValue.ofNString("café €"),
            PreparedStatementValue.ofNString("日本語"),
            PreparedStatementValue.ofNString("日本語 ā"),
            PreparedStatementValue.ofNString("日本語")),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testAsciiTextIsStillBoundAsVarchar() {
    DMLGeneratorResponse response =
        generateItems(
            "INSERT",
            new JSONObject()
                .put("name_latin", "plain")
                .put("name_jp", "plain")
                .put("name_utf8", "plain")
                .put("name_n", "plain"),
            null);

    assertTrue(
        response.getDmlStatement(),
        response
            .getDmlStatement()
            .contains(
                "USING (SELECT ? AS [id], ? AS [name_latin], ? AS [name_jp], ? AS [name_utf8], ?"
                    + " AS [name_n]) AS source"));
    assertEquals(
        List.of(
            PreparedStatementValue.ofLong(2L),
            PreparedStatementValue.ofString("plain"),
            PreparedStatementValue.ofString("plain"),
            PreparedStatementValue.ofString("plain"),
            PreparedStatementValue.ofNString("plain")),
        response.getPreparedStatementParameters());
  }

  @Test
  public void testTextTheCodePageOfTheColumnCannotStoreIsRejected() {
    // SQL Server would silently store '???' (or 'a' for 'ā', 'cafe' for 'café').
    Map<String, String> lossy =
        Map.of(
            "name_latin", "日本語",
            "name_jp", "café");
    for (Map.Entry<String, String> entry : lossy.entrySet()) {
      InvalidDMLGenerationException e =
          assertThrows(
              InvalidDMLGenerationException.class,
              () ->
                  generateItems(
                      "INSERT", new JSONObject().put(entry.getKey(), entry.getValue()), null));
      assertTrue(e.getMessage(), e.getMessage().contains("column " + entry.getKey()));
      assertTrue(e.getMessage(), e.getMessage().contains(entry.getValue()));
    }
    InvalidDMLGenerationException e =
        assertThrows(
            InvalidDMLGenerationException.class,
            () -> generateItems("UPDATE", new JSONObject().put("name_latin", "ā"), null));
    assertEquals(
        "Cannot write 'ā' to column name_latin: its collation SQL_Latin1_General_CP1_CI_AS (code"
            + " page 1252) cannot store all of its characters, SQL Server would silently replace"
            + " them (e.g. with '?').",
        e.getMessage());

    // Custom transformation values too.
    Map<String, Object> customResponse = new HashMap<>();
    customResponse.put("name_latin", "日本語");
    assertThrows(
        InvalidDMLGenerationException.class,
        () -> generateItems("INSERT", new JSONObject().put("name_latin", "x"), customResponse));
  }

  @Test
  public void testGetStringBinding() {
    SourceColumn latin = collatedColumn("c", "varchar", "SQL_Latin1_General_CP1_CI_AS", 1252);
    for (String type : List.of("varchar", "char", "text")) {
      assertEquals(
          type,
          ColumnBinding.of(
              "CAST(? COLLATE SQL_Latin1_General_CP1_CI_AS AS VARCHAR(MAX))",
              ImmutableList.of(PreparedStatementValue.ofNString("café"))),
          SQLServerDMLGenerator.getStringBinding(latin, type, "café"));
      assertThrows(
          type,
          InvalidDMLGenerationException.class,
          () -> SQLServerDMLGenerator.getStringBinding(latin, type, "日本語"));
    }
    // Supplementary characters fit a UTF-8 collation.
    assertEquals(
        ColumnBinding.of(
            "CAST(? COLLATE Latin1_General_100_CI_AS_SC_UTF8 AS VARCHAR(MAX))",
            ImmutableList.of(PreparedStatementValue.ofNString("😀"))),
        SQLServerDMLGenerator.getStringBinding(
            collatedColumn("c", "varchar", "Latin1_General_100_CI_AS_SC_UTF8", 65001),
            "varchar",
            "😀"));
    // Without a known collation, SQL Server converts the Unicode value with the column collation.
    assertEquals(
        binding(PreparedStatementValue.ofNString("日本語")),
        SQLServerDMLGenerator.getStringBinding(sourceColumn("c", "varchar"), "varchar", "日本語"));
    assertEquals(
        binding(PreparedStatementValue.ofNString("日本語")),
        SQLServerDMLGenerator.getStringBinding(
            collatedColumn("c", "varchar", "x]; DROP TABLE t; --", 932), "varchar", "日本語"));
    // sysname is nvarchar.
    assertEquals(
        binding(PreparedStatementValue.ofNString("日本語")),
        SQLServerDMLGenerator.getStringBinding(
            collatedColumn("c", "sysname", "SQL_Latin1_General_CP1_CI_AS", 1252),
            "sysname",
            "日本語"));
    // json is nvarchar(max) (or the native json type), so non-ASCII text is sent as Unicode.
    assertEquals(
        binding(PreparedStatementValue.ofNString("{\"k\":\"日本語\"}")),
        SQLServerDMLGenerator.getStringBinding(
            sourceColumn("c", "json"), "json", "{\"k\":\"日本語\"}"));
    assertEquals(
        binding(PreparedStatementValue.ofString("{\"k\":\"v\"}")),
        SQLServerDMLGenerator.getStringBinding(sourceColumn("c", "json"), "json", "{\"k\":\"v\"}"));
    // ASCII text and other types are bound as before.
    assertEquals(
        binding(PreparedStatementValue.ofString("plain")),
        SQLServerDMLGenerator.getStringBinding(latin, "varchar", "plain"));
    assertEquals(
        binding(PreparedStatementValue.ofString("2024-01-01é")),
        SQLServerDMLGenerator.getStringBinding(sourceColumn("c", "date"), "date", "2024-01-01é"));
  }

  /** Binding of an XML document sent as its bytes in {@code charset}. */
  private static ColumnBinding xmlBytes(String document, String charset) {
    return ColumnBinding.of(
        SQLServerDMLGenerator.XML_FROM_BYTES,
        ImmutableList.of(
            PreparedStatementValue.ofBytes(document.getBytes(Charset.forName(charset)))));
  }

  @Test
  public void testGetStringBindingXml() {
    SourceColumn xml = sourceColumn("x", "xml");
    String body = "<r a=\"é\">日本語 café</r>";
    // ASCII without an encoding declaration is sent as varchar, as before.
    for (String document : List.of("<r>plain</r>", "<?xml version=\"1.0\"?><r>plain</r>")) {
      assertEquals(
          binding(PreparedStatementValue.ofString(document)),
          SQLServerDMLGenerator.getStringBinding(xml, "xml", document));
    }
    // Without an encoding declaration: UTF-8 bytes.
    for (String document : List.of(body, "<?xml version='1.0' standalone='yes'?>" + body)) {
      assertEquals(
          xmlBytes(document, "UTF-8"),
          SQLServerDMLGenerator.getStringBinding(xml, "xml", document));
    }
    // With an encoding declaration: bytes in the declared encoding, also for ASCII documents.
    Map<String, String> declared =
        ImmutableMap.<String, String>builder()
            .put("<?xml version=\"1.0\" encoding=\"UTF-8\"?>" + body, "UTF-8")
            .put("<?xml version='1.0' encoding='utf-8' standalone='yes'?>" + body, "UTF-8")
            .put("<?xml version=\"1.0\" encoding = \"UTF-16\"?>" + body, "UTF-16")
            .put("<?xml version=\"1.0\" encoding=\"UTF-16\"?><r>plain</r>", "UTF-16")
            .put("<?xml version=\"1.0\" encoding=\"UTF-16LE\"?>" + body, "UTF-16LE")
            .put("<?xml version=\"1.0\" encoding=\"UCS-2\"?>" + body, "UTF-16")
            .put("<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><r>café</r>", "ISO-8859-1")
            .put("<?xml version=\"1.0\" encoding=\"windows-1252\"?><r>café €</r>", "windows-1252")
            .put("<?xml version=\"1.0\" encoding=\"Shift_JIS\"?><r>日本語</r>", "Shift_JIS")
            .buildOrThrow();
    declared.forEach(
        (document, charset) ->
            assertEquals(
                document,
                xmlBytes(document, charset),
                SQLServerDMLGenerator.getStringBinding(xml, "xml", document)));
    // A declaration that is not at the start of the document is not an XML declaration.
    String notDeclaration = "<r><?xml version=\"1.0\" encoding=\"UTF-16\"?>é</r>";
    assertEquals(
        xmlBytes(notDeclaration, "UTF-8"),
        SQLServerDMLGenerator.getStringBinding(xml, "xml", notDeclaration));
    // Characters that the declared encoding cannot represent, or an unknown encoding: rejected.
    for (String document :
        List.of(
            "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><r>日本語</r>",
            "<?xml version=\"1.0\" encoding=\"no-such-encoding\"?><r>é</r>",
            "<?xml version=\"1.0\" encoding=\"no-such-encoding\"?><r>plain</r>")) {
      assertThrows(
          document,
          InvalidDMLGenerationException.class,
          () -> SQLServerDMLGenerator.getStringBinding(xml, "xml", document));
    }
  }

  @Test
  public void testDeleteWithNonAsciiKeyKeepsVarcharKey() {
    Ddl ddl =
        Ddl.builder()
            .createTable("codes")
            .column("code")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("code")
            .end()
            .endTable()
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.SQLSERVER)
            .databaseName("test")
            .tables(
                ImmutableMap.of(
                    "codes",
                    SourceTable.builder(SourceDatabaseType.SQLSERVER)
                        .name("codes")
                        .columns(
                            ImmutableList.of(
                                collatedColumn("code", "varchar", "Japanese_CI_AS", 932).toBuilder()
                                    .isPrimaryKey(true)
                                    .build()))
                        .primaryKeyColumns(ImmutableList.of("code"))
                        .build()))
            .build();

    DMLGeneratorResponse response =
        new SQLServerDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "DELETE",
                        "codes",
                        new JSONObject("{}"),
                        new JSONObject().put("code", "日本語"),
                        "+00:00")
                    .setSchemaMapper(new IdentityMapper(ddl))
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());

    // A varchar value (with the collation of the column) keeps the index seek on the key.
    assertEquals(
        "DELETE FROM [codes] WHERE [code] = CAST(? COLLATE Japanese_CI_AS AS VARCHAR(MAX))",
        response.getDmlStatement());
    assertEquals(
        List.of(PreparedStatementValue.ofNString("日本語")),
        response.getPreparedStatementParameters());
  }
}
