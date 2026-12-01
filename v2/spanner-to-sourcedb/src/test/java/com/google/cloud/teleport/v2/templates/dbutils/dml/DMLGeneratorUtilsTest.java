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
package com.google.cloud.teleport.v2.templates.dbutils.dml;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceDatabaseType;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.common.collect.ImmutableList;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link DMLGeneratorUtils}. */
@RunWith(JUnit4.class)
public class DMLGeneratorUtilsTest {

  @Test
  public void testBytesToHex() {
    assertEquals("", DMLGeneratorUtils.bytesToHex(new byte[0]));
    assertEquals(
        "00ff8048656c6c6f",
        DMLGeneratorUtils.bytesToHex(
            new byte[] {0x00, (byte) 0xFF, (byte) 0x80, 'H', 'e', 'l', 'l', 'o'}));
  }

  @Test
  public void testConvertBase64ToRawHex_Null() {
    assertNull(DMLGeneratorUtils.convertBase64ToRawHex(null));
  }

  @Test
  public void testConvertBase64ToRawHex_Empty() {
    assertEquals("", DMLGeneratorUtils.convertBase64ToRawHex(""));
  }

  @Test
  public void testConvertBase64ToRawHex_Invalid() {
    assertThrows(
        IllegalArgumentException.class,
        () -> DMLGeneratorUtils.convertBase64ToRawHex("invalid base64!"));
  }

  @Test
  public void testConvertBase64ToRawHex_Valid() {
    // "Hello" in base64 is "SGVsbG8="
    // "Hello" in hex is "48656c6c6f"
    assertEquals("48656c6c6f", DMLGeneratorUtils.convertBase64ToRawHex("SGVsbG8="));
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetColumnValues() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol = mock(SourceColumn.class);
    Column spannerCol = mock(Column.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of());
    when(sourceTable.columns()).thenReturn(ImmutableList.of(sourceCol));
    when(sourceCol.name()).thenReturn("col1");
    when(sourceCol.isGenerated()).thenReturn(false);

    when(schemaMapper.getSpannerColumnName("", "src_table", "col1")).thenReturn("spanner_col1");
    when(sourceTable.name()).thenReturn("src_table");
    when(spannerTable.column("spanner_col1")).thenReturn(spannerCol);
    when(spannerCol.name()).thenReturn("spanner_col1");

    JSONObject newValuesJson = new JSONObject();
    newValuesJson.put("spanner_col1", "val1");

    DMLGeneratorUtils.ColumnValueMapper mapper =
        (spannerColDef, sourceColDef, valuesJson, timezoneOffset, params) -> {
          assertEquals(spannerCol, spannerColDef);
          assertEquals(sourceCol, sourceColDef);
          assertEquals(newValuesJson, valuesJson);
          assertEquals("+00:00", timezoneOffset);
          return "mapped_val";
        };

    Map<String, String> response =
        DMLGeneratorUtils.getColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValuesJson,
            new JSONObject(),
            "+00:00",
            null,
            mapper,
            null);

    assertEquals(1, response.size());
    assertEquals("mapped_val", response.get("col1"));
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol = mock(SourceColumn.class);
    Column spannerCol = mock(Column.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1"));
    when(sourceTable.column("col1")).thenReturn(sourceCol);
    when(sourceCol.name()).thenReturn("col1");
    when(sourceCol.isGenerated()).thenReturn(false);

    when(schemaMapper.getSpannerColumnName("", "src_table", "col1")).thenReturn("spanner_col1");
    when(sourceTable.name()).thenReturn("src_table");
    when(spannerTable.column("spanner_col1")).thenReturn(spannerCol);
    when(spannerCol.name()).thenReturn("spanner_col1");

    JSONObject keyValuesJson = new JSONObject();
    keyValuesJson.put("spanner_col1", "val1");

    DMLGeneratorUtils.ColumnValueMapper mapper =
        (spannerColDef, sourceColDef, valuesJson, timezoneOffset, params) -> {
          assertEquals(spannerCol, spannerColDef);
          assertEquals(sourceCol, sourceColDef);
          assertEquals(keyValuesJson, valuesJson);
          assertEquals("+00:00", timezoneOffset);
          return "mapped_val";
        };

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            keyValuesJson,
            "+00:00",
            null,
            mapper,
            null);

    assertEquals(1, response.size());
    assertEquals("mapped_val", response.get("col1"));
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues_SourceColDefNull() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1"));
    when(sourceTable.column("col1")).thenReturn(null);

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null);

    assertNull(response);
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues_SpannerColNameThrowsNoSuchElement() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol = mock(SourceColumn.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1"));
    when(sourceTable.column("col1")).thenReturn(sourceCol);
    when(sourceCol.isGenerated()).thenReturn(false);
    when(sourceTable.name()).thenReturn("src_table");

    when(schemaMapper.getSpannerColumnName("", "src_table", "col1"))
        .thenThrow(new NoSuchElementException("Not found"));

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null);

    assertTrue(response.isEmpty());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues_SpannerColNameNull() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol = mock(SourceColumn.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1"));
    when(sourceTable.column("col1")).thenReturn(sourceCol);
    when(sourceCol.isGenerated()).thenReturn(false);
    when(sourceTable.name()).thenReturn("src_table");

    when(schemaMapper.getSpannerColumnName("", "src_table", "col1")).thenReturn(null);

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null);

    assertTrue(response.isEmpty());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues_SpannerColDefNull() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol = mock(SourceColumn.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1"));
    when(sourceTable.column("col1")).thenReturn(sourceCol);
    when(sourceCol.isGenerated()).thenReturn(false);
    when(sourceTable.name()).thenReturn("src_table");

    when(schemaMapper.getSpannerColumnName("", "src_table", "col1")).thenReturn("spanner_col1");
    when(spannerTable.column("spanner_col1")).thenReturn(null);

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null);

    assertTrue(response.isEmpty());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPkColumnValues_CompositePk_OnePkFailsToMap() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn sourceCol1 = mock(SourceColumn.class);
    SourceColumn sourceCol2 = mock(SourceColumn.class);
    Column spannerCol1 = mock(Column.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("col1", "col2"));
    when(sourceTable.column("col1")).thenReturn(sourceCol1);
    when(sourceCol1.name()).thenReturn("col1");
    when(sourceCol1.isGenerated()).thenReturn(false);
    when(sourceTable.column("col2")).thenReturn(sourceCol2);
    when(sourceCol2.name()).thenReturn("col2");
    when(sourceCol2.isGenerated()).thenReturn(false);
    when(sourceTable.name()).thenReturn("src_table");

    // col1 maps successfully
    when(schemaMapper.getSpannerColumnName("", "src_table", "col1")).thenReturn("spanner_col1");
    when(spannerTable.column("spanner_col1")).thenReturn(spannerCol1);
    when(spannerCol1.name()).thenReturn("spanner_col1");

    // col2 fails to map (returns null)
    when(schemaMapper.getSpannerColumnName("", "src_table", "col2")).thenReturn(null);

    JSONObject keyValuesJson = new JSONObject();
    keyValuesJson.put("spanner_col1", "val1");

    DMLGeneratorUtils.ColumnValueMapper mapper =
        (spannerColDef, sourceColDef, valuesJson, timezoneOffset, params) -> {
          assertEquals(spannerCol1, spannerColDef);
          assertEquals(sourceCol1, sourceColDef);
          assertEquals(keyValuesJson, valuesJson);
          assertEquals("+00:00", timezoneOffset);
          return "mapped_val1";
        };

    Map<String, String> response =
        DMLGeneratorUtils.getPkColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            keyValuesJson,
            "+00:00",
            null,
            mapper,
            null);

    assertEquals(1, response.size());
    assertEquals("mapped_val1", response.get("col1"));
    assertFalse(response.containsKey("col2"));
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testLegacyGetColumnAndPkValues_HandleNullCustomTransformationWithoutNpe() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("pk")
            .string()
            .max()
            .endColumn()
            .column("c1")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("pk")
            .end()
            .endTable()
            .build()
            .table("t");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("pk", "text", false), pgCol("c1", "text", false)))
            .primaryKeyColumns(ImmutableList.of("pk"))
            .build();
    ISchemaMapper mapper = identityMapper("t", "pk", "c1");
    Map<String, Object> customResp = new HashMap<>();
    customResp.put("pk", null);
    customResp.put("c1", null);

    Map<String, String> nonPk =
        DMLGeneratorUtils.getColumnValues(
            mapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            customResp,
            null,
            null);
    Map<String, String> pk =
        DMLGeneratorUtils.getPkColumnValues(
            mapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            customResp,
            null,
            null);

    assertTrue(nonPk.containsKey("c1"));
    assertNull(nonPk.get("c1"));
    assertTrue(pk.containsKey("pk"));
    assertNull(pk.get("pk"));
  }

  @Test
  public void testGetColumnBindings_NullJsonCustomNullAndGeneratedColumns() {
    Table spannerTable =
        Ddl.builder()
            .createTable("src_table")
            .column("pk")
            .int64()
            .endColumn()
            .column("null_col")
            .string()
            .max()
            .endColumn()
            .column("custom_col")
            .string()
            .max()
            .endColumn()
            .column("gen_col")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("pk")
            .end()
            .endTable()
            .build()
            .table("src_table");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("src_table")
            .columns(
                ImmutableList.of(
                    pgCol("pk", "bigint", false),
                    pgCol("null_col", "text", false),
                    pgCol("custom_col", "text", false),
                    pgCol("gen_col", "text", true)))
            .primaryKeyColumns(ImmutableList.of("pk"))
            .build();
    ISchemaMapper schemaMapper =
        identityMapper("src_table", "pk", "null_col", "custom_col", "gen_col");

    JSONObject newValuesJson = new JSONObject().put("null_col", JSONObject.NULL);
    Map<String, Object> customResp = new HashMap<>();
    customResp.put("custom_col", null);

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValuesJson,
            new JSONObject(),
            "+00:00",
            customResp,
            (sc, src, json, tz) -> ColumnBinding.of(PreparedStatementValue.ofString("unexpected")),
            (src, val) ->
                val == null
                    ? ColumnBinding.ofNull(Types.NULL)
                    : ColumnBinding.of(PreparedStatementValue.ofString(val.toString())));

    assertEquals(2, bindings.size());
    assertEquals(ColumnBinding.ofNull(Types.NULL), bindings.get("null_col"));
    assertEquals(ColumnBinding.ofNull(Types.NULL), bindings.get("custom_col"));
    assertFalse(bindings.containsKey("pk"));
    assertFalse(bindings.containsKey("gen_col"));
  }

  @Test
  public void testGetPkColumnBindings_KeyJsonTakesPrecedenceAndJsonNullBindsNull() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("pk1")
            .string()
            .max()
            .endColumn()
            .column("pk2")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("pk1")
            .asc("pk2")
            .end()
            .endTable()
            .build()
            .table("t");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("pk1", "text", false), pgCol("pk2", "text", false)))
            .primaryKeyColumns(ImmutableList.of("pk1", "pk2"))
            .build();
    ISchemaMapper schemaMapper = identityMapper("t", "pk1", "pk2");

    JSONObject newValues = new JSONObject().put("pk1", "from_new").put("pk2", "from_new");
    JSONObject keyValues = new JSONObject().put("pk1", "from_key").put("pk2", JSONObject.NULL);

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValues,
            keyValues,
            "+00:00",
            null,
            (sc, src, json, tz) ->
                ColumnBinding.of(PreparedStatementValue.ofString(json.getString(sc.name()))),
            (src, val) -> ColumnBinding.ofNull(Types.NULL));

    assertEquals(2, bindings.size());
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.ofString("from_key")), bindings.get("pk1"));
    assertEquals(ColumnBinding.ofNull(Types.NULL), bindings.get("pk2"));
  }

  @Test
  public void testGetPkColumnBindings_CustomNullGeneratedPkAndNullBindingMapper() {
    Table spannerTable =
        Ddl.builder()
            .createTable("src_table")
            .column("pk_custom")
            .string()
            .max()
            .endColumn()
            .column("pk_gen")
            .string()
            .max()
            .endColumn()
            .column("non_pk")
            .string()
            .max()
            .endColumn()
            .column("ts_col")
            .timestamp()
            .endColumn()
            .primaryKey()
            .asc("pk_custom")
            .asc("pk_gen")
            .end()
            .endTable()
            .build()
            .table("src_table");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("src_table")
            .columns(
                ImmutableList.of(
                    pgCol("pk_custom", "text", false),
                    pgCol("pk_gen", "text", true),
                    pgCol("non_pk", "text", false),
                    pgCol("ts_col", "timestamp with time zone", false)))
            .primaryKeyColumns(ImmutableList.of("pk_custom", "pk_gen"))
            .build();
    ISchemaMapper schemaMapper =
        identityMapper("src_table", "pk_custom", "pk_gen", "non_pk", "ts_col");

    JSONObject newValuesJson =
        new JSONObject().put("non_pk", "hello").put("ts_col", JSONObject.NULL);
    Map<String, Object> customResp = new HashMap<>();
    customResp.put("pk_custom", null);

    ColumnBinding customNull = ColumnBinding.ofNull("?::timestamptz", Types.NULL);
    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValuesJson,
            new JSONObject(),
            "+00:00",
            customResp,
            (sc, src, json, tz) ->
                ColumnBinding.of(PreparedStatementValue.ofString(json.getString(sc.name()))),
            (src, val) -> ColumnBinding.ofNull(Types.NULL),
            sourceCol ->
                "ts_col".equals(sourceCol.name()) ? customNull : ColumnBinding.ofNull(Types.NULL));

    assertEquals(3, bindings.size());
    assertEquals(ColumnBinding.ofNull(Types.NULL), bindings.get("pk_custom"));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.ofString("hello")), bindings.get("non_pk"));
    assertEquals(customNull, bindings.get("ts_col"));
  }

  @Test
  public void testGetPkColumnBindings_MissingSourceColOrMissingJsonReturnsNull() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("pk")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("pk")
            .end()
            .endTable()
            .build()
            .table("t");
    SourceTable missingColTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of())
            .primaryKeyColumns(ImmutableList.of("pk"))
            .build();
    ISchemaMapper schemaMapper = identityMapper("t", "pk");

    assertNull(
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            missingColTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null));

    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("pk", "text", false)))
            .primaryKeyColumns(ImmutableList.of("pk"))
            .build();
    assertNull(
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            null,
            null,
            null));
  }

  @Test
  public void testGetPkColumnBindings_UnmappedSpannerColumnsAreSkipped() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("col1")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("col1")
            .end()
            .endTable()
            .build()
            .table("t");
    SourceTable singlePkTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("col1", "text", false)))
            .primaryKeyColumns(ImmutableList.of("col1"))
            .build();

    // SchemaMapper throws NoSuchElementException.
    ISchemaMapper throwingMapper = mock(ISchemaMapper.class);
    when(throwingMapper.getSpannerColumnName("", "t", "col1"))
        .thenThrow(new NoSuchElementException("Not found"));
    assertTrue(
        DMLGeneratorUtils.getPkColumnBindings(
                throwingMapper,
                spannerTable,
                singlePkTable,
                new JSONObject(),
                new JSONObject(),
                "+00:00",
                null,
                null,
                null)
            .isEmpty());

    // SchemaMapper returns null.
    ISchemaMapper nullNameMapper = mock(ISchemaMapper.class);
    when(nullNameMapper.getSpannerColumnName("", "t", "col1")).thenReturn(null);
    assertTrue(
        DMLGeneratorUtils.getPkColumnBindings(
                nullNameMapper,
                spannerTable,
                singlePkTable,
                new JSONObject(),
                new JSONObject(),
                "+00:00",
                null,
                null,
                null)
            .isEmpty());

    // Spanner DDL lacks the mapped column.
    ISchemaMapper missingDefMapper = mock(ISchemaMapper.class);
    when(missingDefMapper.getSpannerColumnName("", "t", "col1")).thenReturn("missing_spanner_col");
    assertTrue(
        DMLGeneratorUtils.getPkColumnBindings(
                missingDefMapper,
                spannerTable,
                singlePkTable,
                new JSONObject(),
                new JSONObject(),
                "+00:00",
                null,
                null,
                null)
            .isEmpty());

    // Composite PK where one PK column fails to map skips only the unmapped column.
    SourceTable compositePkTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("col1", "text", false), pgCol("col2", "text", false)))
            .primaryKeyColumns(ImmutableList.of("col1", "col2"))
            .build();
    ISchemaMapper partialMapper = mock(ISchemaMapper.class);
    when(partialMapper.getSpannerColumnName("", "t", "col1")).thenReturn("col1");
    when(partialMapper.getSpannerColumnName("", "t", "col2")).thenReturn(null);
    JSONObject keyValues = new JSONObject().put("col1", "val1");

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getPkColumnBindings(
            partialMapper,
            spannerTable,
            compositePkTable,
            new JSONObject(),
            keyValues,
            "+00:00",
            null,
            (sc, src, json, tz) ->
                ColumnBinding.of(PreparedStatementValue.ofString(json.getString(sc.name()))),
            (src, val) -> ColumnBinding.ofNull(Types.NULL));

    assertEquals(1, bindings.size());
    assertEquals(ColumnBinding.of(PreparedStatementValue.ofString("val1")), bindings.get("col1"));
    assertFalse(bindings.containsKey("col2"));
  }

  @Test
  public void testGetColumnBindings_CustomNullBindingMapperAndNullJsonInputs() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("c1")
            .string()
            .max()
            .endColumn()
            .endTable()
            .build()
            .table("t");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(ImmutableList.of(pgCol("c1", "numeric", false)))
            .primaryKeyColumns(ImmutableList.of())
            .build();
    ISchemaMapper schemaMapper = identityMapper("t", "c1");

    // Null JSON objects return an empty map without NPE.
    Map<String, ColumnBinding> empty =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper, spannerTable, sourceTable, null, null, "+00:00", null, null, null);
    assertTrue(empty.isEmpty());

    // Custom NullValueBindingMapper supplies dialect-specific NULL bindings.
    JSONObject newValues = new JSONObject().put("c1", JSONObject.NULL);
    ColumnBinding customNull = ColumnBinding.ofNull("?::timestamptz", Types.NULL);
    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValues,
            null,
            "+00:00",
            null,
            null,
            null,
            sourceCol -> customNull);
    assertEquals(customNull, bindings.get("c1"));
  }

  @Test
  public void testGetColumnBindings_NormalValuesCustomOverrideUnmappedAndOrderPreserved() {
    Table spannerTable =
        Ddl.builder()
            .createTable("t")
            .column("id")
            .int64()
            .endColumn()
            .column("c1")
            .string()
            .max()
            .endColumn()
            .column("c2")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build()
            .table("t");
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("t")
            .columns(
                ImmutableList.of(
                    pgCol("id", "bigint", false),
                    pgCol("c1", "text", false),
                    pgCol("unmapped_col", "text", false),
                    pgCol("c2", "text", false)))
            .primaryKeyColumns(ImmutableList.of("id"))
            .build();
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    when(schemaMapper.getSpannerColumnName("", "t", "c1")).thenReturn("c1");
    when(schemaMapper.getSpannerColumnName("", "t", "c2")).thenReturn("c2");
    when(schemaMapper.getSpannerColumnName("", "t", "unmapped_col"))
        .thenThrow(new NoSuchElementException("unmapped"));

    JSONObject newValues = new JSONObject().put("c1", "from-spanner").put("c2", "ignored");
    Map<String, Object> custom = new HashMap<>();
    custom.put("c2", "from-custom");

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValues,
            null,
            "+00:00",
            custom,
            (spCol, srcCol, vals, tz) ->
                ColumnBinding.of(PreparedStatementValue.ofString(vals.getString(spCol.name()))),
            (srcCol, val) ->
                ColumnBinding.of(PreparedStatementValue.ofString(String.valueOf(val))));

    assertEquals(Arrays.asList("c1", "c2"), new ArrayList<>(bindings.keySet()));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.ofString("from-spanner")), bindings.get("c1"));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.ofString("from-custom")), bindings.get("c2"));
  }

  @Test
  public void testNonFiniteHelpers() {
    JSONObject json =
        new JSONObject()
            .put("nan_str", "NaN")
            .put("inf_str", " Infinity ")
            .put("pinf_str", "+Infinity")
            .put("ninf_str", "-Infinity")
            .put("finite_num", 42.5)
            .put("normal_str", "hello");

    assertEquals("NaN", DMLGeneratorUtils.getNonFiniteText(json, "nan_str"));
    assertEquals("Infinity", DMLGeneratorUtils.getNonFiniteText(json, "inf_str"));
    assertEquals("+Infinity", DMLGeneratorUtils.getNonFiniteText(json, "pinf_str"));
    assertEquals("-Infinity", DMLGeneratorUtils.getNonFiniteText(json, "ninf_str"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(json, "finite_num"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(json, "normal_str"));

    assertTrue(DMLGeneratorUtils.isNonFiniteLiteral(" -Infinity "));
    assertTrue(DMLGeneratorUtils.isNonFiniteLiteral("+Infinity"));
    assertTrue(DMLGeneratorUtils.isNonFiniteLiteral("nan"));
    assertFalse(DMLGeneratorUtils.isNonFiniteLiteral("42"));
    assertFalse(DMLGeneratorUtils.isNonFiniteLiteral(null));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.NUMERIC));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.PG_NUMERIC));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.FLOAT32));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.FLOAT64));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.PG_FLOAT4));
    assertTrue(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.PG_FLOAT8));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.INT64));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.STRING));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.BOOL));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.DATE));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.BYTES));
    assertFalse(DMLGeneratorUtils.isFloatOrNumeric(Type.Code.UUID));
  }

  @Test
  public void testGetSpannerStringValue_PreservesNumericDecimalTextAndFormatsTypes() {
    // Parse raw JSON so org.json produces BigDecimal for decimal numbers (matching live streams).
    JSONObject parsedJson =
        new JSONObject("{\"parsed_small_num\": 0.0000001, \"parsed_flt\": 42.5}");
    JSONObject json =
        new JSONObject()
            .put("small_num_str", "0.0000001")
            .put("small_num_json", 0.0000001d)
            .put("float_num_json", 1.1f)
            .put("nan_str", "NaN")
            .put("finite_float", 42.5)
            .put("bool_col", true)
            .put("json_num", 42)
            .put("str_arr", new JSONArray(new String[] {"a", "b"}))
            .put("int_arr", new JSONArray(new int[] {1, 2}))
            .put("pg_str_arr", new JSONArray(new String[] {"x", "y"}));

    // GoogleSQL NUMERIC and PG_NUMERIC string values preserve exact text (never reformatted to
    // 1E-7); parsed BigDecimal and programmatic Double/Float use plain decimal representation.
    assertEquals(
        "0.0000001",
        DMLGeneratorUtils.getSpannerStringValue(Type.numeric(), json, "small_num_str"));
    assertEquals(
        "0.0000001",
        DMLGeneratorUtils.getSpannerStringValue(Type.pgNumeric(), json, "small_num_str"));
    assertEquals(
        "0.0000001",
        DMLGeneratorUtils.getSpannerStringValue(Type.numeric(), parsedJson, "parsed_small_num"));
    assertEquals(
        "0.0000001",
        DMLGeneratorUtils.getSpannerStringValue(Type.numeric(), json, "small_num_json"));
    assertEquals(
        "1.1", DMLGeneratorUtils.getSpannerStringValue(Type.numeric(), json, "float_num_json"));
    assertEquals("NaN", DMLGeneratorUtils.getSpannerStringValue(Type.pgNumeric(), json, "nan_str"));

    assertEquals("NaN", DMLGeneratorUtils.getSpannerStringValue(Type.float64(), json, "nan_str"));
    assertEquals(
        "42.5", DMLGeneratorUtils.getSpannerStringValue(Type.float64(), json, "finite_float"));
    assertEquals(
        "42.5", DMLGeneratorUtils.getSpannerStringValue(Type.float64(), parsedJson, "parsed_flt"));
    assertEquals("true", DMLGeneratorUtils.getSpannerStringValue(Type.bool(), json, "bool_col"));
    assertEquals("42", DMLGeneratorUtils.getSpannerStringValue(Type.int64(), json, "json_num"));
    assertEquals(
        "a,b", DMLGeneratorUtils.getSpannerStringValue(Type.array(Type.string()), json, "str_arr"));
    assertEquals(
        "[1,2]",
        DMLGeneratorUtils.getSpannerStringValue(Type.array(Type.int64()), json, "int_arr"));
    assertEquals(
        "x,y",
        DMLGeneratorUtils.getSpannerStringValue(
            Type.pgArray(Type.pgVarchar()), json, "pg_str_arr"));
    assertEquals(
        "x,y",
        DMLGeneratorUtils.getSpannerStringValue(Type.pgArray(Type.pgText()), json, "pg_str_arr"));
    assertEquals("ab", DMLGeneratorUtils.removeNullBytes("a\u0000b"));
    assertNull(DMLGeneratorUtils.removeNullBytes(null));
  }

  private static SourceColumn pgCol(String name, String type, boolean isGenerated) {
    return SourceColumn.builder(SourceDatabaseType.POSTGRESQL)
        .name(name)
        .type(type)
        .isGenerated(isGenerated)
        .build();
  }

  private static ISchemaMapper identityMapper(String tableName, String... columns) {
    ISchemaMapper mapper = mock(ISchemaMapper.class);
    for (String col : columns) {
      when(mapper.getSpannerColumnName("", tableName, col)).thenReturn(col);
    }
    return mapper;
  }
}
