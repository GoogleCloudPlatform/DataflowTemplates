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
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.common.collect.ImmutableList;
import java.sql.Types;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;

public class DMLGeneratorUtilsTest {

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
  public void testGetColumnBindings_NullJsonAndNullCustomTransformation() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn pkCol = mock(SourceColumn.class);
    SourceColumn nullJsonCol = mock(SourceColumn.class);
    SourceColumn customNullCol = mock(SourceColumn.class);
    SourceColumn genCol = mock(SourceColumn.class);
    Column spannerNullCol = mock(Column.class);

    when(sourceTable.name()).thenReturn("src_table");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("pk"));
    when(sourceTable.columns())
        .thenReturn(ImmutableList.of(pkCol, nullJsonCol, customNullCol, genCol));
    when(pkCol.name()).thenReturn("pk");
    when(nullJsonCol.name()).thenReturn("null_col");
    when(nullJsonCol.isGenerated()).thenReturn(false);
    when(customNullCol.name()).thenReturn("custom_col");
    when(customNullCol.isGenerated()).thenReturn(false);
    when(genCol.name()).thenReturn("gen_col");
    when(genCol.isGenerated()).thenReturn(true);

    when(schemaMapper.getSpannerColumnName("", "src_table", "null_col")).thenReturn("s_null_col");
    when(spannerTable.column("s_null_col")).thenReturn(spannerNullCol);
    when(spannerNullCol.name()).thenReturn("s_null_col");

    JSONObject newValuesJson = new JSONObject();
    newValuesJson.put("s_null_col", JSONObject.NULL);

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
            (src, val) -> ColumnBinding.of(PreparedStatementValue.fromObject(val)));

    assertEquals(2, bindings.size());
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL)), bindings.get("null_col"));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL)), bindings.get("custom_col"));
    assertFalse(bindings.containsKey("pk"));
    assertFalse(bindings.containsKey("gen_col"));
  }

  @Test
  public void testGetPkColumnBindings_CustomNullAndGeneratedPk() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn pkCustom = mock(SourceColumn.class);
    SourceColumn pkGen = mock(SourceColumn.class);
    SourceColumn nonPk = mock(SourceColumn.class);
    Column spannerNonPk = mock(Column.class);

    when(sourceTable.name()).thenReturn("src_table");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("pk_custom", "pk_gen"));
    when(sourceTable.column("pk_custom")).thenReturn(pkCustom);
    when(sourceTable.column("pk_gen")).thenReturn(pkGen);
    when(sourceTable.columns()).thenReturn(ImmutableList.of(pkCustom, pkGen, nonPk));

    when(pkCustom.name()).thenReturn("pk_custom");
    when(pkCustom.isGenerated()).thenReturn(false);
    when(pkGen.name()).thenReturn("pk_gen");
    when(pkGen.isGenerated()).thenReturn(true);
    when(nonPk.name()).thenReturn("non_pk");
    when(nonPk.isGenerated()).thenReturn(false);

    when(schemaMapper.getSpannerColumnName("", "src_table", "non_pk")).thenReturn("s_non_pk");
    when(spannerTable.column("s_non_pk")).thenReturn(spannerNonPk);
    when(spannerNonPk.name()).thenReturn("s_non_pk");

    JSONObject newValuesJson = new JSONObject();
    newValuesJson.put("s_non_pk", "hello");
    Map<String, Object> customResp = new HashMap<>();
    customResp.put("pk_custom", null);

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
            (src, val) -> ColumnBinding.of(PreparedStatementValue.fromObject(val)));

    assertEquals(2, bindings.size());
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL)), bindings.get("pk_custom"));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.ofString("hello")), bindings.get("non_pk"));
  }

  @Test
  public void testGetPkColumnBindings_MissingSourceColOrMissingJsonReturnsNull() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);

    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("pk"));
    when(sourceTable.column("pk")).thenReturn(null);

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

    SourceColumn pkCol = mock(SourceColumn.class);
    Column spannerCol = mock(Column.class);
    when(sourceTable.name()).thenReturn("t");
    when(sourceTable.column("pk")).thenReturn(pkCol);
    when(pkCol.isGenerated()).thenReturn(false);
    when(schemaMapper.getSpannerColumnName("", "t", "pk")).thenReturn("s_pk");
    when(spannerTable.column("s_pk")).thenReturn(spannerCol);
    when(spannerCol.name()).thenReturn("s_pk");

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
  public void testNonFiniteAndStringHelpers() {
    JSONObject json = new JSONObject();
    json.put("nan_str", "NaN");
    json.put("inf_str", " Infinity ");
    json.put("ninf_str", "-Infinity");
    json.put("finite_num", 42.5);
    json.put("normal_str", "hello");
    json.put("bool_col", true);
    json.put("arr_col", new JSONArray(new String[] {"a", "b"}));

    assertEquals("NaN", DMLGeneratorUtils.getNonFiniteText(json, "nan_str"));
    assertEquals("Infinity", DMLGeneratorUtils.getNonFiniteText(json, "inf_str"));
    assertEquals("-Infinity", DMLGeneratorUtils.getNonFiniteText(json, "ninf_str"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(json, "finite_num"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(json, "normal_str"));

    assertEquals("NaN", DMLGeneratorUtils.getSpannerStringValue(Type.float64(), json, "nan_str"));
    assertEquals(
        "42.5", DMLGeneratorUtils.getSpannerStringValue(Type.float64(), json, "finite_num"));
    assertEquals("true", DMLGeneratorUtils.getSpannerStringValue(Type.bool(), json, "bool_col"));
    assertEquals(
        "a,b", DMLGeneratorUtils.getSpannerStringValue(Type.array(Type.string()), json, "arr_col"));
    assertEquals("ab", DMLGeneratorUtils.removeNullBytes("a\u0000b"));
    assertTrue(DMLGeneratorUtils.isNumeric(Type.Code.NUMERIC));
    assertTrue(DMLGeneratorUtils.isNumeric(Type.Code.PG_NUMERIC));
    assertTrue(DMLGeneratorUtils.isFloat(Type.Code.FLOAT64));
    assertTrue(DMLGeneratorUtils.isFloat(Type.Code.PG_FLOAT4));
    assertTrue(DMLGeneratorUtils.isNonFiniteLiteral(" -Infinity "));
    assertFalse(DMLGeneratorUtils.isNonFiniteLiteral("42"));
    assertFalse(DMLGeneratorUtils.isNonFiniteLiteral(null));

    // Non-finite numeric Java objects (Double/Float) and JSON numbers/PG arrays.
    JSONObject mockNonFiniteJson = mock(JSONObject.class);
    when(mockNonFiniteJson.get("double_nan")).thenReturn(Double.NaN);
    when(mockNonFiniteJson.get("float_inf")).thenReturn(Float.POSITIVE_INFINITY);
    JSONObject extra = new JSONObject();
    extra.put("json_num", 42);
    extra.put("int_arr", new JSONArray(new int[] {1, 2}));
    extra.put("pg_str_arr", new JSONArray(new String[] {"x", "y"}));

    assertEquals("NaN", DMLGeneratorUtils.getNonFiniteText(mockNonFiniteJson, "double_nan"));
    assertEquals("Infinity", DMLGeneratorUtils.getNonFiniteText(mockNonFiniteJson, "float_inf"));
    assertEquals("42", DMLGeneratorUtils.getSpannerStringValue(Type.int64(), extra, "json_num"));
    assertEquals(
        "[1,2]",
        DMLGeneratorUtils.getSpannerStringValue(Type.array(Type.int64()), extra, "int_arr"));
    assertEquals(
        "x,y",
        DMLGeneratorUtils.getSpannerStringValue(
            Type.pgArray(Type.pgVarchar()), extra, "pg_str_arr"));
    assertEquals(
        "x,y",
        DMLGeneratorUtils.getSpannerStringValue(Type.pgArray(Type.pgText()), extra, "pg_str_arr"));
  }

  @Test
  public void testGetColumnBindings_CustomNullBindingMapperAndNullJsonInputs() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn col = mock(SourceColumn.class);
    Column spannerCol = mock(Column.class);

    when(sourceTable.name()).thenReturn("t");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of());
    when(sourceTable.columns()).thenReturn(ImmutableList.of(col));
    when(col.name()).thenReturn("c1");
    when(col.isGenerated()).thenReturn(false);
    when(schemaMapper.getSpannerColumnName("", "t", "c1")).thenReturn("s_c1");
    when(spannerTable.column("s_c1")).thenReturn(spannerCol);
    when(spannerCol.name()).thenReturn("s_c1");

    // Null JSON objects should not throw NPE.
    Map<String, ColumnBinding> empty =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper, spannerTable, sourceTable, null, null, "+00:00", null, null, null);
    assertTrue(empty.isEmpty());

    // Custom nullBindingMapper allows dialects like Oracle/SQL Server to supply typed NULLs.
    JSONObject newValues = new JSONObject();
    newValues.put("s_c1", JSONObject.NULL);
    ColumnBinding customNull =
        ColumnBinding.of(
            "CAST(? AS NUMBER)", ImmutableList.of(PreparedStatementValue.nullValue(Types.NUMERIC)));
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
}
