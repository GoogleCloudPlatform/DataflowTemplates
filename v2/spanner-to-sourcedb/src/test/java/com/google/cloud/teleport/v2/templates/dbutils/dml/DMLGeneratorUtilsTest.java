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
  public void testGetColumnValuesNullCustomValue() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn customCol = mockSourceColumn("legacy");
    when(sourceTable.name()).thenReturn("t");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of());
    when(sourceTable.columns()).thenReturn(ImmutableList.of(customCol));
    Map<String, Object> customValues = new HashMap<>();
    customValues.put("legacy", null);

    Map<String, String> response =
        DMLGeneratorUtils.getColumnValues(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject(),
            "+00:00",
            customValues,
            (spannerColDef, sourceColDef, valuesJson, offset, params) -> "unused",
            null);

    // A null custom transformation value is returned as a null (NULL) column value.
    assertTrue(response.containsKey("legacy"));
    assertNull(response.get("legacy"));
  }

  @Test
  public void testGetColumnBindings() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn pkCol = mockSourceColumn("id");
    SourceColumn valueCol = mockSourceColumn("name");
    SourceColumn nullCol = mockSourceColumn("nickname");
    SourceColumn customCol = mockSourceColumn("full_name");
    SourceColumn customNullCol = mockSourceColumn("legacy");
    SourceColumn generatedCol = mockSourceColumn("gen");
    when(generatedCol.isGenerated()).thenReturn(true);
    SourceColumn unmappedCol = mockSourceColumn("unmapped");

    when(sourceTable.name()).thenReturn("t");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("id"));
    when(sourceTable.columns())
        .thenReturn(
            ImmutableList.of(
                pkCol, valueCol, nullCol, customCol, customNullCol, generatedCol, unmappedCol));
    Column nameCol = mockSpannerColumn(schemaMapper, spannerTable, "name");
    mockSpannerColumn(schemaMapper, spannerTable, "nickname");
    when(schemaMapper.getSpannerColumnName("", "t", "unmapped"))
        .thenThrow(new NoSuchElementException());

    JSONObject newValuesJson = new JSONObject("{\"name\":\"a'b\",\"nickname\":null}");
    Map<String, Object> customValues = new HashMap<>();
    customValues.put("full_name", "x y");
    customValues.put("legacy", null);

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            newValuesJson,
            new JSONObject(),
            "+05:30",
            customValues,
            (spannerColDef, sourceColDef, valuesJson, offset) -> {
              assertEquals(nameCol, spannerColDef);
              assertEquals("+05:30", offset);
              return ColumnBinding.of(
                  PreparedStatementValue.ofString(valuesJson.getString(spannerColDef.name())));
            },
            (sourceColDef, customValue) ->
                ColumnBinding.of(
                    "F(?)",
                    ImmutableList.of(
                        PreparedStatementValue.ofString(
                            customValue == null ? null : customValue.toString()))));

    assertEquals(
        ImmutableList.of("name", "nickname", "full_name", "legacy"),
        ImmutableList.copyOf(bindings.keySet()));
    assertEquals(ColumnBinding.of(PreparedStatementValue.ofString("a'b")), bindings.get("name"));
    // NULL values use the default NULL binding of the mapper.
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL)), bindings.get("nickname"));
    assertEquals(
        ColumnBinding.of("F(?)", ImmutableList.of(PreparedStatementValue.ofString("x y"))),
        bindings.get("full_name"));
    assertEquals(
        ColumnBinding.of("F(?)", ImmutableList.of(PreparedStatementValue.ofString(null))),
        bindings.get("legacy"));
    assertFalse(bindings.containsKey("gen"));
    assertFalse(bindings.containsKey("unmapped"));
  }

  @Test
  public void testGetPkColumnBindings() {
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    Table spannerTable = mock(Table.class);
    SourceTable sourceTable = mock(SourceTable.class);
    SourceColumn idCol = mockSourceColumn("id");
    SourceColumn tenantCol = mockSourceColumn("tenant");
    when(sourceTable.name()).thenReturn("t");
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of("tenant", "id"));
    when(sourceTable.column("id")).thenReturn(idCol);
    when(sourceTable.column("tenant")).thenReturn(tenantCol);
    mockSpannerColumn(schemaMapper, spannerTable, "id");
    mockSpannerColumn(schemaMapper, spannerTable, "tenant");

    DMLGeneratorUtils.ColumnBindingMapper mapper =
        new DMLGeneratorUtils.ColumnBindingMapper() {
          @Override
          public ColumnBinding getColumnBinding(
              Column spannerColDef,
              SourceColumn sourceColDef,
              JSONObject valuesJson,
              String offset) {
            return ColumnBinding.of(
                PreparedStatementValue.ofLong(valuesJson.getLong(spannerColDef.name())));
          }

          @Override
          public ColumnBinding getNullColumnBinding(
              Column spannerColDef, SourceColumn sourceColDef) {
            return ColumnBinding.of(PreparedStatementValue.nullValue(Types.BIGINT));
          }
        };

    Map<String, ColumnBinding> bindings =
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject("{\"id\":7,\"tenant\":null}"),
            "+00:00",
            null,
            mapper,
            (sourceColDef, customValue) -> {
              throw new AssertionError("no custom values");
            });

    assertEquals(ImmutableList.of("tenant", "id"), ImmutableList.copyOf(bindings.keySet()));
    assertEquals(
        ColumnBinding.of(PreparedStatementValue.nullValue(Types.BIGINT)), bindings.get("tenant"));
    assertEquals(ColumnBinding.of(PreparedStatementValue.ofLong(7L)), bindings.get("id"));

    // A primary key column missing from the record cannot be resolved.
    assertNull(
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            new JSONObject(),
            new JSONObject("{\"id\":7}"),
            "+00:00",
            null,
            mapper,
            (sourceColDef, customValue) -> null));
  }

  @Test
  public void testGetSpannerValueAsString() {
    JSONObject values =
        new JSONObject(
            "{\"f\":1.5E-7,\"n\":\"NaN\",\"inf\":\"-Infinity\",\"num\":\"123.450\","
                + "\"b\":true,\"arr\":[\"x\",\"y\"],\"s\":\"text\"}");
    assertEquals("1.5E-7", DMLGeneratorUtils.getSpannerValueAsString(Type.float64(), values, "f"));
    assertEquals("NaN", DMLGeneratorUtils.getSpannerValueAsString(Type.float64(), values, "n"));
    assertEquals(
        "-Infinity", DMLGeneratorUtils.getSpannerValueAsString(Type.float32(), values, "inf"));
    assertEquals(
        "123.450", DMLGeneratorUtils.getSpannerValueAsString(Type.pgNumeric(), values, "num"));
    // GoogleSQL NUMERIC values are written as the change stream string.
    assertEquals(
        "123.450", DMLGeneratorUtils.getSpannerValueAsString(Type.numeric(), values, "num"));
    assertEquals("true", DMLGeneratorUtils.getSpannerValueAsString(Type.bool(), values, "b"));
    assertEquals(
        "x,y", DMLGeneratorUtils.getSpannerValueAsString(Type.array(Type.string()), values, "arr"));
    assertEquals("text", DMLGeneratorUtils.getSpannerValueAsString(Type.string(), values, "s"));
  }

  @Test
  public void testGetNonFiniteText() {
    JSONObject values =
        new JSONObject("{\"a\":\"NaN\",\"b\":\" infinity \",\"c\":\"1.5\",\"d\":2.5}");
    assertEquals("NaN", DMLGeneratorUtils.getNonFiniteText(values, "a"));
    assertEquals("infinity", DMLGeneratorUtils.getNonFiniteText(values, "b"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(values, "c"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(values, "d"));
  }

  @Test
  public void testGetSpannerValueAsStringPostgresTypes() {
    JSONObject values =
        new JSONObject(
            "{\"f4\":1.25,\"f8\":\"Infinity\",\"b\":false,\"v\":[\"x\",\"y\"],"
                + "\"t\":[\"z\"],\"i\":[1,2]}");
    assertEquals("1.25", DMLGeneratorUtils.getSpannerValueAsString(Type.pgFloat4(), values, "f4"));
    assertEquals(
        "Infinity", DMLGeneratorUtils.getSpannerValueAsString(Type.pgFloat8(), values, "f8"));
    assertEquals("false", DMLGeneratorUtils.getSpannerValueAsString(Type.pgBool(), values, "b"));
    assertEquals(
        "x,y",
        DMLGeneratorUtils.getSpannerValueAsString(Type.pgArray(Type.pgVarchar()), values, "v"));
    assertEquals(
        "z", DMLGeneratorUtils.getSpannerValueAsString(Type.pgArray(Type.pgText()), values, "t"));
    // Non-string arrays are not joined.
    assertFalse(DMLGeneratorUtils.isStringArray(Type.array(Type.int64())));
    assertFalse(DMLGeneratorUtils.isStringArray(Type.pgArray(Type.pgInt8())));
    assertFalse(DMLGeneratorUtils.isFloatOrPgNumeric(Type.numeric().getCode()));
    assertFalse(DMLGeneratorUtils.isFloatOrPgNumeric(Type.int64().getCode()));
  }

  @Test
  public void testGetNonFiniteTextForDoubleAndFloatValues() {
    // JSONObject rejects non-finite numbers in put(), so the values are returned by a mock.
    JSONObject values = mock(JSONObject.class);
    when(values.get("d")).thenReturn(Double.NEGATIVE_INFINITY);
    when(values.get("f")).thenReturn(Float.NaN);
    when(values.get("finite")).thenReturn(1.5d);
    assertEquals("-Infinity", DMLGeneratorUtils.getNonFiniteText(values, "d"));
    assertEquals("NaN", DMLGeneratorUtils.getNonFiniteText(values, "f"));
    assertNull(DMLGeneratorUtils.getNonFiniteText(values, "finite"));
  }

  @Test
  public void testIsNonFiniteTrimmed() {
    assertTrue(DMLGeneratorUtils.isNonFiniteTrimmed("NaN"));
    assertTrue(DMLGeneratorUtils.isNonFiniteTrimmed("nan"));
    assertTrue(DMLGeneratorUtils.isNonFiniteTrimmed("Infinity"));
    assertTrue(DMLGeneratorUtils.isNonFiniteTrimmed("+Infinity"));
    assertTrue(DMLGeneratorUtils.isNonFiniteTrimmed("-INFINITY"));
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed(""));
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed("123"));
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed("inf"));
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed("*Infinity"));
    // Only ASCII spellings match; the Turkish dotless (U+0131) and dotted (U+0130) i do not.
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed("\u0131nf\u0131n\u0131ty"));
    assertFalse(DMLGeneratorUtils.isNonFiniteTrimmed("\u0130nfinity"));
  }

  @Test
  public void testNormalizeSourceType() {
    assertEquals("", DMLGeneratorUtils.normalizeSourceType(null));
    assertEquals("", DMLGeneratorUtils.normalizeSourceType("  "));
    assertEquals("varchar", DMLGeneratorUtils.normalizeSourceType(" VARCHAR "));
    assertEquals(
        "timestamp with time zone",
        DMLGeneratorUtils.normalizeSourceType("TIMESTAMP WITH TIME ZONE"));
  }

  @Test
  public void testRemoveNullBytes() {
    assertEquals("abc", DMLGeneratorUtils.removeNullBytes("a\u0000b\u0000c"));
    assertEquals("plain", DMLGeneratorUtils.removeNullBytes("plain"));
    assertEquals("", DMLGeneratorUtils.removeNullBytes("\u0000"));
  }

  @Test
  public void testTrimUtcSuffix() {
    assertEquals("2024-01-01T12:34:56", DMLGeneratorUtils.trimUtcSuffix("2024-01-01T12:34:56Z"));
    assertEquals("2024-01-01T12:34:56", DMLGeneratorUtils.trimUtcSuffix("2024-01-01T12:34:56z"));
    assertEquals("2024-01-01 12:34:56", DMLGeneratorUtils.trimUtcSuffix("2024-01-01 12:34:56"));
    assertEquals("", DMLGeneratorUtils.trimUtcSuffix(""));
  }

  private static SourceColumn mockSourceColumn(String name) {
    SourceColumn column = mock(SourceColumn.class);
    when(column.name()).thenReturn(name);
    when(column.isGenerated()).thenReturn(false);
    return column;
  }

  private static Column mockSpannerColumn(
      ISchemaMapper schemaMapper, Table spannerTable, String name) {
    Column column = mock(Column.class);
    when(column.name()).thenReturn(name);
    when(schemaMapper.getSpannerColumnName("", "t", name)).thenReturn(name);
    when(spannerTable.column(name)).thenReturn(column);
    return column;
  }
}
