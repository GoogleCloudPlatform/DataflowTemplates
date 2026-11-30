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

import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.common.collect.ImmutableSet;
import java.sql.Types;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utilities for generating DML statements securely and uniformly. */
public class DMLGeneratorUtils {
  private static final Logger LOG = LoggerFactory.getLogger(DMLGeneratorUtils.class);

  /** Lower-cased text of non-finite float / numeric values in Spanner change streams. */
  private static final ImmutableSet<String> NON_FINITE_VALUES =
      ImmutableSet.of("nan", "infinity", "+infinity", "-infinity");

  @FunctionalInterface
  public interface ColumnValueMapper {
    String getMappedColumnValue(
        Column spannerColDef,
        SourceColumn sourceColDef,
        JSONObject valuesJson,
        String sourceDbTimezoneOffset,
        List<Object> preparedStatementParameters);
  }

  /** Maps a non-null Spanner column value to a {@link ColumnBinding}. */
  @FunctionalInterface
  public interface ColumnBindingMapper {
    ColumnBinding getMappedColumnBinding(
        Column spannerColDef,
        SourceColumn sourceColDef,
        JSONObject valuesJson,
        String sourceDbTimezoneOffset);
  }

  /**
   * Maps a custom transformation output value (possibly {@code null}) to a {@link ColumnBinding}.
   */
  @FunctionalInterface
  public interface CustomValueBindingMapper {
    ColumnBinding getCustomValueBinding(SourceColumn sourceColDef, @Nullable Object customValue);
  }

  public static String convertBase64ToRawHex(String base64EncodedString) {
    if (base64EncodedString == null) {
      return null;
    }
    if (StringUtils.isEmpty(base64EncodedString)) {
      return "";
    }
    try {
      byte[] decodedBytes = Base64.getDecoder().decode(base64EncodedString);
      StringBuilder hexStringBuilder = new StringBuilder(decodedBytes.length * 2);
      for (byte b : decodedBytes) {
        hexStringBuilder.append(String.format("%02x", b & 0xFF));
      }
      return hexStringBuilder.toString();
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Invalid Base64 encoded string provided: " + e.getMessage(), e);
    }
  }

  public static Map<String, String> getColumnValues(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      Map<String, Object> customTransformationResponse,
      ColumnValueMapper columnValueMapper,
      List<Object> preparedStatementParameters) {
    Map<String, String> response = new java.util.LinkedHashMap<>();

    List<String> sourcePKs = sourceTable.primaryKeyColumns();
    Set<String> customTransformColumns = null;
    if (customTransformationResponse != null) {
      customTransformColumns = customTransformationResponse.keySet();
    }
    for (SourceColumn sourceColDef : sourceTable.columns()) {
      String colName = sourceColDef.name();
      if (sourcePKs.contains(colName)) {
        continue; // we only need non-primary keys
      }
      if (sourceColDef.isGenerated()) {
        continue;
      }
      if (customTransformColumns != null && customTransformColumns.contains(colName)) {
        response.put(colName, customTransformationResponse.get(colName).toString());
        continue;
      }
      String spannerColumnName = "";
      try {
        spannerColumnName = schemaMapper.getSpannerColumnName("", sourceTable.name(), colName);
      } catch (NoSuchElementException e) {
        continue;
      }
      Column spannerColDef = spannerTable.column(spannerColumnName);
      if (spannerColDef == null) {
        continue;
      }
      String columnValue = "";
      String actualColName = spannerColDef.name();
      if (keyValuesJson.has(actualColName)) {
        if (keyValuesJson.isNull(actualColName)) {
          response.put(colName, null);
          continue;
        }
        columnValue =
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                keyValuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters);
      } else if (newValuesJson.has(actualColName)) {
        if (newValuesJson.isNull(actualColName)) {
          response.put(colName, null);
          continue;
        }
        columnValue =
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                newValuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters);
      } else {
        continue;
      }

      response.put(colName, columnValue);
    }

    return response;
  }

  public static Map<String, String> getPkColumnValues(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      Map<String, Object> customTransformationResponse,
      ColumnValueMapper columnValueMapper,
      List<Object> preparedStatementParameters) {
    Map<String, String> response = new java.util.LinkedHashMap<>();

    List<String> sourcePKs = sourceTable.primaryKeyColumns();
    Set<String> customTransformColumns = null;
    if (customTransformationResponse != null) {
      customTransformColumns = customTransformationResponse.keySet();
    }

    boolean doesGeneratedColumnExist = false;

    for (int i = 0; i < sourcePKs.size(); i++) {
      String sourceColName = sourcePKs.get(i);
      SourceColumn sourceColDef = sourceTable.column(sourceColName);
      if (sourceColDef == null) {
        LOG.warn(
            "The source column definition for {} was not found in source schema", sourceColName);
        return null;
      }

      if (sourceColDef.isGenerated()) {
        doesGeneratedColumnExist = true;
        continue;
      }

      if (customTransformColumns != null && customTransformColumns.contains(sourceColName)) {
        response.put(sourceColName, customTransformationResponse.get(sourceColName).toString());
        continue;
      }

      String spannerColName = "";
      try {
        spannerColName = schemaMapper.getSpannerColumnName("", sourceTable.name(), sourceColName);
      } catch (NoSuchElementException e) {
        continue;
      }
      if (spannerColName == null) {
        continue;
      }
      Column spannerColDef = spannerTable.column(spannerColName);
      if (spannerColDef == null) {
        LOG.warn(
            "The spanner column definition for {} was not found in spanner schema", spannerColName);
        continue;
      }
      String columnValue = "";
      String actualColName = spannerColDef.name();
      if (keyValuesJson.has(actualColName)) {
        if (keyValuesJson.isNull(actualColName)) {
          response.put(sourceColName, null);
          continue;
        }
        columnValue =
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                keyValuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters);
      } else if (newValuesJson.has(actualColName)) {
        if (newValuesJson.isNull(actualColName)) {
          response.put(sourceColName, null);
          continue;
        }
        columnValue =
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                newValuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters);
      } else {
        LOG.warn("The column {} was not found in input record", actualColName);
        return null;
      }

      response.put(sourceColName, columnValue);
    }

    if (doesGeneratedColumnExist) {
      Map<String, String> generatedColumnValues =
          getColumnValues(
              schemaMapper,
              spannerTable,
              sourceTable,
              newValuesJson,
              keyValuesJson,
              sourceDbTimezoneOffset,
              customTransformationResponse,
              columnValueMapper,
              preparedStatementParameters);
      response.putAll(generatedColumnValues);
    }

    return response;
  }

  private static final Function<SourceColumn, ColumnBinding> DEFAULT_NULL_BINDING_MAPPER =
      col -> ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));

  /**
   * Resolves the {@link ColumnBinding} of each non-primary-key source column in source column
   * order, using {@link Types#NULL} for JSON {@code null} values.
   */
  public static Map<String, ColumnBinding> getColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper) {
    return getColumnBindings(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        sourceDbTimezoneOffset,
        customTransformationResponse,
        columnBindingMapper,
        customValueBindingMapper,
        DEFAULT_NULL_BINDING_MAPPER);
  }

  /**
   * Resolves the {@link ColumnBinding} of each non-primary-key source column in source column
   * order. Generated columns and unmapped columns are skipped. Custom transformation outputs
   * (including {@code null}) take precedence over change-stream values and delegate to {@code
   * customValueBindingMapper}; JSON {@code null} values delegate to {@code nullBindingMapper}.
   */
  public static Map<String, ColumnBinding> getColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper,
      Function<SourceColumn, ColumnBinding> nullBindingMapper) {
    Map<String, ColumnBinding> response = new LinkedHashMap<>();

    Set<String> sourcePKs = new HashSet<>(sourceTable.primaryKeyColumns());
    for (SourceColumn sourceColDef : sourceTable.columns()) {
      String colName = sourceColDef.name();
      // Non-PK pass excludes primary keys (resolved separately) and database-generated columns.
      if (sourcePKs.contains(colName) || sourceColDef.isGenerated()) {
        continue;
      }
      // Custom transformation overrides take precedence even when the transformed value is null.
      if (customTransformationResponse != null
          && customTransformationResponse.containsKey(colName)) {
        response.put(
            colName,
            customValueBindingMapper.getCustomValueBinding(
                sourceColDef, customTransformationResponse.get(colName)));
        continue;
      }
      Column spannerColDef =
          resolveSpannerColumn(schemaMapper, spannerTable, sourceTable.name(), colName, false);
      if (spannerColDef == null) {
        continue;
      }
      ColumnBinding binding =
          resolveJsonColumnBinding(
              spannerColDef,
              sourceColDef,
              keyValuesJson,
              newValuesJson,
              sourceDbTimezoneOffset,
              columnBindingMapper,
              nullBindingMapper);
      if (binding != null) {
        response.put(colName, binding);
      }
    }

    return response;
  }

  /**
   * Resolves the {@link ColumnBinding} of each primary key source column, using {@link Types#NULL}
   * for JSON {@code null} values.
   */
  @Nullable
  public static Map<String, ColumnBinding> getPkColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper) {
    return getPkColumnBindings(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        sourceDbTimezoneOffset,
        customTransformationResponse,
        columnBindingMapper,
        customValueBindingMapper,
        DEFAULT_NULL_BINDING_MAPPER);
  }

  /**
   * Resolves the {@link ColumnBinding} of each primary key source column (plus all non-primary-key
   * columns if the primary key contains a generated column), or returns {@code null} if a primary
   * key column definition or value cannot be resolved.
   */
  @Nullable
  public static Map<String, ColumnBinding> getPkColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper,
      Function<SourceColumn, ColumnBinding> nullBindingMapper) {
    Map<String, ColumnBinding> response = new LinkedHashMap<>();

    List<String> sourcePKs = sourceTable.primaryKeyColumns();
    boolean doesGeneratedColumnExist = false;

    for (String sourceColName : sourcePKs) {
      SourceColumn sourceColDef = sourceTable.column(sourceColName);
      if (sourceColDef == null) {
        LOG.warn(
            "The source column definition for {} was not found in source schema", sourceColName);
        return null;
      }

      // Generated PK columns cannot be written directly; remember this so we include the source
      // columns needed to identify/compute the row below.
      if (sourceColDef.isGenerated()) {
        doesGeneratedColumnExist = true;
        continue;
      }

      if (customTransformationResponse != null
          && customTransformationResponse.containsKey(sourceColName)) {
        response.put(
            sourceColName,
            customValueBindingMapper.getCustomValueBinding(
                sourceColDef, customTransformationResponse.get(sourceColName)));
        continue;
      }

      Column spannerColDef =
          resolveSpannerColumn(schemaMapper, spannerTable, sourceTable.name(), sourceColName, true);
      if (spannerColDef == null) {
        continue;
      }
      ColumnBinding binding =
          resolveJsonColumnBinding(
              spannerColDef,
              sourceColDef,
              keyValuesJson,
              newValuesJson,
              sourceDbTimezoneOffset,
              columnBindingMapper,
              nullBindingMapper);
      if (binding == null) {
        LOG.warn("The column {} was not found in input record", spannerColDef.name());
        return null;
      }
      response.put(sourceColName, binding);
    }

    // When a PK includes a generated column, the DB derives the PK from non-PK columns, so include
    // all non-PK column bindings here as well (matching legacy getPkColumnValues behavior).
    if (doesGeneratedColumnExist) {
      response.putAll(
          getColumnBindings(
              schemaMapper,
              spannerTable,
              sourceTable,
              newValuesJson,
              keyValuesJson,
              sourceDbTimezoneOffset,
              customTransformationResponse,
              columnBindingMapper,
              customValueBindingMapper,
              nullBindingMapper));
    }

    return response;
  }

  @Nullable
  private static Column resolveSpannerColumn(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      String sourceTableName,
      String sourceColName,
      boolean warnIfMissingInSpanner) {
    String spannerColName;
    try {
      spannerColName = schemaMapper.getSpannerColumnName("", sourceTableName, sourceColName);
    } catch (NoSuchElementException e) {
      // Source-only columns without a Spanner mapping are skipped unless populated by a custom
      // transformation (handled prior to this lookup).
      return null;
    }
    if (spannerColName == null) {
      return null;
    }
    Column spannerColDef = spannerTable.column(spannerColName);
    if (spannerColDef == null && warnIfMissingInSpanner) {
      LOG.warn(
          "The spanner column definition for {} was not found in spanner schema", spannerColName);
    }
    return spannerColDef;
  }

  /**
   * Resolves a column binding from {@code keyValuesJson} (checked first because Spanner always
   * places PK values there) or {@code newValuesJson}, returning {@code null} if absent from both.
   */
  @Nullable
  private static ColumnBinding resolveJsonColumnBinding(
      Column spannerColDef,
      SourceColumn sourceColDef,
      @Nullable JSONObject keyValuesJson,
      @Nullable JSONObject newValuesJson,
      String sourceDbTimezoneOffset,
      ColumnBindingMapper columnBindingMapper,
      Function<SourceColumn, ColumnBinding> nullBindingMapper) {
    String actualColName = spannerColDef.name();
    JSONObject sourceJson;
    if (keyValuesJson != null && keyValuesJson.has(actualColName)) {
      sourceJson = keyValuesJson;
    } else if (newValuesJson != null && newValuesJson.has(actualColName)) {
      sourceJson = newValuesJson;
    } else {
      return null;
    }
    if (sourceJson.isNull(actualColName)) {
      return nullBindingMapper.apply(sourceColDef);
    }
    return columnBindingMapper.getMappedColumnBinding(
        spannerColDef, sourceColDef, sourceJson, sourceDbTimezoneOffset);
  }

  /** Returns true if {@code code} is a Spanner floating-point type (GoogleSQL or PostgreSQL). */
  public static boolean isFloat(Type.Code code) {
    return code == Type.Code.FLOAT64
        || code == Type.Code.FLOAT32
        || code == Type.Code.PG_FLOAT4
        || code == Type.Code.PG_FLOAT8;
  }

  /** Returns true if {@code code} is a Spanner numeric type (GoogleSQL or PostgreSQL). */
  public static boolean isNumeric(Type.Code code) {
    return code == Type.Code.NUMERIC || code == Type.Code.PG_NUMERIC;
  }

  /** Returns true if {@code code} is a Spanner floating-point or numeric type. */
  public static boolean isFloatOrNumeric(Type.Code code) {
    return isFloat(code) || isNumeric(code);
  }

  /** Returns true if {@code colType} is a Spanner array of string/varchar/text elements. */
  public static boolean isStringArray(Type colType) {
    Type.Code code = colType.getCode();
    if (code != Type.Code.ARRAY && code != Type.Code.PG_ARRAY) {
      return false;
    }
    Type elementType = colType.getArrayElementType();
    if (elementType == null) {
      return false;
    }
    Type.Code elementCode = elementType.getCode();
    return (code == Type.Code.ARRAY && elementCode == Type.Code.STRING)
        || (code == Type.Code.PG_ARRAY
            && (elementCode == Type.Code.PG_VARCHAR || elementCode == Type.Code.PG_TEXT));
  }

  /**
   * Returns true if {@code text} (after trimming) is a non-finite float/numeric literal ({@code
   * NaN}, {@code Infinity}, {@code +Infinity}, or {@code -Infinity}).
   */
  public static boolean isNonFiniteLiteral(@Nullable String text) {
    return text != null && NON_FINITE_VALUES.contains(text.trim().toLowerCase(Locale.ROOT));
  }

  /**
   * Returns the text of a non-finite float or numeric value ({@code NaN}, {@code Infinity}, {@code
   * +Infinity}, {@code -Infinity}), which Spanner change streams serialize as JSON strings, or
   * {@code null} if the value is finite or not a non-finite literal.
   */
  @Nullable
  public static String getNonFiniteText(JSONObject valuesJson, String colName) {
    Object value = valuesJson.get(colName);
    if (value instanceof String) {
      String text = ((String) value).trim();
      if (isNonFiniteLiteral(text)) {
        return text;
      }
    } else if (value instanceof Double || value instanceof Float) {
      if (!Double.isFinite(((Number) value).doubleValue())) {
        return value.toString();
      }
    }
    return null;
  }

  /**
   * Returns the canonical string form of a non-null, non-BYTES Spanner value in {@code valuesJson}.
   */
  public static String getSpannerStringValue(Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (isFloatOrNumeric(code)) {
      String nonFiniteText = getNonFiniteText(valuesJson, colName);
      return (nonFiniteText != null) ? nonFiniteText : valuesJson.getBigDecimal(colName).toString();
    }
    if (code == Type.Code.BOOL || code == Type.Code.PG_BOOL) {
      return Boolean.toString(valuesJson.getBoolean(colName));
    }
    if (isStringArray(colType)) {
      return valuesJson.getJSONArray(colName).toList().stream()
          .map(String::valueOf)
          .collect(Collectors.joining(","));
    }
    // Use get() rather than getString() so numeric or structured JSON values do not throw.
    Object raw = valuesJson.get(colName);
    return (raw instanceof String) ? (String) raw : raw.toString();
  }

  /** Strips NUL ({@code \u0000}) bytes from {@code input}. */
  public static String removeNullBytes(String input) {
    return StringUtils.replace(input, "\u0000", "");
  }
}
