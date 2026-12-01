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
import java.math.BigDecimal;
import java.sql.Types;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utilities for resolving Spanner column values and bindings for source-database DML. */
public class DMLGeneratorUtils {
  private static final Logger LOG = LoggerFactory.getLogger(DMLGeneratorUtils.class);

  private static final String HEX_DIGITS = "0123456789abcdef";

  /** Lower-cased text of non-finite float / numeric values in Spanner change streams. */
  private static final ImmutableSet<String> NON_FINITE_VALUES =
      ImmutableSet.of("nan", "infinity", "+infinity", "-infinity");

  private static final NullValueBindingMapper DEFAULT_NULL_BINDING_MAPPER =
      col -> ColumnBinding.ofNull(Types.NULL);

  @FunctionalInterface
  public interface ColumnValueMapper {
    String getMappedColumnValue(
        Column spannerColDef,
        SourceColumn sourceColDef,
        JSONObject valuesJson,
        String sourceDbTimezoneOffset,
        List<Object> preparedStatementParameters);
  }

  /**
   * Maps a non-null Spanner column value to a {@link ColumnBinding}. {@code sourceDbTimezoneOffset}
   * is forwarded for dialects that apply offset conversion (such as MySQL, Oracle, and SQL Server);
   * PostgreSQL ignores it.
   */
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

  /** Maps a JSON {@code null} column value to a dialect-appropriate {@link ColumnBinding}. */
  @FunctionalInterface
  public interface NullValueBindingMapper {
    ColumnBinding getNullBinding(SourceColumn sourceColDef);
  }

  @FunctionalInterface
  private interface GenericColumnMapper<V> {
    V mapValue(Column spannerColDef, SourceColumn sourceColDef, JSONObject valuesJson);
  }

  @FunctionalInterface
  private interface GenericCustomMapper<V> {
    V mapCustom(SourceColumn sourceColDef, @Nullable Object customValue);
  }

  @FunctionalInterface
  private interface GenericNullMapper<V> {
    V mapNull(SourceColumn sourceColDef);
  }

  /** Encodes {@code bytes} as lowercase hexadecimal characters. */
  public static String bytesToHex(byte[] bytes) {
    StringBuilder hexStringBuilder = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      hexStringBuilder
          .append(HEX_DIGITS.charAt((b >>> 4) & 0xF))
          .append(HEX_DIGITS.charAt(b & 0xF));
    }
    return hexStringBuilder.toString();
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
      return bytesToHex(decodedBytes);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Invalid Base64 encoded string provided: " + e.getMessage(), e);
    }
  }

  /**
   * Resolves string-formatted SQL literals for each non-primary-key source column.
   *
   * @deprecated Use {@link #getColumnBindings} for parameterized DML. Retained while MySQL, Oracle,
   *     and SQL Server migrate to {@link java.sql.PreparedStatement} binding.
   */
  // TODO: Remove getColumnValues once MySQL, Oracle, and SQL Server migrate to getColumnBindings.
  @Deprecated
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
    return resolveNonPkColumns(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        (spannerColDef, sourceColDef, valuesJson) ->
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                valuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters),
        (sourceColDef, customVal) -> customVal == null ? null : customVal.toString(),
        sourceColDef -> null);
  }

  /**
   * Resolves string-formatted SQL literals for each primary-key source column.
   *
   * @deprecated Use {@link #getPkColumnBindings} for parameterized DML. Retained while MySQL,
   *     Oracle, and SQL Server migrate to {@link java.sql.PreparedStatement} binding.
   */
  // TODO: Remove getPkColumnValues once MySQL, Oracle, and SQL Server migrate to
  // getPkColumnBindings.
  @Deprecated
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
    return resolvePkColumns(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        (spannerColDef, sourceColDef, valuesJson) ->
            columnValueMapper.getMappedColumnValue(
                spannerColDef,
                sourceColDef,
                valuesJson,
                sourceDbTimezoneOffset,
                preparedStatementParameters),
        (sourceColDef, customVal) -> customVal == null ? null : customVal.toString(),
        sourceColDef -> null);
  }

  /**
   * Resolves the {@link ColumnBinding} of each non-primary-key source column in source column
   * order, using plain {@code ?} {@link Types#NULL} bindings for JSON {@code null} values (for JDBC
   * dialects such as MySQL that do not require type-cast placeholders on nulls).
   *
   * <p>{@code sourceDbTimezoneOffset} is forwarded to {@code columnBindingMapper} for dialects that
   * apply offset conversion (such as MySQL, Oracle, and SQL Server); PostgreSQL ignores it.
   */
  public static Map<String, ColumnBinding> getColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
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
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper,
      NullValueBindingMapper nullBindingMapper) {
    return resolveNonPkColumns(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        (spannerColDef, sourceColDef, valuesJson) ->
            columnBindingMapper.getMappedColumnBinding(
                spannerColDef, sourceColDef, valuesJson, sourceDbTimezoneOffset),
        (sourceColDef, customValue) ->
            customValueBindingMapper.getCustomValueBinding(sourceColDef, customValue),
        nullBindingMapper::getNullBinding);
  }

  /**
   * Resolves the {@link ColumnBinding} of each primary key source column, using plain {@code ?}
   * {@link Types#NULL} bindings for JSON {@code null} values (for JDBC dialects such as MySQL that
   * do not require type-cast placeholders on nulls).
   *
   * <p>See {@link #getPkColumnBindings(ISchemaMapper, Table, SourceTable, JSONObject, JSONObject,
   * String, Map, ColumnBindingMapper, CustomValueBindingMapper, NullValueBindingMapper)} for
   * missing-column and generated-PK semantics.
   */
  @Nullable
  public static Map<String, ColumnBinding> getPkColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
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
   * columns when the primary key contains a generated column).
   *
   * <p>Primary key columns without a Spanner column mapping are skipped and omitted from the
   * returned map. Returns {@code null} when a primary key column definition is missing from {@code
   * sourceTable} or when a mapped primary key column is absent from both {@code keyValuesJson} and
   * {@code newValuesJson}.
   */
  @Nullable
  public static Map<String, ColumnBinding> getPkColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      @Nullable Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper,
      NullValueBindingMapper nullBindingMapper) {
    return resolvePkColumns(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        (spannerColDef, sourceColDef, valuesJson) ->
            columnBindingMapper.getMappedColumnBinding(
                spannerColDef, sourceColDef, valuesJson, sourceDbTimezoneOffset),
        (sourceColDef, customValue) ->
            customValueBindingMapper.getCustomValueBinding(sourceColDef, customValue),
        nullBindingMapper::getNullBinding);
  }

  private static <V> Map<String, V> resolveNonPkColumns(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
      @Nullable Map<String, Object> customTransformationResponse,
      GenericColumnMapper<V> columnMapper,
      GenericCustomMapper<V> customMapper,
      GenericNullMapper<V> nullMapper) {
    Map<String, V> response = new LinkedHashMap<>();
    Set<String> sourcePKs =
        sourceTable.primaryKeyColumns() == null
            ? Collections.emptySet()
            : new HashSet<>(sourceTable.primaryKeyColumns());
    boolean warnIfMissingInSpanner = false;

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
            customMapper.mapCustom(sourceColDef, customTransformationResponse.get(colName)));
        continue;
      }
      Column spannerColDef =
          resolveSpannerColumn(
              schemaMapper, spannerTable, sourceTable.name(), colName, warnIfMissingInSpanner);
      if (spannerColDef == null) {
        continue;
      }
      JSONObject valuesJson = selectValuesJson(spannerColDef.name(), newValuesJson, keyValuesJson);
      if (valuesJson == null) {
        continue;
      }
      V resolved =
          valuesJson.isNull(spannerColDef.name())
              ? nullMapper.mapNull(sourceColDef)
              : columnMapper.mapValue(spannerColDef, sourceColDef, valuesJson);
      response.put(colName, resolved);
    }

    return response;
  }

  @Nullable
  private static <V> Map<String, V> resolvePkColumns(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson,
      @Nullable Map<String, Object> customTransformationResponse,
      GenericColumnMapper<V> columnMapper,
      GenericCustomMapper<V> customMapper,
      GenericNullMapper<V> nullMapper) {
    Map<String, V> response = new LinkedHashMap<>();
    List<String> sourcePKs = sourceTable.primaryKeyColumns();
    boolean doesGeneratedColumnExist = false;
    boolean warnIfMissingInSpanner = true;

    for (String sourceColName : sourcePKs) {
      SourceColumn sourceColDef = sourceTable.column(sourceColName);
      if (sourceColDef == null) {
        LOG.warn(
            "The source column definition for {} was not found in source schema", sourceColName);
        return null;
      }

      // Generated PK columns cannot be written directly; record that a generated PK exists so
      // non-PK columns are appended below to identify and compute the row.
      if (sourceColDef.isGenerated()) {
        doesGeneratedColumnExist = true;
        continue;
      }

      if (customTransformationResponse != null
          && customTransformationResponse.containsKey(sourceColName)) {
        response.put(
            sourceColName,
            customMapper.mapCustom(sourceColDef, customTransformationResponse.get(sourceColName)));
        continue;
      }

      // Source-only PK columns with no Spanner mapping are skipped (consistent with legacy
      // getPkColumnValues), whereas a mapped PK column absent from both JSON payloads aborts the
      // record by returning null.
      // TODO: Evaluate returning null when a non-generated composite PK column has no Spanner
      // mapping so DELETE cannot execute with a partial primary key predicate.
      Column spannerColDef =
          resolveSpannerColumn(
              schemaMapper,
              spannerTable,
              sourceTable.name(),
              sourceColName,
              warnIfMissingInSpanner);
      if (spannerColDef == null) {
        continue;
      }
      JSONObject valuesJson = selectValuesJson(spannerColDef.name(), newValuesJson, keyValuesJson);
      if (valuesJson == null) {
        LOG.warn("The column {} was not found in input record", spannerColDef.name());
        return null;
      }
      V resolved =
          valuesJson.isNull(spannerColDef.name())
              ? nullMapper.mapNull(sourceColDef)
              : columnMapper.mapValue(spannerColDef, sourceColDef, valuesJson);
      response.put(sourceColName, resolved);
    }

    // When a PK includes a generated column, the database derives the PK from non-PK columns, so
    // include all non-PK columns in the returned map as well.
    if (doesGeneratedColumnExist) {
      response.putAll(
          resolveNonPkColumns(
              schemaMapper,
              spannerTable,
              sourceTable,
              newValuesJson,
              keyValuesJson,
              customTransformationResponse,
              columnMapper,
              customMapper,
              nullMapper));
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
   * Selects the JSON object containing {@code spannerColName}, preferring {@code keyValuesJson}
   * over {@code newValuesJson} because Spanner always places primary key values in {@code
   * keyValuesJson}. Returns {@code null} if the column is absent from both.
   */
  @Nullable
  private static JSONObject selectValuesJson(
      String spannerColName,
      @Nullable JSONObject newValuesJson,
      @Nullable JSONObject keyValuesJson) {
    if (keyValuesJson != null && keyValuesJson.has(spannerColName)) {
      return keyValuesJson;
    }
    if (newValuesJson != null && newValuesJson.has(spannerColName)) {
      return newValuesJson;
    }
    return null;
  }

  private static boolean isFloat(Type.Code code) {
    return code == Type.Code.FLOAT64
        || code == Type.Code.FLOAT32
        || code == Type.Code.PG_FLOAT4
        || code == Type.Code.PG_FLOAT8;
  }

  private static boolean isNumeric(Type.Code code) {
    return code == Type.Code.NUMERIC || code == Type.Code.PG_NUMERIC;
  }

  /** Returns {@code true} if {@code code} is a Spanner floating-point or numeric type. */
  public static boolean isFloatOrNumeric(Type.Code code) {
    return isFloat(code) || isNumeric(code);
  }

  private static boolean isStringArray(Type colType) {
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
   * Returns {@code true} if {@code text} (after trimming) is a non-finite float or numeric literal
   * ({@code NaN}, {@code Infinity}, {@code +Infinity}, or {@code -Infinity}).
   */
  public static boolean isNonFiniteLiteral(@Nullable String text) {
    return text != null && NON_FINITE_VALUES.contains(text.trim().toLowerCase(Locale.ROOT));
  }

  /**
   * Returns the trimmed text of a non-finite float or numeric value ({@code NaN}, {@code Infinity},
   * {@code +Infinity}, or {@code -Infinity}), which Spanner change streams serialize as JSON
   * strings, or {@code null} if the value is finite or not a non-finite literal.
   */
  @Nullable
  public static String getNonFiniteText(JSONObject valuesJson, String colName) {
    Object value = valuesJson.get(colName);
    if (value instanceof String) {
      String text = ((String) value).trim();
      if (isNonFiniteLiteral(text)) {
        return text;
      }
    }
    return null;
  }

  /**
   * Returns the string representation of a non-null, non-BYTES Spanner value in {@code valuesJson}.
   *
   * <p>String arrays are comma-joined without escaping for scalar text columns (for example MySQL
   * {@code SET} compatibility); callers targeting native database array columns must handle {@code
   * ARRAY}/{@code PG_ARRAY} before calling this helper. Numeric values serialized as JSON strings
   * preserve their exact input text (avoiding scientific-notation reformatting on small decimals
   * such as {@code 0.0000001}).
   */
  public static String getSpannerStringValue(Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    // Preserve exact numeric strings (avoiding 1E-7 reformatting) and avoid new BigDecimal(double)
    // binary expansion or Float->double widening on programmatic Double/Float entries.
    if (isNumeric(code)) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        return (String) raw;
      }
      if (raw instanceof Double || raw instanceof Float) {
        return new BigDecimal(raw.toString()).stripTrailingZeros().toPlainString();
      }
      return valuesJson.getBigDecimal(colName).toPlainString();
    }
    // Keep string-encoded floats verbatim (including non-finite literals and oversized strings) to
    // avoid unnecessary BigDecimal parsing.
    if (isFloat(code)) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        String trimmed = ((String) raw).trim();
        return isNonFiniteLiteral(trimmed) ? trimmed : (String) raw;
      }
      if (raw instanceof Double || raw instanceof Float) {
        return raw.toString();
      }
      return valuesJson.getBigDecimal(colName).toString();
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

  /** Strips NUL ({@code U+0000}) characters from {@code input}. */
  public static String removeNullBytes(String input) {
    return StringUtils.replace(input, "\u0000", "");
  }
}
