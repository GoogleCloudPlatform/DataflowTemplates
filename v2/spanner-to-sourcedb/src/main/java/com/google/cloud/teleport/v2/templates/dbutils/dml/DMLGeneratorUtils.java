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
import java.sql.Types;
import java.util.Base64;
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

/** Utilities for generating DML statements securely and uniformly. */
public class DMLGeneratorUtils {
  private static final Logger LOG = LoggerFactory.getLogger(DMLGeneratorUtils.class);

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
   * Maps a column value to the {@link ColumnBinding} written for it in a parameterized DML
   * statement. Implemented by each JDBC source for its column types.
   */
  @FunctionalInterface
  public interface ColumnBindingMapper {
    /** Returns the binding of the non-null value of {@code spannerColDef} in {@code valuesJson}. */
    ColumnBinding getColumnBinding(
        Column spannerColDef,
        SourceColumn sourceColDef,
        JSONObject valuesJson,
        String sourceDbTimezoneOffset);

    /** Returns the binding of a {@code NULL} column value. Defaults to a {@code NULL} parameter. */
    default ColumnBinding getNullColumnBinding(Column spannerColDef, SourceColumn sourceColDef) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));
    }
  }

  /** Maps a custom transformation value (possibly {@code null}) to its {@link ColumnBinding}. */
  @FunctionalInterface
  public interface CustomValueBindingMapper {
    ColumnBinding getCustomValueBinding(SourceColumn sourceColDef, @Nullable Object customValue);
  }

  /**
   * Produces the value of each source column for {@link #resolveColumnValues} and {@link
   * #resolvePkColumnValues}, so that SQL literal and parameter binding based DML generation select
   * the same columns.
   */
  private interface ColumnValueResolver<T> {
    T mapValue(Column spannerColDef, SourceColumn sourceColDef, JSONObject valuesJson);

    T nullValue(Column spannerColDef, SourceColumn sourceColDef);

    T customValue(SourceColumn sourceColDef, @Nullable Object customValue);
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
    return resolveColumnValues(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        literalResolver(columnValueMapper, sourceDbTimezoneOffset, preparedStatementParameters));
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
    return resolvePkColumnValues(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        literalResolver(columnValueMapper, sourceDbTimezoneOffset, preparedStatementParameters));
  }

  /**
   * Returns the {@link ColumnBinding} of each non-primary-key source column, in source column
   * order. The columns are selected like {@link #getColumnValues}.
   */
  public static Map<String, ColumnBinding> getColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper) {
    return resolveColumnValues(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        bindingResolver(columnBindingMapper, customValueBindingMapper, sourceDbTimezoneOffset));
  }

  /**
   * Returns the {@link ColumnBinding} of each primary key source column (plus all non-primary-key
   * columns if the primary key contains a generated column), or {@code null} if a primary key
   * column could not be resolved. The columns are selected like {@link #getPkColumnValues}.
   */
  public static Map<String, ColumnBinding> getPkColumnBindings(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      String sourceDbTimezoneOffset,
      Map<String, Object> customTransformationResponse,
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper) {
    return resolvePkColumnValues(
        schemaMapper,
        spannerTable,
        sourceTable,
        newValuesJson,
        keyValuesJson,
        customTransformationResponse,
        bindingResolver(columnBindingMapper, customValueBindingMapper, sourceDbTimezoneOffset));
  }

  /**
   * Returns the text of a non-BYTES Spanner change stream value: numeric values in plain decimal
   * notation (or {@code NaN} / {@code Infinity} as written by the change stream), booleans as
   * {@code true} / {@code false}, string arrays comma separated and everything else as the JSON
   * string.
   */
  public static String getSpannerValueAsString(
      Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (isFloatOrPgNumeric(code)) {
      String nonFiniteText = getNonFiniteText(valuesJson, colName);
      return (nonFiniteText != null) ? nonFiniteText : valuesJson.getBigDecimal(colName).toString();
    }
    if (code.equals(Type.Code.BOOL) || code.equals(Type.Code.PG_BOOL)) {
      return Boolean.toString(valuesJson.getBoolean(colName));
    }
    if (isStringArray(colType)) {
      return valuesJson.getJSONArray(colName).toList().stream()
          .map(String::valueOf)
          .collect(Collectors.joining(","));
    }
    return valuesJson.getString(colName);
  }

  /**
   * Returns {@code true} if {@code trimmed} is a case-insensitive non-finite float / numeric
   * literal ({@code NaN}, {@code Infinity}, {@code +Infinity}, or {@code -Infinity}).
   */
  public static boolean isNonFiniteTrimmed(String trimmed) {
    int len = trimmed.length();
    if (len == 3) {
      return "nan".equalsIgnoreCase(trimmed);
    }
    if (len == 8) {
      return "infinity".equalsIgnoreCase(trimmed);
    }
    if (len == 9) {
      char first = trimmed.charAt(0);
      return (first == '+' || first == '-') && trimmed.regionMatches(true, 1, "infinity", 0, 8);
    }
    return false;
  }

  /**
   * Returns the text of a non-finite float / numeric value ({@code NaN}, {@code Infinity}, {@code
   * -Infinity}), which the change stream writes as a JSON string, or {@code null} otherwise.
   */
  @Nullable
  public static String getNonFiniteText(JSONObject valuesJson, String colName) {
    Object value = valuesJson.get(colName);
    if (value instanceof String) {
      String text = ((String) value).trim();
      if (isNonFiniteTrimmed(text)) {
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
   * Returns true for the Spanner float types and PostgreSQL {@code NUMERIC}, whose change stream
   * values are JSON numbers (or {@code NaN} / {@code Infinity} strings). GoogleSQL {@code NUMERIC}
   * is not included: its change stream values are strings, which are used as is.
   */
  public static boolean isFloatOrPgNumeric(Type.Code code) {
    return code.equals(Type.Code.FLOAT64)
        || code.equals(Type.Code.FLOAT32)
        || code.equals(Type.Code.PG_FLOAT4)
        || code.equals(Type.Code.PG_FLOAT8)
        || code.equals(Type.Code.PG_NUMERIC);
  }

  /** Returns true for Spanner string array types. */
  public static boolean isStringArray(Type colType) {
    return (colType.getCode().equals(Type.Code.ARRAY)
            && colType.getArrayElementType().getCode().equals(Type.Code.STRING))
        || (colType.getCode().equals(Type.Code.PG_ARRAY)
            && (colType.getArrayElementType().getCode().equals(Type.Code.PG_VARCHAR)
                || colType.getArrayElementType().getCode().equals(Type.Code.PG_TEXT)));
  }

  /** Normalizes a source database column type name by trimming and lowercasing it. */
  public static String normalizeSourceType(@Nullable String sourceType) {
    return sourceType == null ? "" : sourceType.trim().toLowerCase(Locale.ROOT);
  }

  /** Strips NUL ({@code U+0000}) characters from {@code input}. */
  public static String removeNullBytes(String input) {
    return StringUtils.replace(input, "\u0000", "");
  }

  /**
   * Removes the trailing {@code Z} (UTC designator) of a Spanner timestamp. Values without it (e.g.
   * from a Spanner STRING column) are returned as is.
   */
  public static String trimUtcSuffix(String timestamp) {
    return (timestamp.endsWith("Z") || timestamp.endsWith("z"))
        ? timestamp.substring(0, timestamp.length() - 1)
        : timestamp;
  }

  /** Resolver producing SQL literals with a {@link ColumnValueMapper}. */
  private static ColumnValueResolver<String> literalResolver(
      ColumnValueMapper columnValueMapper,
      String sourceDbTimezoneOffset,
      List<Object> preparedStatementParameters) {
    return new ColumnValueResolver<String>() {
      @Override
      public String mapValue(Column spannerColDef, SourceColumn sourceColDef, JSONObject values) {
        return columnValueMapper.getMappedColumnValue(
            spannerColDef,
            sourceColDef,
            values,
            sourceDbTimezoneOffset,
            preparedStatementParameters);
      }

      @Override
      public String nullValue(Column spannerColDef, SourceColumn sourceColDef) {
        return null;
      }

      @Override
      public String customValue(SourceColumn sourceColDef, @Nullable Object customValue) {
        return customValue == null ? null : customValue.toString();
      }
    };
  }

  /** Resolver producing {@link ColumnBinding}s. */
  private static ColumnValueResolver<ColumnBinding> bindingResolver(
      ColumnBindingMapper columnBindingMapper,
      CustomValueBindingMapper customValueBindingMapper,
      String sourceDbTimezoneOffset) {
    return new ColumnValueResolver<ColumnBinding>() {
      @Override
      public ColumnBinding mapValue(
          Column spannerColDef, SourceColumn sourceColDef, JSONObject values) {
        return columnBindingMapper.getColumnBinding(
            spannerColDef, sourceColDef, values, sourceDbTimezoneOffset);
      }

      @Override
      public ColumnBinding nullValue(Column spannerColDef, SourceColumn sourceColDef) {
        return columnBindingMapper.getNullColumnBinding(spannerColDef, sourceColDef);
      }

      @Override
      public ColumnBinding customValue(SourceColumn sourceColDef, Object customValue) {
        return customValueBindingMapper.getCustomValueBinding(sourceColDef, customValue);
      }
    };
  }

  private static <T> Map<String, T> resolveColumnValues(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      Map<String, Object> customTransformationResponse,
      ColumnValueResolver<T> resolver) {
    Map<String, T> response = new LinkedHashMap<>();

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
        response.put(
            colName, resolver.customValue(sourceColDef, customTransformationResponse.get(colName)));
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
      String actualColName = spannerColDef.name();
      if (keyValuesJson.has(actualColName)) {
        response.put(colName, resolveValue(spannerColDef, sourceColDef, keyValuesJson, resolver));
      } else if (newValuesJson.has(actualColName)) {
        response.put(colName, resolveValue(spannerColDef, sourceColDef, newValuesJson, resolver));
      }
    }

    return response;
  }

  private static <T> Map<String, T> resolvePkColumnValues(
      ISchemaMapper schemaMapper,
      Table spannerTable,
      SourceTable sourceTable,
      JSONObject newValuesJson,
      JSONObject keyValuesJson,
      Map<String, Object> customTransformationResponse,
      ColumnValueResolver<T> resolver) {
    Map<String, T> response = new LinkedHashMap<>();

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
        response.put(
            sourceColName,
            resolver.customValue(sourceColDef, customTransformationResponse.get(sourceColName)));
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
      String actualColName = spannerColDef.name();
      if (keyValuesJson.has(actualColName)) {
        response.put(
            sourceColName, resolveValue(spannerColDef, sourceColDef, keyValuesJson, resolver));
      } else if (newValuesJson.has(actualColName)) {
        response.put(
            sourceColName, resolveValue(spannerColDef, sourceColDef, newValuesJson, resolver));
      } else {
        LOG.warn("The column {} was not found in input record", actualColName);
        return null;
      }
    }

    if (doesGeneratedColumnExist) {
      response.putAll(
          resolveColumnValues(
              schemaMapper,
              spannerTable,
              sourceTable,
              newValuesJson,
              keyValuesJson,
              customTransformationResponse,
              resolver));
    }

    return response;
  }

  /** Value of a column present in {@code valuesJson}. */
  private static <T> T resolveValue(
      Column spannerColDef,
      SourceColumn sourceColDef,
      JSONObject valuesJson,
      ColumnValueResolver<T> resolver) {
    if (valuesJson.isNull(spannerColDef.name())) {
      return resolver.nullValue(spannerColDef, sourceColDef);
    }
    return resolver.mapValue(spannerColDef, sourceColDef, valuesJson);
  }
}
