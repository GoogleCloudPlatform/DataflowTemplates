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
import java.util.Base64;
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

  @FunctionalInterface
  public interface ColumnValueMapper {
    String getMappedColumnValue(
        Column spannerColDef,
        SourceColumn sourceColDef,
        JSONObject valuesJson,
        String sourceDbTimezoneOffset,
        List<Object> preparedStatementParameters);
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
