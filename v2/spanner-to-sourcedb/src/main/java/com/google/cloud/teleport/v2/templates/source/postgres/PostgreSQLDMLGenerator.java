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
package com.google.cloud.teleport.v2.templates.source.postgres;

import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceSchema;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.templates.dbutils.dml.ColumnBinding;
import com.google.cloud.teleport.v2.templates.dbutils.dml.DMLGeneratorUtils;
import com.google.cloud.teleport.v2.templates.dbutils.dml.IDMLGenerator;
import com.google.cloud.teleport.v2.templates.dbutils.dml.PreparedStatementValue;
import com.google.cloud.teleport.v2.templates.exceptions.InvalidDMLGenerationException;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorRequest;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.json.JSONArray;
import org.json.JSONObject;

/**
 * Creates parameterized DML statements for PostgreSQL.
 *
 * <p>All column values (including {@code NULL}s, custom transformation outputs, and default/unknown
 * column types) are bound as {@link java.sql.PreparedStatement} parameters. Only template-generated
 * SQL and double-quote-escaped identifiers appear in the SQL text.
 *
 * <p>PostgreSQL ({@code pgjdbc}) does not implicitly cast {@code VARCHAR} parameters into strictly
 * typed columns such as {@code json}, {@code jsonb}, {@code uuid}, {@code date}, {@code time},
 * arrays, or enums, and it requires matching parameter types in {@code WHERE} predicates for {@code
 * DELETE} statements. Bindings are therefore chosen primarily from the target PostgreSQL column
 * type, using {@link Types#OTHER} ({@link PreparedStatementValue#ofUnspecified(String)}, OID {@code
 * 0}) for structured, temporal, array, and unknown types so PostgreSQL parses them cleanly without
 * SQL concatenation.
 */
public class PostgreSQLDMLGenerator implements IDMLGenerator {

  /** SQL fragment casting a bound UTC timestamp string to {@code timestamptz}. */
  @VisibleForTesting static final String TIMESTAMPTZ_PLACEHOLDER = "?::timestamptz";

  /** PostgreSQL NUMERIC precision limits (digits before decimal <= 131072, scale <= 16383). */
  private static final int PG_NUMERIC_MAX_INTEGER_DIGITS = 131072;

  private static final int PG_NUMERIC_MAX_SCALE = 16383;

  /** Upper bound on text length passed to {@link BigDecimal#BigDecimal(String)} to avoid DoS. */
  private static final int MAX_BIG_DECIMAL_TEXT_LENGTH =
      PG_NUMERIC_MAX_INTEGER_DIGITS + PG_NUMERIC_MAX_SCALE + 32;

  private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

  private static final Pattern PAREN_MODIFIER = Pattern.compile("\\([^)]*\\)");
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final Pattern INTEGER_LITERAL = Pattern.compile("[+-]?\\d+");
  private static final Pattern DECIMAL_LITERAL = Pattern.compile("[+-]?(\\d+\\.\\d*|\\.\\d+)");
  private static final Pattern SCIENTIFIC_LITERAL =
      Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)[eE][+-]?\\d+");

  /** Character types bound via {@link PreparedStatementValue#ofString(String)}. */
  private static final ImmutableSet<String> CHARACTER_TYPES =
      ImmutableSet.of(
          "varchar", "character varying", "char", "character", "bpchar", "text", "name", "citext");

  /** Timestamp types written through {@link #TIMESTAMPTZ_PLACEHOLDER}. */
  private static final ImmutableSet<String> TIMESTAMP_TYPES =
      ImmutableSet.of(
          "timestamp", "timestamp without time zone", "timestamp with time zone", "timestamptz");

  private static final ImmutableSet<String> INTEGER_TYPES =
      ImmutableSet.of(
          "smallint",
          "int2",
          "integer",
          "int",
          "int4",
          "bigint",
          "int8",
          "smallserial",
          "serial",
          "bigserial");

  private static final ImmutableSet<String> FLOAT4_TYPES = ImmutableSet.of("real", "float4");

  private static final ImmutableSet<String> FLOAT8_TYPES =
      ImmutableSet.of("double precision", "float8");

  private static final ImmutableSet<String> DECIMAL_TYPES = ImmutableSet.of("numeric", "decimal");

  private static final ImmutableSet<String> BOOLEAN_TYPES = ImmutableSet.of("boolean", "bool");

  @Override
  public DMLGeneratorResponse getDMLStatement(DMLGeneratorRequest dmlGeneratorRequest) {
    if (dmlGeneratorRequest == null) {
      throw new InvalidDMLGenerationException(
          "DMLGeneratorRequest is null. Cannot process the request.");
    }
    String spannerTableName = dmlGeneratorRequest.getSpannerTableName();
    ISchemaMapper schemaMapper = dmlGeneratorRequest.getSchemaMapper();
    Ddl spannerDdl = dmlGeneratorRequest.getSpannerDdl();
    SourceSchema sourceSchema = dmlGeneratorRequest.getSourceSchema();

    if (schemaMapper == null) {
      throw new InvalidDMLGenerationException("Schema Mapper must be not null");
    }
    if (spannerDdl == null) {
      throw new InvalidDMLGenerationException("Spanner Ddl must be not null.");
    }
    if (sourceSchema == null) {
      throw new InvalidDMLGenerationException("SourceSchema must be not null.");
    }

    Table spannerTable = spannerDdl.table(spannerTableName);
    if (spannerTable == null) {
      throw new InvalidDMLGenerationException(
          String.format(
              "The spanner table %s was not found in ddl found on spanner", spannerTableName));
    }

    String sourceTableName;
    try {
      sourceTableName = schemaMapper.getSourceTableName("", spannerTableName);
    } catch (NoSuchElementException e) {
      throw new InvalidDMLGenerationException(
          "Could not find source table name for spanner table: " + spannerTableName, e);
    }
    SourceTable sourceTable = sourceSchema.table(sourceTableName);
    if (sourceTable == null) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Equivalent table %s was not found in source for spanner table %s",
              sourceTableName, spannerTableName));
    }

    if (sourceTable.primaryKeyColumns() == null || sourceTable.primaryKeyColumns().isEmpty()) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot reverse replicate for source table %s without primary key, skipping the"
                  + " record.",
              sourceTableName));
    }

    // Resolve primary key bindings first; missing PK values make both upserts and deletes invalid.
    Map<String, ColumnBinding> pkColumnBindings =
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            dmlGeneratorRequest.getNewValuesJson(),
            dmlGeneratorRequest.getKeyValuesJson(),
            dmlGeneratorRequest.getSourceDbTimezoneOffset(),
            dmlGeneratorRequest.getCustomTransformationResponse(),
            PostgreSQLDMLGenerator::getMappedColumnBinding,
            PostgreSQLDMLGenerator::getCustomValueBinding);
    if (pkColumnBindings == null || pkColumnBindings.isEmpty()) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot reverse replicate for table %s without primary key, skipping the record",
              sourceTableName));
    }

    if ("INSERT".equals(dmlGeneratorRequest.getModType())
        || "UPDATE".equals(dmlGeneratorRequest.getModType())) {
      return generateUpsertStatement(
          spannerTable, sourceTable, dmlGeneratorRequest, pkColumnBindings);
    } else if ("DELETE".equals(dmlGeneratorRequest.getModType())) {
      return getDeleteStatement(sourceTable.name(), pkColumnBindings);
    } else {
      throw new InvalidDMLGenerationException(
          String.format(
              "Unsupported modType: %s for table %s",
              dmlGeneratorRequest.getModType(), spannerTableName));
    }
  }

  /**
   * Builds {@code INSERT INTO "t" ("c1",...) VALUES (?,...) ON CONFLICT ("pk",...) DO UPDATE SET
   * "c1" = EXCLUDED."c1",...} (or {@code DO NOTHING} when all columns are primary keys).
   */
  private static DMLGeneratorResponse getUpsertStatement(
      String tableName, Map<String, ColumnBinding> allColumnBindings, List<String> primaryKeys) {
    List<String> columns = new ArrayList<>(allColumnBindings.size());
    List<String> values = new ArrayList<>(allColumnBindings.size());
    List<Object> params = new ArrayList<>(allColumnBindings.size());

    // PostgreSQL references the proposed row via EXCLUDED."col", so each parameter is bound once.
    for (Map.Entry<String, ColumnBinding> entry : allColumnBindings.entrySet()) {
      columns.add(quoteIdentifier(entry.getKey()));
      ColumnBinding binding = entry.getValue();
      values.add(binding.getPlaceholderSql());
      params.addAll(binding.getParams());
    }

    String conflictCols =
        primaryKeys.stream()
            .map(PostgreSQLDMLGenerator::quoteIdentifier)
            .collect(Collectors.joining(","));
    Set<String> pkSet = new HashSet<>(primaryKeys);
    String updateValues =
        allColumnBindings.keySet().stream()
            .filter(k -> !pkSet.contains(k))
            .map(
                k -> {
                  String quoted = quoteIdentifier(k);
                  return quoted + " = EXCLUDED." + quoted;
                })
            .collect(Collectors.joining(","));

    StringBuilder sql =
        new StringBuilder("INSERT INTO ")
            .append(quoteIdentifier(tableName))
            .append(" (")
            .append(String.join(",", columns))
            .append(") VALUES (")
            .append(String.join(",", values))
            .append(") ON CONFLICT (")
            .append(conflictCols)
            .append(") ");
    if (updateValues.isEmpty()) {
      sql.append("DO NOTHING");
    } else {
      sql.append("DO UPDATE SET ").append(updateValues);
    }

    return newResponse(sql.toString(), params);
  }

  /**
   * Builds {@code DELETE FROM "t" WHERE "pk1" = ? AND ...}. Nullable columns (for example non-PK
   * columns included when the table has a generated primary key) emit {@code IS NULL} instead of
   * {@code = ?} because {@code = NULL} never matches in SQL.
   */
  private static DMLGeneratorResponse getDeleteStatement(
      String tableName, Map<String, ColumnBinding> pkColumnBindings) {
    List<String> conditions = new ArrayList<>(pkColumnBindings.size());
    List<Object> params = new ArrayList<>(pkColumnBindings.size());
    for (Map.Entry<String, ColumnBinding> entry : pkColumnBindings.entrySet()) {
      ColumnBinding binding = entry.getValue();
      if (isNullPlaceholderBinding(binding)) {
        conditions.add(quoteIdentifier(entry.getKey()) + " IS NULL");
      } else {
        conditions.add(quoteIdentifier(entry.getKey()) + " = " + binding.getPlaceholderSql());
        params.addAll(binding.getParams());
      }
    }
    String sql =
        "DELETE FROM " + quoteIdentifier(tableName) + " WHERE " + String.join(" AND ", conditions);
    return newResponse(sql, params);
  }

  private static boolean isNullPlaceholderBinding(ColumnBinding binding) {
    return ColumnBinding.PLACEHOLDER.equals(binding.getPlaceholderSql())
        && binding.getParams().size() == 1
        && binding.getParams().get(0).isNull();
  }

  private static DMLGeneratorResponse newResponse(String sql, List<Object> params) {
    DMLGeneratorResponse response = new DMLGeneratorResponse(sql);
    response.setPreparedStatementParameters(params);
    return response;
  }

  private static DMLGeneratorResponse generateUpsertStatement(
      Table spannerTable,
      SourceTable sourceTable,
      DMLGeneratorRequest dmlGeneratorRequest,
      Map<String, ColumnBinding> pkColumnBindings) {
    // When any PK column is generated, getPkColumnBindings already includes all non-PK columns;
    // reuse that map directly instead of resolving non-PK columns twice.
    if (hasGeneratedPrimaryKey(sourceTable)) {
      return getUpsertStatement(
          sourceTable.name(), pkColumnBindings, sourceTable.primaryKeyColumns());
    }
    Map<String, ColumnBinding> columnBindings =
        DMLGeneratorUtils.getColumnBindings(
            dmlGeneratorRequest.getSchemaMapper(),
            spannerTable,
            sourceTable,
            dmlGeneratorRequest.getNewValuesJson(),
            dmlGeneratorRequest.getKeyValuesJson(),
            dmlGeneratorRequest.getSourceDbTimezoneOffset(),
            dmlGeneratorRequest.getCustomTransformationResponse(),
            PostgreSQLDMLGenerator::getMappedColumnBinding,
            PostgreSQLDMLGenerator::getCustomValueBinding);
    columnBindings.putAll(pkColumnBindings);
    return getUpsertStatement(sourceTable.name(), columnBindings, sourceTable.primaryKeyColumns());
  }

  private static boolean hasGeneratedPrimaryKey(SourceTable sourceTable) {
    for (String pkColName : sourceTable.primaryKeyColumns()) {
      SourceColumn col = sourceTable.column(pkColName);
      if (col != null && col.isGenerated()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Quotes a PostgreSQL identifier with double quotes, escaping embedded double quotes by doubling
   * them.
   */
  @VisibleForTesting
  static String quoteIdentifier(String identifier) {
    Preconditions.checkNotNull(identifier, "Identifier must not be null");
    return "\"" + StringUtils.replace(identifier, "\"", "\"\"") + "\"";
  }

  /**
   * Maps a non-null Spanner column value to a {@link ColumnBinding} based on the Spanner column
   * type and the PostgreSQL source column type.
   */
  @VisibleForTesting
  static ColumnBinding getMappedColumnBinding(
      Column spannerColDef,
      SourceColumn sourceColDef,
      JSONObject valuesJson,
      String sourceDbTimezoneOffset) {
    Type colType = spannerColDef.type();
    String colName = spannerColDef.name();
    Type.Code code = colType.getCode();
    String sourceType = normalizeSourceType(sourceColDef.type());

    // Spanner BYTES values are Base64 encoded in the change stream. Bind raw bytes for bytea and
    // non-character columns; for character columns, format as PostgreSQL hex bytea text (\x...) so
    // INSERT and DELETE work symmetrically without text=bytea operator errors.
    if (code == Type.Code.BYTES || code == Type.Code.PG_BYTEA) {
      String base64 = valuesJson.getString(colName);
      byte[] bytes = Base64.getDecoder().decode(base64);
      if (CHARACTER_TYPES.contains(sourceType)) {
        return ColumnBinding.of(PreparedStatementValue.ofString(toPostgresHexByteaText(bytes)));
      }
      return ColumnBinding.of(PreparedStatementValue.ofBytes(bytes));
    }

    // Native PostgreSQL array columns (discovered as "<element>[]") require "{...}" literal syntax.
    // Scalar text/varchar targets retain comma-joined formatting via getSpannerStringValue below.
    if (sourceType.endsWith("[]") && (code == Type.Code.ARRAY || code == Type.Code.PG_ARRAY)) {
      JSONArray array = valuesJson.getJSONArray(colName);
      return ColumnBinding.of(
          PreparedStatementValue.ofUnspecified(
              formatPostgresArrayLiteral(array, colType.getArrayElementType())));
    }

    if (CHARACTER_TYPES.contains(sourceType)) {
      String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
      return ColumnBinding.of(
          PreparedStatementValue.ofString(DMLGeneratorUtils.removeNullBytes(stringValue)));
    }

    // Spanner timestamps are UTC. Casting via ?::timestamptz lets PostgreSQL convert to the
    // session timezone for timestamp-without-tz columns (sourceDbTimezoneOffset is intentionally
    // unused, matching prior PostgreSQL generator behavior).
    if (TIMESTAMP_TYPES.contains(sourceType)) {
      String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
      return ColumnBinding.of(
          TIMESTAMPTZ_PLACEHOLDER,
          ImmutableList.of(
              PreparedStatementValue.ofUnspecified(
                  DMLGeneratorUtils.removeNullBytes(stringValue))));
    }

    if (BOOLEAN_TYPES.contains(sourceType)) {
      return ColumnBinding.of(getBooleanBindingValue(colType, valuesJson, colName));
    }

    if (isNumericType(sourceType)) {
      return ColumnBinding.of(getNumericBindingValue(colType, sourceType, valuesJson, colName));
    }

    // All other PostgreSQL types (json, jsonb, uuid, date, time, timetz, bytea from non-BYTES,
    // arrays from string, inet, xml, interval, money, enums, and unknown/default types) use
    // Types.OTHER so pgjdbc sends OID UNSPECIFIED and PostgreSQL parses the bound value cleanly.
    String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
    return ColumnBinding.of(
        PreparedStatementValue.ofUnspecified(DMLGeneratorUtils.removeNullBytes(stringValue)));
  }

  /**
   * Maps a custom transformation value for a PostgreSQL source column to a {@link ColumnBinding}.
   * Dispatching is driven by the target PostgreSQL column type so {@code INSERT} and {@code DELETE}
   * bind compatible OIDs. Values are always treated as raw data (never SQL) with no forced timezone
   * casting.
   */
  @VisibleForTesting
  static ColumnBinding getCustomValueBinding(
      SourceColumn sourceColDef, @Nullable Object customValue) {
    if (customValue == null || JSONObject.NULL.equals(customValue)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));
    }
    String sourceType = normalizeSourceType(sourceColDef.type());

    if (CHARACTER_TYPES.contains(sourceType)) {
      if (customValue instanceof byte[]) {
        return ColumnBinding.of(
            PreparedStatementValue.ofString(toPostgresHexByteaText((byte[]) customValue)));
      }
      return ColumnBinding.of(
          PreparedStatementValue.ofString(
              DMLGeneratorUtils.removeNullBytes(customValue.toString())));
    }

    if (customValue instanceof byte[]) {
      return ColumnBinding.of(PreparedStatementValue.ofBytes((byte[]) customValue));
    }

    if (BOOLEAN_TYPES.contains(sourceType)) {
      if (customValue instanceof Boolean) {
        return ColumnBinding.of(PreparedStatementValue.ofBoolean((Boolean) customValue));
      }
      return ColumnBinding.of(toBooleanLiteralValue(customValue.toString()));
    }

    if (isNumericType(sourceType)) {
      return ColumnBinding.of(toCustomNumericValue(customValue, sourceType));
    }

    // Structured, temporal, array, bytea-from-string, and unknown columns bind via Types.OTHER.
    return ColumnBinding.of(
        PreparedStatementValue.ofUnspecified(
            DMLGeneratorUtils.removeNullBytes(customValue.toString())));
  }

  private static PreparedStatementValue getBooleanBindingValue(
      Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (code == Type.Code.BOOL || code == Type.Code.PG_BOOL) {
      return PreparedStatementValue.ofBoolean(valuesJson.getBoolean(colName));
    }
    String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
    return toBooleanLiteralValue(stringValue);
  }

  private static PreparedStatementValue toBooleanLiteralValue(String value) {
    String cleaned = DMLGeneratorUtils.removeNullBytes(value);
    String trimmed = cleaned.trim();
    if ("true".equalsIgnoreCase(trimmed)) {
      return PreparedStatementValue.ofBoolean(true);
    }
    if ("false".equalsIgnoreCase(trimmed)) {
      return PreparedStatementValue.ofBoolean(false);
    }
    // Delegate other valid PostgreSQL boolean inputs ("0", "1", "t", "f", "yes", "no") and invalid
    // payloads to PostgreSQL's boolin via Types.OTHER rather than coercing to integer/numeric.
    return PreparedStatementValue.ofUnspecified(cleaned);
  }

  private static PreparedStatementValue getNumericBindingValue(
      Type colType, String normalizedSourceType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (DMLGeneratorUtils.isFloatOrNumeric(code)) {
      String nonFiniteText = DMLGeneratorUtils.getNonFiniteText(valuesJson, colName);
      if (nonFiniteText != null) {
        return bindNonFiniteForNumeric(nonFiniteText, normalizedSourceType);
      }
      BigDecimal decimalValue = valuesJson.getBigDecimal(colName);
      return bindBigDecimalForNumeric(decimalValue, normalizedSourceType);
    }
    if (code == Type.Code.INT64 || code == Type.Code.PG_INT8) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof Long || raw instanceof Integer || raw instanceof Short) {
        return bindLongForNumeric(((Number) raw).longValue(), normalizedSourceType);
      }
      String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
      try {
        return bindLongForNumeric(Long.parseLong(stringValue.trim()), normalizedSourceType);
      } catch (NumberFormatException e) {
        // Fall through to generic numeric literal parsing below.
      }
    }
    String stringValue = DMLGeneratorUtils.getSpannerStringValue(colType, valuesJson, colName);
    return toNumericLiteralValue(stringValue, normalizedSourceType);
  }

  private static PreparedStatementValue toCustomNumericValue(
      Object customValue, String normalizedSourceType) {
    if (customValue instanceof String) {
      return toNumericLiteralValue((String) customValue, normalizedSourceType);
    }
    if (customValue instanceof Long
        || customValue instanceof Integer
        || customValue instanceof Short
        || customValue instanceof Byte) {
      return bindLongForNumeric(((Number) customValue).longValue(), normalizedSourceType);
    }
    if (customValue instanceof BigDecimal) {
      return bindBigDecimalForNumeric((BigDecimal) customValue, normalizedSourceType);
    }
    if (customValue instanceof BigInteger) {
      return bindBigDecimalForNumeric(
          new BigDecimal((BigInteger) customValue), normalizedSourceType);
    }
    if (customValue instanceof Double || customValue instanceof Float) {
      return bindFloatingNumberForNumeric((Number) customValue, normalizedSourceType);
    }
    // Booleans or other arbitrary objects targeting numeric columns are never bound as OID BOOL
    // (which has no implicit cast to numeric/int in PostgreSQL); bind via Types.OTHER.
    return PreparedStatementValue.ofUnspecified(
        DMLGeneratorUtils.removeNullBytes(customValue.toString()));
  }

  private static PreparedStatementValue bindLongForNumeric(
      long value, String normalizedSourceType) {
    if (FLOAT4_TYPES.contains(normalizedSourceType)) {
      return PreparedStatementValue.ofFloat((float) value);
    }
    if (FLOAT8_TYPES.contains(normalizedSourceType)) {
      return PreparedStatementValue.ofDouble((double) value);
    }
    // OID INT8 (20) works with int2/int4/int8 B-tree indexes and casts implicitly to numeric.
    return PreparedStatementValue.ofLong(value);
  }

  private static PreparedStatementValue bindBigDecimalForNumeric(
      BigDecimal decimalValue, String normalizedSourceType) {
    if (FLOAT4_TYPES.contains(normalizedSourceType)) {
      float f = decimalValue.floatValue();
      // Reject silent overflow to Infinity or underflow to 0.0 for non-zero finite decimals.
      if (Float.isFinite(f) && (f != 0.0f || decimalValue.signum() == 0)) {
        return PreparedStatementValue.ofFloat(f);
      }
      return PreparedStatementValue.ofUnspecified(decimalValue.toString());
    }
    if (FLOAT8_TYPES.contains(normalizedSourceType)) {
      double d = decimalValue.doubleValue();
      if (Double.isFinite(d) && (d != 0.0d || decimalValue.signum() == 0)) {
        return PreparedStatementValue.ofDouble(d);
      }
      return PreparedStatementValue.ofUnspecified(decimalValue.toString());
    }
    if (INTEGER_TYPES.contains(normalizedSourceType)) {
      try {
        return PreparedStatementValue.ofLong(decimalValue.longValueExact());
      } catch (ArithmeticException e) {
        // Fractional or out-of-long-range values fall through to BigDecimal/Types.OTHER.
      }
    }
    if (isWithinPostgresNumericBounds(decimalValue)) {
      return PreparedStatementValue.ofBigDecimal(decimalValue);
    }
    return PreparedStatementValue.ofUnspecified(decimalValue.toString());
  }

  private static PreparedStatementValue bindFloatingNumberForNumeric(
      Number value, String normalizedSourceType) {
    if (FLOAT4_TYPES.contains(normalizedSourceType)) {
      if (value instanceof Float) {
        return PreparedStatementValue.ofFloat((Float) value);
      }
      double d = value.doubleValue();
      if (!Double.isFinite(d)) {
        return PreparedStatementValue.ofFloat((float) d);
      }
      float f = (float) d;
      if (Float.isFinite(f) && (f != 0.0f || d == 0.0d)) {
        return PreparedStatementValue.ofFloat(f);
      }
      return PreparedStatementValue.ofUnspecified(value.toString());
    }
    double d = (value instanceof Float) ? Double.parseDouble(value.toString()) : (Double) value;
    if (!Double.isFinite(d)) {
      return bindNonFiniteForNumeric(value.toString(), normalizedSourceType);
    }
    if (FLOAT8_TYPES.contains(normalizedSourceType)) {
      return PreparedStatementValue.ofDouble(d);
    }
    // Preserve decimal precision for numeric/decimal/integer columns.
    return bindBigDecimalForNumeric(new BigDecimal(value.toString()), normalizedSourceType);
  }

  private static PreparedStatementValue bindNonFiniteForNumeric(
      String nonFiniteText, String normalizedSourceType) {
    if (FLOAT4_TYPES.contains(normalizedSourceType)) {
      return PreparedStatementValue.ofFloat((float) parseNonFiniteDouble(nonFiniteText));
    }
    if (FLOAT8_TYPES.contains(normalizedSourceType)) {
      return PreparedStatementValue.ofDouble(parseNonFiniteDouble(nonFiniteText));
    }
    // PostgreSQL numeric accepts 'NaN'/'Infinity'/'-Infinity' via Types.OTHER; integer columns
    // cleanly reject them at execution time.
    return PreparedStatementValue.ofUnspecified(nonFiniteText);
  }

  /**
   * Binds a string targeting a PostgreSQL numeric column. Integer literals for integer columns bind
   * as {@link Long} (preserving B-tree index usage on {@code DELETE}); decimals and scientific
   * notation bind with exact {@link BigDecimal} precision for {@code numeric}/{@code decimal} and
   * checked {@link Float}/{@link Double} for {@code real}/{@code double precision} (preventing
   * silent overflow or underflow). Any other string (including SQL injection payloads or huge digit
   * strings) binds via {@link Types#OTHER} as data.
   */
  @VisibleForTesting
  static PreparedStatementValue toNumericLiteralValue(String value, String normalizedSourceType) {
    String cleaned = DMLGeneratorUtils.removeNullBytes(value);
    String trimmed = cleaned.trim();
    if (trimmed.isEmpty()) {
      return PreparedStatementValue.ofUnspecified(cleaned);
    }

    if (DMLGeneratorUtils.isNonFiniteLiteral(trimmed)) {
      return bindNonFiniteForNumeric(trimmed, normalizedSourceType);
    }

    // Fast integer path for integer columns to bind OID INT8 rather than NUMERIC.
    if (INTEGER_TYPES.contains(normalizedSourceType)
        && INTEGER_LITERAL.matcher(trimmed).matches()) {
      try {
        return PreparedStatementValue.ofLong(Long.parseLong(trimmed));
      } catch (NumberFormatException e) {
        // Out-of-long-range integer falls through to bounded BigDecimal/Types.OTHER below.
      }
    }

    // Length pre-check guards against O(N^2) BigDecimal parsing DoS on huge digit strings.
    if (trimmed.length() > MAX_BIG_DECIMAL_TEXT_LENGTH) {
      return PreparedStatementValue.ofUnspecified(cleaned);
    }

    if (INTEGER_LITERAL.matcher(trimmed).matches()
        || DECIMAL_LITERAL.matcher(trimmed).matches()
        || SCIENTIFIC_LITERAL.matcher(trimmed).matches()) {
      if (FLOAT4_TYPES.contains(normalizedSourceType)) {
        return parseCheckedFloat(trimmed, cleaned);
      }
      if (FLOAT8_TYPES.contains(normalizedSourceType)) {
        return parseCheckedDouble(trimmed, cleaned);
      }
      try {
        return bindBigDecimalForNumeric(new BigDecimal(trimmed), normalizedSourceType);
      } catch (NumberFormatException | ArithmeticException e) {
        // Fall through to untyped string binding.
      }
      return PreparedStatementValue.ofUnspecified(cleaned);
    }

    return PreparedStatementValue.ofUnspecified(cleaned);
  }

  private static PreparedStatementValue parseCheckedFloat(String trimmed, String cleaned) {
    float f = Float.parseFloat(trimmed);
    // Avoid silently turning overflow into Infinity or underflow into 0.0.
    if (Float.isFinite(f) && (f != 0.0f || !hasNonZeroMantissaDigit(trimmed))) {
      return PreparedStatementValue.ofFloat(f);
    }
    return PreparedStatementValue.ofUnspecified(cleaned);
  }

  private static PreparedStatementValue parseCheckedDouble(String trimmed, String cleaned) {
    double d = Double.parseDouble(trimmed);
    if (Double.isFinite(d) && (d != 0.0d || !hasNonZeroMantissaDigit(trimmed))) {
      return PreparedStatementValue.ofDouble(d);
    }
    return PreparedStatementValue.ofUnspecified(cleaned);
  }

  private static boolean hasNonZeroMantissaDigit(String numericLiteral) {
    for (int i = 0; i < numericLiteral.length(); i++) {
      char c = numericLiteral.charAt(i);
      if (c == 'e' || c == 'E') {
        break;
      }
      if (c >= '1' && c <= '9') {
        return true;
      }
    }
    return false;
  }

  private static boolean isWithinPostgresNumericBounds(BigDecimal bd) {
    long scale = bd.scale();
    long integerDigits = (long) bd.precision() - scale;
    return scale <= PG_NUMERIC_MAX_SCALE && integerDigits <= PG_NUMERIC_MAX_INTEGER_DIGITS;
  }

  private static double parseNonFiniteDouble(String text) {
    String lower = text.trim().toLowerCase(Locale.ROOT);
    if ("nan".equals(lower)) {
      return Double.NaN;
    }
    if ("-infinity".equals(lower)) {
      return Double.NEGATIVE_INFINITY;
    }
    return Double.POSITIVE_INFINITY;
  }

  /**
   * Formats a Spanner {@link JSONArray} as a PostgreSQL array literal ({@code {"a","b",NULL}}),
   * Base64-decoding {@code BYTES}/{@code PG_BYTEA} elements to PostgreSQL hex bytea text, escaping
   * backslashes and double quotes, and stripping NUL bytes.
   */
  private static String formatPostgresArrayLiteral(JSONArray array, @Nullable Type elementType) {
    boolean isBytesElement =
        elementType != null
            && (elementType.getCode() == Type.Code.BYTES
                || elementType.getCode() == Type.Code.PG_BYTEA);
    StringBuilder sb = new StringBuilder("{");
    for (int i = 0; i < array.length(); i++) {
      if (i > 0) {
        sb.append(',');
      }
      if (array.isNull(i)) {
        sb.append("NULL");
      } else {
        String elem =
            isBytesElement
                ? toPostgresHexByteaText(Base64.getDecoder().decode(array.getString(i)))
                : DMLGeneratorUtils.removeNullBytes(array.get(i).toString());
        sb.append('"')
            .append(StringUtils.replace(StringUtils.replace(elem, "\\", "\\\\"), "\"", "\\\""))
            .append('"');
      }
    }
    return sb.append('}').toString();
  }

  /**
   * Formats bytes using PostgreSQL's canonical {@code bytea} hex representation ({@code \x...}).
   */
  private static String toPostgresHexByteaText(byte[] bytes) {
    StringBuilder sb = new StringBuilder(2 + bytes.length * 2);
    sb.append("\\x");
    for (byte b : bytes) {
      sb.append(HEX_DIGITS[(b >>> 4) & 0xF]).append(HEX_DIGITS[b & 0xF]);
    }
    return sb.toString();
  }

  private static boolean isNumericType(String normalizedSourceType) {
    return INTEGER_TYPES.contains(normalizedSourceType)
        || FLOAT4_TYPES.contains(normalizedSourceType)
        || FLOAT8_TYPES.contains(normalizedSourceType)
        || DECIMAL_TYPES.contains(normalizedSourceType);
  }

  @VisibleForTesting
  static String normalizeSourceType(@Nullable String sourceType) {
    if (sourceType == null) {
      return "";
    }
    String withoutModifiers = PAREN_MODIFIER.matcher(sourceType).replaceAll(" ");
    // Collapse whitespace and trim; preserve "[]" suffix without preceding space.
    String collapsed = WHITESPACE.matcher(withoutModifiers).replaceAll(" ").trim();
    return StringUtils.replace(collapsed, " []", "[]").toLowerCase(Locale.ROOT);
  }
}
