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
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Generates parameterized DML statements for PostgreSQL.
 *
 * <p>Every column value (including {@code NULL}s, custom transformation outputs, and unknown column
 * types) is bound as a {@link java.sql.PreparedStatement} parameter. Only template-generated SQL
 * and double-quote-escaped identifiers appear in the SQL text.
 *
 * <p>PostgreSQL does not implicitly cast {@code VARCHAR} parameters (sent by {@code pgjdbc} for
 * {@code setString}) into strictly typed columns such as {@code jsonb}, {@code uuid}, {@code date},
 * {@code time}, arrays, or enums. Bindings are therefore dispatched once by the PostgreSQL column
 * category:
 *
 * <ul>
 *   <li><b>Character types</b> ({@code text}, {@code character varying}, {@code character}, {@code
 *       name}): {@code ofString}; {@code BYTES}/{@code byte[]} formatted as PostgreSQL hex text
 *       ({@code \x...}).
 *   <li><b>Timestamp types</b> ({@code timestamp}, {@code timestamptz}): Spanner values use {@code
 *       ?::timestamptz} + {@code ofUntypedString} (and {@code ?::timestamptz} + SQL {@code NULL}
 *       for null values); custom values use plain {@code ?} + {@code ofUntypedString}.
 *   <li><b>Boolean</b>: {@code ofBoolean} for booleans and {@code "true"}/{@code "false"}; other
 *       inputs via {@code ofUntypedString}.
 *   <li><b>Integer types</b> ({@code smallint}, {@code integer}, {@code bigint}): {@code ofLong}
 *       for exact integers within {@code long} range (preserving B-tree index usage), {@code
 *       ofBigDecimal} for in-bounds fractional decimals or out-of-{@code long}-range integers, else
 *       {@code ofUntypedString}.
 *   <li><b>{@code real} ({@code float4})</b>: {@code ofUntypedString} so PostgreSQL always resolves
 *       the parameter to {@code float4} regardless of {@code pgjdbc} binary-transfer mode.
 *   <li><b>{@code double precision} ({@code float8})</b>: {@code ofDouble} when finite and in range
 *       (or non-finite literal), else {@code ofUntypedString}.
 *   <li><b>{@code numeric}/{@code decimal}</b>: {@code ofBigDecimal} when within PostgreSQL
 *       precision/scale bounds and length cap, else {@code ofUntypedString}.
 *   <li><b>All other types</b> ({@code bytea}, {@code json}, {@code jsonb}, {@code uuid}, {@code
 *       date}, {@code time}, arrays, {@code USER-DEFINED}, unknown): {@code ofBytes} for Spanner
 *       {@code BYTES} or custom {@code byte[]}; otherwise {@code ofUntypedString}.
 * </ul>
 */
public class PostgreSQLDMLGenerator implements IDMLGenerator {

  /** SQL fragment casting a bound UTC timestamp string to {@code timestamptz}. */
  private static final String TIMESTAMPTZ_PLACEHOLDER = "?::timestamptz";

  /** PostgreSQL NUMERIC precision limits (up to 131072 integer digits, scale up to 16383). */
  private static final int PG_NUMERIC_MAX_INTEGER_DIGITS = 131072;

  private static final int PG_NUMERIC_MAX_SCALE = 16383;

  /**
   * Character length cap for Java {@link BigDecimal#BigDecimal(String)} parsing to prevent CPU DoS
   * on huge digit strings. Longer values fall back to {@link
   * PreparedStatementValue#ofUntypedString} so PostgreSQL's native parser handles them.
   */
  private static final int MAX_BIG_DECIMAL_TEXT_LENGTH = 2048;

  /** Matches parenthesized type modifiers such as {@code (255)} or {@code (10, 2)}. */
  private static final Pattern PAREN_MODIFIER = Pattern.compile("\\([^)]*\\)");

  /** Matches runs of whitespace when normalizing PostgreSQL type names. */
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");

  /** Matches signed base-10 integer literals (for example {@code -42}, {@code +7}). */
  private static final Pattern INTEGER_LITERAL = Pattern.compile("[+-]?\\d+");

  /** Matches fixed-point decimal literals (for example {@code 1.5}, {@code .5}, {@code 5.}). */
  private static final Pattern DECIMAL_LITERAL = Pattern.compile("[+-]?(\\d+\\.\\d*|\\.\\d+)");

  /** Matches scientific-notation numeric literals (for example {@code 1.25E-10}). */
  private static final Pattern SCIENTIFIC_LITERAL =
      Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)[eE][+-]?\\d+");

  /** Lower-cased text of non-finite float / numeric literals. */
  private static final ImmutableSet<String> NON_FINITE_VALUES =
      ImmutableSet.of("nan", "infinity", "+infinity", "-infinity");

  /**
   * Column binding mapper delegating non-null and null Spanner values to {@link
   * #getMappedColumnBinding} and {@link #getNullColumnBinding} (preserving {@code ?::timestamptz}
   * for null timestamp columns).
   */
  private static final DMLGeneratorUtils.ColumnBindingMapper COLUMN_BINDING_MAPPER =
      new DMLGeneratorUtils.ColumnBindingMapper() {
        @Override
        public ColumnBinding getColumnBinding(
            Column spannerColDef,
            SourceColumn sourceColDef,
            JSONObject valuesJson,
            String sourceDbTimezoneOffset) {
          return getMappedColumnBinding(
              spannerColDef, sourceColDef, valuesJson, sourceDbTimezoneOffset);
        }

        @Override
        public ColumnBinding getNullColumnBinding(Column spannerColDef, SourceColumn sourceColDef) {
          return PostgreSQLDMLGenerator.getNullColumnBinding(sourceColDef);
        }
      };

  /**
   * Binding category for a PostgreSQL column type.
   *
   * <p>Recognizes both {@code information_schema.columns.data_type} names emitted by {@code
   * PostgreSQLInformationSchemaScanner} and standard PostgreSQL aliases (such as {@code varchar},
   * {@code int4}, {@code timestamptz}, {@code bool}) that may appear in tests.
   */
  @VisibleForTesting
  enum PgColumnType {
    CHARACTER,
    TIMESTAMP,
    BOOLEAN,
    INTEGER,
    FLOAT4,
    FLOAT8,
    DECIMAL,
    OTHER;

    static PgColumnType fromSourceType(@Nullable String rawPgType) {
      String normalized = normalizeSourceType(rawPgType);
      if (isTimestampName(normalized)) {
        return TIMESTAMP;
      }
      switch (normalized) {
        case "varchar":
        case "character varying":
        case "char":
        case "character":
        case "bpchar":
        case "text":
        case "name":
          return CHARACTER;
        case "boolean":
        case "bool":
          return BOOLEAN;
        case "smallint":
        case "int2":
        case "integer":
        case "int":
        case "int4":
        case "bigint":
        case "int8":
        case "smallserial":
        case "serial":
        case "bigserial":
          return INTEGER;
        case "real":
        case "float4":
          return FLOAT4;
        case "double precision":
        case "float8":
          return FLOAT8;
        case "numeric":
        case "decimal":
          return DECIMAL;
        default:
          // Includes bytea, json/jsonb, uuid, date/time, arrays, USER-DEFINED (enums/citext/
          // domains), and unknown types. All bind untyped via Types.OTHER so PostgreSQL resolves
          // the column's exact type and operators.
          return OTHER;
      }
    }

    private static boolean isTimestampName(String normalized) {
      return "timestamp".equals(normalized)
          || "timestamp without time zone".equals(normalized)
          || "timestamp with time zone".equals(normalized)
          || "timestamptz".equals(normalized);
    }
  }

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
            COLUMN_BINDING_MAPPER,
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
   * Builds {@code DELETE FROM "t" WHERE "pk1" = ? AND ...}. Columns whose value is {@code NULL} in
   * this record (for example non-PK columns included when the table has a generated primary key)
   * emit {@code IS NULL} instead of {@code = ?} because {@code = NULL} never matches in SQL.
   */
  private static DMLGeneratorResponse getDeleteStatement(
      String tableName, Map<String, ColumnBinding> pkColumnBindings) {
    List<String> conditions = new ArrayList<>(pkColumnBindings.size());
    List<Object> params = new ArrayList<>(pkColumnBindings.size());
    for (Map.Entry<String, ColumnBinding> entry : pkColumnBindings.entrySet()) {
      ColumnBinding binding = entry.getValue();
      if (isNullBinding(binding)) {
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

  /**
   * Returns {@code true} if {@code binding} represents a single SQL {@code NULL} value regardless
   * of whether its placeholder carries a type cast (such as {@code ?::timestamptz}).
   */
  @VisibleForTesting
  static boolean isNullBinding(ColumnBinding binding) {
    return binding.getParams().size() == 1 && binding.getParams().get(0).isNull();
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
            COLUMN_BINDING_MAPPER,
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
   *
   * @throws NullPointerException if {@code identifier} is null
   */
  @VisibleForTesting
  static String quoteIdentifier(String identifier) {
    Preconditions.checkNotNull(identifier, "Identifier must not be null");
    return "\"" + StringUtils.replace(identifier, "\"", "\"\"") + "\"";
  }

  /**
   * Returns a SQL {@code NULL} binding whose placeholder matches the non-null placeholder of the
   * PostgreSQL column so the generated SQL text stays stable for {@code pgjdbc} statement caching.
   */
  @VisibleForTesting
  static ColumnBinding getNullColumnBinding(SourceColumn sourceColDef) {
    PgColumnType pgType = PgColumnType.fromSourceType(sourceColDef.type());
    if (pgType == PgColumnType.TIMESTAMP) {
      return ColumnBinding.of(
          TIMESTAMPTZ_PLACEHOLDER, ImmutableList.of(PreparedStatementValue.nullValue(Types.NULL)));
    }
    return ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));
  }

  /**
   * Maps a non-null Spanner column value to a {@link ColumnBinding} based on the Spanner column
   * type and the PostgreSQL column type.
   *
   * @throws InvalidDMLGenerationException if the JSON value cannot be decoded or converted for the
   *     column (error message contains column name and types only, never the row value)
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
    PgColumnType pgType = PgColumnType.fromSourceType(sourceColDef.type());

    try {
      // Spanner BYTES values are Base64 encoded in the change stream. Bind raw bytes for bytea and
      // non-character columns; for character columns, format as PostgreSQL hex bytea text (\x...)
      // so INSERT and DELETE work symmetrically without text=bytea operator errors.
      if (code == Type.Code.BYTES || code == Type.Code.PG_BYTEA) {
        byte[] bytes = Base64.getDecoder().decode(valuesJson.getString(colName));
        if (pgType == PgColumnType.CHARACTER) {
          return ColumnBinding.of(PreparedStatementValue.ofString(toPostgresHexByteaText(bytes)));
        }
        return ColumnBinding.of(PreparedStatementValue.ofBytes(bytes));
      }

      switch (pgType) {
        case CHARACTER:
          String charValue = getSpannerTextValue(colType, valuesJson, colName);
          return ColumnBinding.of(PreparedStatementValue.ofString(removeNullBytes(charValue)));
        case TIMESTAMP:
          // Spanner timestamps are UTC. Casting via ?::timestamptz converts to the database session
          // timezone for timestamp-without-tz columns (sourceDbTimezoneOffset is not applied).
          String tsValue = getSpannerTextValue(colType, valuesJson, colName);
          return ColumnBinding.of(
              TIMESTAMPTZ_PLACEHOLDER,
              ImmutableList.of(PreparedStatementValue.ofUntypedString(removeNullBytes(tsValue))));
        case BOOLEAN:
          return ColumnBinding.of(getBooleanBindingValue(colType, valuesJson, colName));
        case INTEGER:
        case FLOAT4:
        case FLOAT8:
        case DECIMAL:
          return ColumnBinding.of(getNumberBindingValue(colType, pgType, valuesJson, colName));
        case OTHER:
        default:
          // Structured, temporal, binary-from-string, arrays (e.g. from Spanner STRING),
          // USER-DEFINED (enums/domains), and unknown columns use Types.OTHER so pgjdbc sends OID
          // UNSPECIFIED and PostgreSQL infers the type.
          // TODO: Add PostgreSQL array literal formatting and ?::timestamptz[] casting when
          // AssignShardIdFn supports Spanner ARRAY columns end-to-end.
          String otherValue = getSpannerTextValue(colType, valuesJson, colName);
          return ColumnBinding.of(
              PreparedStatementValue.ofUntypedString(removeNullBytes(otherValue)));
      }
    } catch (JSONException | NumberFormatException e) {
      // Omit the cause because org.json's JSONException and NumberFormatException embed raw column
      // values in their messages, which SourceWriterFn appends to DLQ error records.
      throw new InvalidDMLGenerationException(
          String.format(
              "Failed to convert column %s (Spanner type %s, PostgreSQL type %s): %s",
              sourceColDef.name(), colType, sourceColDef.type(), e.getClass().getSimpleName()));
    } catch (IllegalArgumentException e) {
      // Preserve cause/stack trace for non-value-bearing errors such as invalid Base64 decoding.
      throw new InvalidDMLGenerationException(
          String.format(
              "Failed to convert column %s (Spanner type %s, PostgreSQL type %s): %s",
              sourceColDef.name(), colType, sourceColDef.type(), e.getClass().getSimpleName()),
          e);
    }
  }

  /**
   * Maps a custom transformation output for a PostgreSQL column to a {@link ColumnBinding}.
   * Dispatching follows the PostgreSQL column category so {@code INSERT} and {@code DELETE} bind
   * compatible OIDs. Values are always bound as data (never SQL) without forced timezone casting.
   */
  @VisibleForTesting
  static ColumnBinding getCustomValueBinding(
      SourceColumn sourceColDef, @Nullable Object customValue) {
    if (customValue == null || JSONObject.NULL.equals(customValue)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));
    }
    PgColumnType pgType = PgColumnType.fromSourceType(sourceColDef.type());

    // Character columns must always receive VARCHAR (never bytea/number/bool OIDs) so DELETE works.
    if (pgType == PgColumnType.CHARACTER) {
      if (customValue instanceof byte[]) {
        return ColumnBinding.of(
            PreparedStatementValue.ofString(toPostgresHexByteaText((byte[]) customValue)));
      }
      return ColumnBinding.of(
          PreparedStatementValue.ofString(removeNullBytes(customValue.toString())));
    }

    // Raw byte[] targeting non-character columns binds directly via setBytes.
    if (customValue instanceof byte[]) {
      return ColumnBinding.of(PreparedStatementValue.ofBytes((byte[]) customValue));
    }

    switch (pgType) {
      case BOOLEAN:
        if (customValue instanceof Boolean) {
          return ColumnBinding.of(PreparedStatementValue.ofBoolean((Boolean) customValue));
        }
        return ColumnBinding.of(booleanTextToParam(customValue.toString()));
      case INTEGER:
      case FLOAT4:
      case FLOAT8:
      case DECIMAL:
        return ColumnBinding.of(customNumberToParam(customValue, pgType));
      case TIMESTAMP:
      case OTHER:
      default:
        // Custom timestamp values use plain '?' without ::timestamptz so user-formatted values are
        // not double-converted; structured/array/unknown types bind untyped via Types.OTHER.
        return ColumnBinding.of(
            PreparedStatementValue.ofUntypedString(removeNullBytes(customValue.toString())));
    }
  }

  private static PreparedStatementValue getBooleanBindingValue(
      Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (code == Type.Code.BOOL || code == Type.Code.PG_BOOL) {
      return PreparedStatementValue.ofBoolean(valuesJson.getBoolean(colName));
    }
    return booleanTextToParam(getSpannerTextValue(colType, valuesJson, colName));
  }

  private static PreparedStatementValue booleanTextToParam(String value) {
    String cleaned = removeNullBytes(value);
    String trimmed = cleaned.trim();
    if ("true".equalsIgnoreCase(trimmed)) {
      return PreparedStatementValue.ofBoolean(true);
    }
    if ("false".equalsIgnoreCase(trimmed)) {
      return PreparedStatementValue.ofBoolean(false);
    }
    // Delegate other PostgreSQL boolean literals ("0", "1", "t", "f", "yes", "no") and invalid
    // inputs to PostgreSQL's boolin via Types.OTHER rather than binding as integer/numeric.
    return PreparedStatementValue.ofUntypedString(cleaned);
  }

  private static PreparedStatementValue getNumberBindingValue(
      Type colType, PgColumnType pgType, JSONObject valuesJson, String colName) {
    // Bind real (float4) untyped so PostgreSQL always resolves float4in/float4eq even when pgjdbc
    // binaryTransfer is disabled (where setFloat falls back to OID float8).
    if (pgType == PgColumnType.FLOAT4) {
      String text = getSpannerTextValue(colType, valuesJson, colName);
      return PreparedStatementValue.ofUntypedString(removeNullBytes(text));
    }

    Type.Code code = colType.getCode();
    if (DMLGeneratorUtils.isFloatOrPgNumeric(code) || code == Type.Code.NUMERIC) {
      String nonFiniteText = DMLGeneratorUtils.getNonFiniteText(valuesJson, colName);
      if (nonFiniteText != null) {
        return nonFiniteToNumberParam(nonFiniteText, pgType);
      }
      Object raw = valuesJson.get(colName);
      // Dispatch Double/Float directly so -0.0 keeps its sign bit (org.json parses -0.0 as Double
      // and getBigDecimal would drop the sign) and numeric targets avoid new BigDecimal(double)
      // binary expansion.
      if (raw instanceof Double || raw instanceof Float) {
        return floatingNumberToParam((Number) raw, pgType);
      }
      // Guard against O(N^2) BigDecimal parsing on oversized numeric strings before getBigDecimal.
      if (raw instanceof String && ((String) raw).trim().length() > MAX_BIG_DECIMAL_TEXT_LENGTH) {
        return PreparedStatementValue.ofUntypedString(removeNullBytes((String) raw));
      }
      BigDecimal decimalValue = valuesJson.getBigDecimal(colName);
      String originalText = (raw instanceof String) ? removeNullBytes((String) raw) : null;
      return decimalToNumberParam(decimalValue, pgType, originalText);
    }

    if (code == Type.Code.INT64 || code == Type.Code.PG_INT8) {
      // Spanner change streams serialize INT64 as JSON strings, while callers/tests may pass JSON
      // numbers.
      Object raw = valuesJson.get(colName);
      if (raw instanceof Long || raw instanceof Integer || raw instanceof Short) {
        return longToNumberParam(((Number) raw).longValue(), pgType);
      }
      return numberTextToParam((raw instanceof String) ? (String) raw : raw.toString(), pgType);
    }

    String stringValue = getSpannerTextValue(colType, valuesJson, colName);
    return numberTextToParam(stringValue, pgType);
  }

  private static PreparedStatementValue customNumberToParam(
      Object customValue, PgColumnType pgType) {
    // Bind real (float4) untyped so PostgreSQL always resolves float4 regardless of transfer mode.
    if (pgType == PgColumnType.FLOAT4) {
      return PreparedStatementValue.ofUntypedString(removeNullBytes(customValue.toString()));
    }
    if (customValue instanceof String) {
      return numberTextToParam((String) customValue, pgType);
    }
    if (customValue instanceof Long
        || customValue instanceof Integer
        || customValue instanceof Short
        || customValue instanceof Byte) {
      return longToNumberParam(((Number) customValue).longValue(), pgType);
    }
    if (customValue instanceof BigDecimal) {
      return decimalToNumberParam((BigDecimal) customValue, pgType, null);
    }
    if (customValue instanceof BigInteger) {
      return decimalToNumberParam(new BigDecimal((BigInteger) customValue), pgType, null);
    }
    if (customValue instanceof Double || customValue instanceof Float) {
      return floatingNumberToParam((Number) customValue, pgType);
    }
    // Booleans or other arbitrary objects targeting number columns must never bind as OID BOOL
    // (which has no implicit cast to numeric/int in PostgreSQL); bind untyped via Types.OTHER.
    return PreparedStatementValue.ofUntypedString(removeNullBytes(customValue.toString()));
  }

  private static PreparedStatementValue longToNumberParam(long value, PgColumnType pgType) {
    if (pgType == PgColumnType.FLOAT8) {
      return PreparedStatementValue.ofDouble((double) value);
    }
    if (pgType == PgColumnType.DECIMAL) {
      return PreparedStatementValue.ofBigDecimal(BigDecimal.valueOf(value));
    }
    // OID INT8 (20) uses int2/int4/int8 B-tree indexes on DELETE.
    return PreparedStatementValue.ofLong(value);
  }

  private static PreparedStatementValue decimalToNumberParam(
      BigDecimal decimalValue, PgColumnType pgType, @Nullable String originalText) {
    if (pgType == PgColumnType.FLOAT8) {
      double d = decimalValue.doubleValue();
      // BigDecimal drops the sign of -0.0; restore IEEE 754 -0.0d when the original text was a
      // signed negative zero literal (decimalValue.signum() == 0 distinguishes zero from negative
      // subnormal underflow like "-1e-400" where signum() == -1).
      if (d == 0.0d
          && decimalValue.signum() == 0
          && originalText != null
          && originalText.trim().startsWith("-")) {
        d = -0.0d;
      }
      // Fall back to untyped binding on overflow to Infinity or underflow to 0.0 so PostgreSQL
      // validates the range instead of silently corrupting the value.
      if (Double.isFinite(d) && (d != 0.0d || decimalValue.signum() == 0)) {
        return PreparedStatementValue.ofDouble(d);
      }
      return PreparedStatementValue.ofUntypedString(
          originalText != null ? originalText : decimalValue.toString());
    }
    if (pgType == PgColumnType.INTEGER) {
      try {
        return PreparedStatementValue.ofLong(decimalValue.longValueExact());
      } catch (ArithmeticException e) {
        // Fractional or out-of-long-range values fall through to bounded BigDecimal so PostgreSQL
        // performs assignment casting (for example 1.5 -> 2) or range validation.
      }
    }
    if (isWithinPostgresNumericBounds(decimalValue)) {
      return PreparedStatementValue.ofBigDecimal(decimalValue);
    }
    return PreparedStatementValue.ofUntypedString(
        originalText != null ? originalText : decimalValue.toString());
  }

  private static PreparedStatementValue floatingNumberToParam(Number value, PgColumnType pgType) {
    // Widen Float via its decimal text so e.g. 1.1f becomes 1.1d instead of 1.100000023841858d.
    double d = (value instanceof Float) ? Double.parseDouble(value.toString()) : (Double) value;
    if (!Double.isFinite(d)) {
      return nonFiniteToNumberParam(value.toString(), pgType);
    }
    if (pgType == PgColumnType.FLOAT8) {
      return PreparedStatementValue.ofDouble(d);
    }
    // Preserve exact decimal text for numeric/decimal/integer columns.
    return decimalToNumberParam(new BigDecimal(value.toString()), pgType, value.toString());
  }

  private static PreparedStatementValue nonFiniteToNumberParam(
      String nonFiniteText, PgColumnType pgType) {
    if (pgType == PgColumnType.FLOAT8) {
      return PreparedStatementValue.ofDouble(parseNonFiniteDouble(nonFiniteText));
    }
    // Delegate non-finite literals for numeric (Infinity supported on PG 14+, NaN on all versions)
    // and integer columns to PostgreSQL via Types.OTHER so the server accepts or rejects them.
    return PreparedStatementValue.ofUntypedString(nonFiniteText);
  }

  /**
   * Converts a string targeting a PostgreSQL number column into a {@link PreparedStatementValue}.
   * Integer literals for integer columns bind as {@link Long}; decimals and scientific notation
   * bind with exact {@link BigDecimal} precision for {@code numeric}/{@code decimal} and
   * range-checked {@link Double} for {@code double precision}; {@code real} and any non-numeric,
   * oversized, or out-of-bounds text bind via {@link Types#OTHER} as data.
   */
  private static PreparedStatementValue numberTextToParam(String value, PgColumnType pgType) {
    String cleaned = removeNullBytes(value);
    PreparedStatementValue typed = tryParseNumber(cleaned.trim(), cleaned, pgType);
    return typed != null ? typed : PreparedStatementValue.ofUntypedString(cleaned);
  }

  @Nullable
  private static PreparedStatementValue tryParseNumber(
      String trimmed, String cleaned, PgColumnType pgType) {
    if (trimmed.isEmpty()) {
      return null;
    }
    if (isNonFiniteLiteral(trimmed)) {
      return nonFiniteToNumberParam(trimmed, pgType);
    }
    if (trimmed.length() > MAX_BIG_DECIMAL_TEXT_LENGTH) {
      return null;
    }
    if (INTEGER_LITERAL.matcher(trimmed).matches()) {
      if (pgType == PgColumnType.INTEGER) {
        try {
          return PreparedStatementValue.ofLong(Long.parseLong(trimmed));
        } catch (NumberFormatException e) {
          // Out-of-long-range integer falls through to BigDecimal bounds check below.
        }
      }
      return decimalToNumberParam(new BigDecimal(trimmed), pgType, cleaned);
    }
    if (DECIMAL_LITERAL.matcher(trimmed).matches()
        || SCIENTIFIC_LITERAL.matcher(trimmed).matches()) {
      try {
        return decimalToNumberParam(new BigDecimal(trimmed), pgType, cleaned);
      } catch (NumberFormatException e) {
        // Exponent overflow in BigDecimal(String) falls back to untyped binding.
        return null;
      }
    }
    return null;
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
   * Returns the text of a non-null, non-BYTES Spanner value in {@code valuesJson}. Preserves exact
   * string-encoded {@code NUMERIC}/{@code PG_NUMERIC} text (avoiding scientific-notation
   * reformatting such as {@code 0.0000001} -> {@code 1E-7}), preserves {@code -0.0} sign bits for
   * floating-point values, handles numeric JSON primitives for non-float Spanner columns, and
   * delegates booleans and string arrays to {@link DMLGeneratorUtils#getSpannerValueAsString}.
   */
  private static String getSpannerTextValue(Type colType, JSONObject valuesJson, String colName) {
    Type.Code code = colType.getCode();
    if (code == Type.Code.NUMERIC || code == Type.Code.PG_NUMERIC) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        return (String) raw;
      }
      if (raw instanceof Double || raw instanceof Float) {
        if (!Double.isFinite(((Number) raw).doubleValue())) {
          return raw.toString();
        }
        return new BigDecimal(raw.toString()).stripTrailingZeros().toPlainString();
      }
      BigDecimal bd = valuesJson.getBigDecimal(colName);
      return isWithinPostgresNumericBounds(bd) ? bd.toPlainString() : bd.toString();
    }
    if (DMLGeneratorUtils.isFloatOrPgNumeric(code)) {
      // PG_NUMERIC is handled above; remaining codes are FLOAT32/FLOAT64/PG_FLOAT4/PG_FLOAT8.
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        String trimmed = ((String) raw).trim();
        return isNonFiniteLiteral(trimmed) ? trimmed : (String) raw;
      }
      if (raw instanceof Double || raw instanceof Float) {
        return raw.toString();
      }
      return DMLGeneratorUtils.getSpannerValueAsString(colType, valuesJson, colName);
    }
    if (code == Type.Code.BOOL
        || code == Type.Code.PG_BOOL
        || DMLGeneratorUtils.isStringArray(colType)) {
      return DMLGeneratorUtils.getSpannerValueAsString(colType, valuesJson, colName);
    }
    Object raw = valuesJson.get(colName);
    return (raw instanceof String) ? (String) raw : raw.toString();
  }

  private static boolean isNonFiniteLiteral(@Nullable String text) {
    return text != null && NON_FINITE_VALUES.contains(text.trim().toLowerCase(Locale.ROOT));
  }

  /** Strips NUL ({@code U+0000}) characters, which PostgreSQL rejects in UTF-8 text. */
  private static String removeNullBytes(String input) {
    return StringUtils.replace(input, "\u0000", "");
  }

  /**
   * Formats bytes using PostgreSQL's default {@code bytea_output = hex} representation ({@code
   * \x...}).
   */
  private static String toPostgresHexByteaText(byte[] bytes) {
    return "\\x" + HexFormat.of().formatHex(bytes);
  }

  /**
   * Normalizes a PostgreSQL column type string by stripping parenthesized modifiers, collapsing
   * whitespace, preserving the {@code []} array suffix, and lowercasing.
   */
  @VisibleForTesting
  static String normalizeSourceType(@Nullable String pgType) {
    if (pgType == null) {
      return "";
    }
    String withoutModifiers = PAREN_MODIFIER.matcher(pgType).replaceAll(" ");
    String collapsed = WHITESPACE.matcher(withoutModifiers).replaceAll(" ").trim();
    return StringUtils.replace(collapsed, " []", "[]").toLowerCase(Locale.ROOT);
  }
}
