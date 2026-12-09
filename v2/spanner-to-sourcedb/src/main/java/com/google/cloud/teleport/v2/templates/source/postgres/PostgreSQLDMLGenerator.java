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
import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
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
 *   <li><b>{@code double precision} ({@code float8})</b>: {@code ofDouble} when finite and in range
 *       (or non-finite literal), else {@code ofUntypedString}.
 *   <li><b>{@code numeric}/{@code decimal}</b>: {@code ofBigDecimal} when within PostgreSQL
 *       precision/scale bounds and length cap, else {@code ofUntypedString}.
 *   <li><b>All other types</b> ({@code real}/{@code float4}, {@code bytea}, {@code json}, {@code
 *       jsonb}, {@code uuid}, {@code date}, {@code time}, arrays, {@code USER-DEFINED}, unknown):
 *       {@code ofBytes} for Spanner {@code BYTES} or custom {@code byte[]}; otherwise {@code
 *       ofUntypedString} (for {@code real}, this guarantees {@code float4} resolution regardless of
 *       {@code pgjdbc} binary-transfer mode).
 * </ul>
 */
public class PostgreSQLDMLGenerator implements IDMLGenerator {

  /** SQL fragment casting a bound UTC timestamp string to {@code timestamptz}. */
  private static final String TIMESTAMPTZ_PLACEHOLDER = "?::timestamptz";

  /** SQL {@code NULL} binding without a parameter type, for columns whose values bind untyped. */
  private static final ColumnBinding NULL_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.NULL));

  /** Untyped SQL {@code NULL} binding that keeps the {@code ?::timestamptz} placeholder. */
  private static final ColumnBinding NULL_TIMESTAMPTZ_BINDING =
      ColumnBinding.of(
          TIMESTAMPTZ_PLACEHOLDER, ImmutableList.of(PreparedStatementValue.nullValue(Types.NULL)));

  // SQL NULL bindings with the JDBC type of the non-null values of each column category. pgjdbc
  // reuses a server-prepared statement only while the parameter types stay the same, so a NULL
  // must not change the type of its position.
  private static final ColumnBinding NULL_VARCHAR_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.VARCHAR));
  private static final ColumnBinding NULL_BOOLEAN_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.BOOLEAN));
  private static final ColumnBinding NULL_BIGINT_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.BIGINT));
  private static final ColumnBinding NULL_DOUBLE_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.DOUBLE));
  private static final ColumnBinding NULL_DECIMAL_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.DECIMAL));
  private static final ColumnBinding NULL_VARBINARY_BINDING =
      ColumnBinding.of(PreparedStatementValue.nullValue(Types.VARBINARY));

  /** PostgreSQL NUMERIC precision limits (up to 131072 integer digits, scale up to 16383). */
  private static final int PG_NUMERIC_MAX_INTEGER_DIGITS = 131072;

  private static final int PG_NUMERIC_MAX_SCALE = 16383;

  /**
   * Character length cap for Java {@link BigDecimal#BigDecimal(String)} parsing to prevent CPU DoS
   * on huge digit strings. Longer values fall back to {@link
   * PreparedStatementValue#ofUntypedString} so PostgreSQL's native parser handles them.
   */
  private static final int MAX_BIG_DECIMAL_TEXT_LENGTH = 2048;

  /** Matches signed base-10 integer literals (for example {@code -42}, {@code +7}). */
  private static final Pattern INTEGER_LITERAL = Pattern.compile("[+-]?\\d+");

  /** Matches fixed-point decimal literals (for example {@code 1.5}, {@code .5}, {@code 5.}). */
  private static final Pattern DECIMAL_LITERAL = Pattern.compile("[+-]?(\\d+\\.\\d*|\\.\\d+)");

  /** Matches scientific-notation numeric literals (for example {@code 1.25E-10}). */
  private static final Pattern SCIENTIFIC_LITERAL =
      Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)[eE][+-]?\\d+");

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
          return getMappedColumnBinding(spannerColDef, sourceColDef, valuesJson);
        }

        @Override
        public ColumnBinding getNullColumnBinding(Column spannerColDef, SourceColumn sourceColDef) {
          return PostgreSQLDMLGenerator.getNullColumnBinding(spannerColDef, sourceColDef);
        }
      };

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
    StringBuilder sql =
        new StringBuilder("DELETE FROM ").append(quoteIdentifier(tableName)).append(" WHERE ");
    List<Object> params = new ArrayList<>(pkColumnBindings.size());
    boolean first = true;
    for (Map.Entry<String, ColumnBinding> entry : pkColumnBindings.entrySet()) {
      if (!first) {
        sql.append(" AND ");
      }
      first = false;
      ColumnBinding binding = entry.getValue();
      sql.append(quoteIdentifier(entry.getKey()));
      if (isNullBinding(binding)) {
        sql.append(" IS NULL");
      } else {
        sql.append(" = ").append(binding.getPlaceholderSql());
        params.addAll(binding.getParams());
      }
    }
    return newResponse(sql.toString(), params);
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
    FLOAT8,
    DECIMAL,
    OTHER;

    private static final ImmutableMap<String, PgColumnType> TYPE_MAP =
        ImmutableMap.<String, PgColumnType>builder()
            .put("varchar", CHARACTER)
            .put("character varying", CHARACTER)
            .put("char", CHARACTER)
            .put("character", CHARACTER)
            .put("bpchar", CHARACTER)
            .put("text", CHARACTER)
            .put("name", CHARACTER)
            .put("timestamp", TIMESTAMP)
            .put("timestamp without time zone", TIMESTAMP)
            .put("timestamp with time zone", TIMESTAMP)
            .put("timestamptz", TIMESTAMP)
            .put("boolean", BOOLEAN)
            .put("bool", BOOLEAN)
            .put("smallint", INTEGER)
            .put("int2", INTEGER)
            .put("integer", INTEGER)
            .put("int", INTEGER)
            .put("int4", INTEGER)
            .put("bigint", INTEGER)
            .put("int8", INTEGER)
            .put("smallserial", INTEGER)
            .put("serial", INTEGER)
            .put("bigserial", INTEGER)
            .put("double precision", FLOAT8)
            .put("float8", FLOAT8)
            .put("numeric", DECIMAL)
            .put("decimal", DECIMAL)
            .build();

    static PgColumnType fromSourceType(@Nullable String rawPgType) {
      // Unmapped types (real/float4, bytea, json/jsonb, uuid, date/time, arrays, USER-DEFINED,
      // unknown) bind untyped via Types.OTHER so PostgreSQL resolves the column's exact type and
      // operators. Keeping real/float4 in OTHER ensures float4in/float4eq even when pgjdbc
      // binaryTransfer is disabled (where setFloat falls back to OID float8).
      return TYPE_MAP.getOrDefault(DMLGeneratorUtils.normalizeSourceType(rawPgType), OTHER);
    }
  }

  /**
   * Returns the SQL {@code NULL} binding of a column, with the placeholder and parameter type of
   * the column's non-null values. A {@code NULL} then changes neither the SQL text nor the
   * parameter types of the statement, and {@code pgjdbc} reuses a server-prepared statement only
   * while both stay the same.
   */
  @VisibleForTesting
  static ColumnBinding getNullColumnBinding(Column spannerColDef, SourceColumn sourceColDef) {
    PgColumnType pgType = PgColumnType.fromSourceType(sourceColDef.type());
    Type.Code code = spannerColDef.type().getCode();
    // Spanner BYTES bind as bytea, except into character columns (hex text bound as VARCHAR).
    if ((code == Type.Code.BYTES || code == Type.Code.PG_BYTEA)
        && pgType != PgColumnType.CHARACTER) {
      return NULL_VARBINARY_BINDING;
    }
    return pgType == PgColumnType.TIMESTAMP ? NULL_TIMESTAMPTZ_BINDING : typedNullBinding(pgType);
  }

  /** Returns a plain {@code ?} SQL {@code NULL} binding typed like the values of {@code pgType}. */
  private static ColumnBinding typedNullBinding(PgColumnType pgType) {
    return switch (pgType) {
      case CHARACTER -> NULL_VARCHAR_BINDING;
      case BOOLEAN -> NULL_BOOLEAN_BINDING;
      case INTEGER -> NULL_BIGINT_BINDING;
      case FLOAT8 -> NULL_DOUBLE_BINDING;
      case DECIMAL -> NULL_DECIMAL_BINDING;
      case TIMESTAMP, OTHER -> NULL_BINDING;
    };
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
      Column spannerColDef, SourceColumn sourceColDef, JSONObject valuesJson) {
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

      return switch (pgType) {
        case CHARACTER -> ColumnBinding.of(
            PreparedStatementValue.ofString(
                DMLGeneratorUtils.removeNullBytes(
                    getSpannerTextValue(colType, valuesJson, colName))));
        case TIMESTAMP ->
        // Spanner timestamps are UTC. Casting via ?::timestamptz converts to the database
        // session timezone for timestamp-without-tz columns (sourceDbTimezoneOffset is not
        // applied).
        ColumnBinding.of(
            TIMESTAMPTZ_PLACEHOLDER,
            ImmutableList.of(
                PreparedStatementValue.ofUntypedString(
                    DMLGeneratorUtils.removeNullBytes(
                        getSpannerTextValue(colType, valuesJson, colName)))));
        case BOOLEAN -> ColumnBinding.of(
            code == Type.Code.BOOL || code == Type.Code.PG_BOOL
                ? PreparedStatementValue.ofBoolean(valuesJson.getBoolean(colName))
                : booleanTextToParam(getSpannerTextValue(colType, valuesJson, colName)));
        case INTEGER, FLOAT8, DECIMAL -> ColumnBinding.of(
            getNumberBindingValue(colType, pgType, valuesJson, colName));
        case OTHER ->
        // Structured, temporal, real/float4, binary-from-string, arrays (e.g. from Spanner
        // STRING), USER-DEFINED (enums, composite/range/extension types), and unknown columns
        // use Types.OTHER so pgjdbc sends OID UNSPECIFIED and PostgreSQL infers the type.
        // TODO(b/586644347): Add PostgreSQL array literal formatting and ?::timestamptz[]
        // casting when AssignShardIdFn supports Spanner ARRAY columns end-to-end.
        ColumnBinding.of(
            PreparedStatementValue.ofUntypedString(
                DMLGeneratorUtils.removeNullBytes(
                    getSpannerTextValue(colType, valuesJson, colName))));
      };
    } catch (JSONException | IllegalArgumentException e) {
      String message =
          String.format(
              "Failed to convert column %s (Spanner type %s, PostgreSQL type %s): %s",
              sourceColDef.name(), colType, sourceColDef.type(), e.getClass().getSimpleName());
      // JSONException and NumberFormatException messages contain the raw column value, and
      // SourceWriterFn appends the cause's message to the error message, so the cause is kept
      // only for other errors (for example invalid Base64).
      if (e instanceof JSONException || e instanceof NumberFormatException) {
        throw new InvalidDMLGenerationException(message);
      }
      throw new InvalidDMLGenerationException(message, e);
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
    PgColumnType pgType = PgColumnType.fromSourceType(sourceColDef.type());
    if (customValue == null || JSONObject.NULL.equals(customValue)) {
      return typedNullBinding(pgType);
    }

    // Raw byte[] targeting non-character columns binds directly via setBytes; character columns
    // receive PostgreSQL hex text as VARCHAR so DELETE works without text=bytea operator errors.
    if (customValue instanceof byte[]) {
      byte[] bytes = (byte[]) customValue;
      return pgType == PgColumnType.CHARACTER
          ? ColumnBinding.of(PreparedStatementValue.ofString(toPostgresHexByteaText(bytes)))
          : ColumnBinding.of(PreparedStatementValue.ofBytes(bytes));
    }

    return switch (pgType) {
      case CHARACTER -> ColumnBinding.of(
          PreparedStatementValue.ofString(safeStringWithoutNullBytes(customValue)));
      case BOOLEAN -> ColumnBinding.of(
          customValue instanceof Boolean
              ? PreparedStatementValue.ofBoolean((Boolean) customValue)
              : booleanTextToParam(customValue.toString()));
      case INTEGER, FLOAT8, DECIMAL -> ColumnBinding.of(customNumberToParam(customValue, pgType));
      case TIMESTAMP, OTHER ->
      // Custom timestamp values use plain '?' without ::timestamptz so user-formatted values
      // are not double-converted; real/float4 and structured/array/unknown types bind untyped
      // via Types.OTHER.
      ColumnBinding.of(
          PreparedStatementValue.ofUntypedString(safeStringWithoutNullBytes(customValue)));
    };
  }

  @Nullable
  private static String safeStringWithoutNullBytes(Object value) {
    String text = value.toString();
    return text == null ? null : DMLGeneratorUtils.removeNullBytes(text);
  }

  private static PreparedStatementValue booleanTextToParam(@Nullable String value) {
    if (value == null) {
      return PreparedStatementValue.ofUntypedString(null);
    }
    String cleaned = DMLGeneratorUtils.removeNullBytes(value);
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
    Type.Code code = colType.getCode();
    if (DMLGeneratorUtils.isFloatOrPgNumeric(code) || code == Type.Code.NUMERIC) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        String text = (String) raw;
        String trimmed = text.trim();
        if (DMLGeneratorUtils.isNonFiniteTrimmed(trimmed)) {
          return nonFiniteToNumberParam(trimmed, pgType);
        }
        // Guard against O(N^2) BigDecimal parsing on oversized numeric strings before
        // getBigDecimal.
        if (trimmed.length() > MAX_BIG_DECIMAL_TEXT_LENGTH) {
          return PreparedStatementValue.ofUntypedString(DMLGeneratorUtils.removeNullBytes(text));
        }
        BigDecimal decimalValue = valuesJson.getBigDecimal(colName);
        return decimalToNumberParam(decimalValue, pgType, text);
      }
      // Dispatch Double/Float directly so -0.0 keeps its sign bit (org.json parses -0.0 as Double
      // and getBigDecimal would drop the sign), non-finite doubles bind properly, and numeric
      // targets avoid new BigDecimal(double) binary expansion.
      if (raw instanceof Double || raw instanceof Float) {
        return floatingNumberToParam((Number) raw, pgType);
      }
      return decimalToNumberParam(valuesJson.getBigDecimal(colName), pgType, null);
    }

    if (code == Type.Code.INT64 || code == Type.Code.PG_INT8) {
      // Spanner change streams serialize INT64 as JSON strings, while callers/tests may pass JSON
      // numbers.
      Object raw = valuesJson.get(colName);
      if (raw instanceof Long || raw instanceof Integer || raw instanceof Short) {
        return longToNumberParam(((Number) raw).longValue(), pgType);
      }
      if (raw instanceof String) {
        String text = (String) raw;
        String trimmed = text.trim();
        try {
          long parsed = Long.parseLong(trimmed);
          // Preserve "-0" sign bit when targeting FLOAT8 by falling through to numberTextToParam.
          if (parsed != 0L || pgType != PgColumnType.FLOAT8 || !trimmed.startsWith("-")) {
            return longToNumberParam(parsed, pgType);
          }
        } catch (NumberFormatException e) {
          // Fall through for out-of-long-range or non-integer text.
        }
        return numberTextToParam(text, pgType);
      }
      return numberTextToParam(raw.toString(), pgType);
    }

    String stringValue = getSpannerTextValue(colType, valuesJson, colName);
    return numberTextToParam(stringValue, pgType);
  }

  private static PreparedStatementValue customNumberToParam(
      Object customValue, PgColumnType pgType) {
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
    return PreparedStatementValue.ofUntypedString(safeStringWithoutNullBytes(customValue));
  }

  private static PreparedStatementValue longToNumberParam(long value, PgColumnType pgType) {
    return switch (pgType) {
      case FLOAT8 -> PreparedStatementValue.ofDouble((double) value);
      case DECIMAL -> PreparedStatementValue.ofBigDecimal(BigDecimal.valueOf(value));
        // OID INT8 (20) uses int2/int4/int8 B-tree indexes on DELETE.
      case INTEGER -> PreparedStatementValue.ofLong(value);
      case CHARACTER, TIMESTAMP, BOOLEAN, OTHER -> throw new AssertionError(
          "Unexpected numeric PgColumnType: " + pgType);
    };
  }

  private static PreparedStatementValue decimalToNumberParam(
      BigDecimal decimalValue, PgColumnType pgType, @Nullable String originalText) {
    return switch (pgType) {
      case FLOAT8 -> {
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
          yield PreparedStatementValue.ofDouble(d);
        }
        yield PreparedStatementValue.ofUntypedString(
            originalText != null ? originalText : decimalValue.toString());
      }
      case INTEGER -> {
        try {
          yield PreparedStatementValue.ofLong(decimalValue.longValueExact());
        } catch (ArithmeticException e) {
          // Fractional or out-of-long-range values fall through to bounded BigDecimal so PostgreSQL
          // performs assignment casting (for example 1.5 -> 2) or range validation.
        }
        yield bindBoundedNumeric(decimalValue, originalText);
      }
      case DECIMAL -> bindBoundedNumeric(decimalValue, originalText);
      case CHARACTER, TIMESTAMP, BOOLEAN, OTHER -> throw new AssertionError(
          "Unexpected numeric PgColumnType: " + pgType);
    };
  }

  private static PreparedStatementValue bindBoundedNumeric(
      BigDecimal decimalValue, @Nullable String originalText) {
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
      String trimmedNonFiniteText, PgColumnType pgType) {
    if (pgType == PgColumnType.FLOAT8) {
      double value;
      if ("nan".equalsIgnoreCase(trimmedNonFiniteText)) {
        value = Double.NaN;
      } else if ("-infinity".equalsIgnoreCase(trimmedNonFiniteText)) {
        value = Double.NEGATIVE_INFINITY;
      } else {
        value = Double.POSITIVE_INFINITY;
      }
      return PreparedStatementValue.ofDouble(value);
    }
    // Delegate non-finite literals for numeric (Infinity supported on PG 14+, NaN on all versions)
    // and integer columns to PostgreSQL via Types.OTHER so the server accepts or rejects them.
    return PreparedStatementValue.ofUntypedString(trimmedNonFiniteText);
  }

  /**
   * Converts a string targeting a PostgreSQL {@code INTEGER}, {@code FLOAT8}, or {@code DECIMAL}
   * column into a {@link PreparedStatementValue}. Integer literals for integer columns bind as
   * {@link Long}; decimals and scientific notation bind with exact {@link BigDecimal} precision for
   * {@code numeric}/{@code decimal} and range-checked {@link Double} for {@code double precision};
   * any non-numeric, oversized, or out-of-bounds text binds via {@link Types#OTHER} as data.
   */
  private static PreparedStatementValue numberTextToParam(
      @Nullable String value, PgColumnType pgType) {
    if (value == null) {
      return PreparedStatementValue.ofUntypedString(null);
    }
    String cleaned = DMLGeneratorUtils.removeNullBytes(value);
    String trimmed = cleaned.trim();
    if (trimmed.isEmpty()) {
      return PreparedStatementValue.ofUntypedString(cleaned);
    }
    if (DMLGeneratorUtils.isNonFiniteTrimmed(trimmed)) {
      return nonFiniteToNumberParam(trimmed, pgType);
    }
    if (trimmed.length() > MAX_BIG_DECIMAL_TEXT_LENGTH) {
      return PreparedStatementValue.ofUntypedString(cleaned);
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
        return PreparedStatementValue.ofUntypedString(cleaned);
      }
    }
    return PreparedStatementValue.ofUntypedString(cleaned);
  }

  private static boolean isWithinPostgresNumericBounds(BigDecimal decimalValue) {
    long scale = decimalValue.scale();
    long integerDigits = (long) decimalValue.precision() - scale;
    return scale <= PG_NUMERIC_MAX_SCALE && integerDigits <= PG_NUMERIC_MAX_INTEGER_DIGITS;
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
        // Render floating JSON primitives without trailing ".0" or scientific notation.
        return new BigDecimal(raw.toString()).stripTrailingZeros().toPlainString();
      }
      BigDecimal decimalValue = valuesJson.getBigDecimal(colName);
      // Guard toPlainString() with PostgreSQL numeric bounds to avoid OOM on extreme exponents.
      return isWithinPostgresNumericBounds(decimalValue)
          ? decimalValue.toPlainString()
          : decimalValue.toString();
    }
    boolean isSpannerFloat =
        code == Type.Code.FLOAT32
            || code == Type.Code.FLOAT64
            || code == Type.Code.PG_FLOAT4
            || code == Type.Code.PG_FLOAT8;
    if (isSpannerFloat) {
      Object raw = valuesJson.get(colName);
      if (raw instanceof String) {
        String trimmed = ((String) raw).trim();
        return DMLGeneratorUtils.isNonFiniteTrimmed(trimmed) ? trimmed : (String) raw;
      }
      if (raw instanceof Double || raw instanceof Float) {
        return raw.toString();
      }
      return valuesJson.getBigDecimal(colName).toString();
    }
    if (code == Type.Code.BOOL
        || code == Type.Code.PG_BOOL
        || DMLGeneratorUtils.isStringArray(colType)) {
      return DMLGeneratorUtils.getSpannerValueAsString(colType, valuesJson, colName);
    }
    Object raw = valuesJson.get(colName);
    return (raw instanceof String) ? (String) raw : raw.toString();
  }

  /**
   * Formats bytes using PostgreSQL's default {@code bytea_output = hex} representation ({@code
   * \x...}).
   */
  private static String toPostgresHexByteaText(byte[] bytes) {
    return "\\x" + HexFormat.of().formatHex(bytes);
  }
}
