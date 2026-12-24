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
package com.google.cloud.teleport.v2.templates.source.sqlserver;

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
import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.json.JSONObject;

/**
 * Creates parameterized DML statements for SQL Server.
 *
 * <p>All column values (including custom transformation values and the source database timezone
 * offset) are bound as {@link java.sql.PreparedStatement} parameters. Only template-generated SQL
 * and escaped identifiers are part of the SQL text.
 *
 * <p>Values keep the semantics of the SQL literals generated before parameter binding was
 * introduced:
 *
 * <ul>
 *   <li>Character, date/time and {@code uniqueidentifier} columns receive strings. {@code nvarchar}
 *       / {@code nchar} / {@code ntext} columns receive national (Unicode) strings, like the {@code
 *       N'...'} literals used before; all other strings are sent as {@code varchar}, like the
 *       {@code '...'} literals used before (the connector sets {@code
 *       sendStringParametersAsUnicode=false} on the writer connections unless the shard sets it).
 *       Text that is not ASCII is sent as Unicode and converted with the collation of the column,
 *       and rejected if the column cannot store it, see {@link #getStringBinding}.
 *   <li>Spanner {@code BYTES} values are bound as the decoded bytes, cast to text or {@code
 *       uniqueidentifier} for those columns as before.
 *   <li>{@code bit} columns receive booleans, binary columns receive bytes, and all other columns
 *       (numeric and unknown types, which received unquoted literals before) receive numbers when
 *       the value is a number, see {@link #toNumericValue(String)}.
 *   <li>{@code NULL} values are bound as typed {@code NULL}s with the SQL text and parameter type
 *       of the non-null values of the column (see {@link #getNullColumnBinding}), so that SQL
 *       Server reuses one cached plan, and since SQL Server does not convert an untyped ({@code
 *       varbinary}) {@code NULL} parameter to date/time or floating point columns, nor a {@code
 *       varchar} one to {@code varbinary}.
 * </ul>
 *
 * <p>Custom transformation values are written as returned: each value is bound to a plain {@code ?}
 * with the setter of its Java type ({@code String}, {@code byte[]}, {@code Boolean}, {@code Long},
 * {@code Double}, {@code BigDecimal}, other types as their {@code toString()}), and SQL Server
 * converts it to the column type. Strings for national character columns are sent as Unicode, and
 * strings for binary columns are read as hexadecimal text (see {@link #getCustomValueBinding}). No
 * SQL functions, timezone conversion or other changes are applied, so a custom transformation
 * returns values that SQL Server accepts for the column (e.g. {@code byte[]} for binary columns,
 * timestamps in the source timezone), rather than SQL literals or expressions.
 */
public class SQLServerDMLGenerator implements IDMLGenerator {

  /**
   * Maximum number of values bound in one statement. SQL Server accepts at most 2,100 parameters
   * per request, and the JDBC driver sends each prepared statement through {@code sp_executesql} /
   * {@code sp_prepexec}, which use two of them (a statement with 2,099 parameters fails with error
   * 8003).
   */
  @VisibleForTesting static final int MAX_PARAMETERS = 2098;

  /** SQL fragment converting bytes to a non-Unicode string. */
  @VisibleForTesting static final String VARCHAR_FROM_BYTES = "CAST(? AS VARCHAR(MAX))";

  /** SQL fragment converting bytes to a non-Unicode string and then to a Unicode string. */
  @VisibleForTesting
  static final String NVARCHAR_FROM_BYTES = "CAST(CAST(? AS VARCHAR(MAX)) AS NVARCHAR(MAX))";

  /** SQL fragment converting bytes to a {@code uniqueidentifier}. */
  @VisibleForTesting
  static final String UNIQUEIDENTIFIER_FROM_BYTES = "CAST(? AS UNIQUEIDENTIFIER)";

  /** National (Unicode) character types, written as {@code N'...'} literals before. */
  private static final ImmutableSet<String> NATIONAL_TEXT_TYPES =
      ImmutableSet.of("nvarchar", "nchar", "ntext");

  /** Types written as {@code '...'} literals before. */
  private static final ImmutableSet<String> TEXT_TYPES =
      ImmutableSet.of(
          "varchar", "char", "text", "sysname", "xml", "json", "vector", "date", "time");

  /**
   * Date/time types converted from UTC to the source database timezone, mapped to the type they are
   * cast to after the conversion.
   */
  private static final ImmutableMap<String, String> DATETIME_TYPES =
      ImmutableMap.of(
          "datetimeoffset", "DATETIMEOFFSET",
          "datetime2", "DATETIME2",
          "datetime", "DATETIME",
          "smalldatetime", "SMALLDATETIME");

  /**
   * Character types that store text in the code page of the collation of the column (unless it is a
   * {@code _UTF8} collation).
   */
  private static final ImmutableSet<String> CODE_PAGE_TEXT_TYPES =
      ImmutableSet.of("varchar", "char", "text");

  /** {@code sysname} is {@code nvarchar(128)}. */
  private static final String SYSNAME_TYPE = "sysname";

  private static final Pattern COLLATION_NAME = Pattern.compile("\\w+");

  /**
   * Java charsets of the SQL Server code pages ({@code COLLATIONPROPERTY(collation, 'CodePage')})
   * of non-Unicode text, without the charsets that this JVM does not support. A {@code _UTF8}
   * collation (code page 65001) stores any text.
   */
  private static final ImmutableMap<Integer, Charset> CODE_PAGE_CHARSETS =
      Stream.of(
              Map.entry(437, "IBM437"),
              Map.entry(850, "IBM850"),
              Map.entry(874, "x-windows-874"),
              Map.entry(932, "windows-31j"),
              Map.entry(936, "x-mswin-936"),
              Map.entry(949, "x-windows-949"),
              Map.entry(950, "x-windows-950"),
              Map.entry(1250, "windows-1250"),
              Map.entry(1251, "windows-1251"),
              Map.entry(1252, "windows-1252"),
              Map.entry(1253, "windows-1253"),
              Map.entry(1254, "windows-1254"),
              Map.entry(1255, "windows-1255"),
              Map.entry(1256, "windows-1256"),
              Map.entry(1257, "windows-1257"),
              Map.entry(1258, "windows-1258"))
          .filter(e -> Charset.isSupported(e.getValue()))
          .collect(
              ImmutableMap.toImmutableMap(Map.Entry::getKey, e -> Charset.forName(e.getValue())));

  private static final String XML_TYPE = "xml";

  private static final String JSON_TYPE = "json";

  /** SQL fragment converting bytes of an XML document to {@code xml}. */
  @VisibleForTesting static final String XML_FROM_BYTES = "CAST(? AS XML)";

  /** The encoding declared by the XML declaration at the start of a document, if any. */
  private static final Pattern XML_ENCODING_DECLARATION =
      Pattern.compile(
          "^\\uFEFF?<\\?xml\\s[^>]*?\\bencoding\\s*=\\s*" + "([\"'])([A-Za-z][\\w.-]*)\\1");

  private static final ImmutableSet<String> BINARY_TYPES =
      ImmutableSet.of("binary", "varbinary", "image");

  private static final String UNIQUEIDENTIFIER_TYPE = "uniqueidentifier";

  private static final String BIT_TYPE = "bit";

  /** Integer types, bound as {@code bigint}. */
  private static final ImmutableSet<String> INTEGER_TYPES =
      ImmutableSet.of("tinyint", "smallint", "int", "bigint");

  /** Floating point types, bound as {@code float}. */
  private static final ImmutableSet<String> FLOAT_TYPES = ImmutableSet.of("float", "real");

  /** Exact numeric types, bound as {@code decimal}. */
  private static final ImmutableSet<String> DECIMAL_TYPES =
      ImmutableSet.of("decimal", "numeric", "money", "smallmoney");

  private static final Pattern INTEGER_LITERAL = Pattern.compile("[+-]?\\d+");
  private static final Pattern DECIMAL_LITERAL = Pattern.compile("[+-]?(\\d+\\.\\d*|\\.\\d+)");
  private static final Pattern SCIENTIFIC_LITERAL =
      Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)[eE][+-]?\\d+");

  /** Maximum precision (and scale) of a SQL Server {@code decimal} value. */
  private static final int MAX_DECIMAL_DIGITS = 38;

  /**
   * Maps column values, including {@code NULL}s, to their bindings. {@code NULL}s need the source
   * database timezone offset to keep the SQL text of non-null values (see {@link
   * #getNullColumnBinding}).
   */
  private static DMLGeneratorUtils.ColumnBindingMapper columnBindingMapper(
      String sourceDbTimezoneOffset) {
    return new DMLGeneratorUtils.ColumnBindingMapper() {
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
        return SQLServerDMLGenerator.getNullColumnBinding(
            spannerColDef, sourceColDef, sourceDbTimezoneOffset);
      }
    };
  }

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

    String sourceTableName = "";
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
              "Cannot reverse replicate for source table %s without primary key, skipping the record.",
              sourceTableName));
    }

    Map<String, ColumnBinding> pkColumnBindings =
        DMLGeneratorUtils.getPkColumnBindings(
            schemaMapper,
            spannerTable,
            sourceTable,
            dmlGeneratorRequest.getNewValuesJson(),
            dmlGeneratorRequest.getKeyValuesJson(),
            dmlGeneratorRequest.getSourceDbTimezoneOffset(),
            dmlGeneratorRequest.getCustomTransformationResponse(),
            columnBindingMapper(dmlGeneratorRequest.getSourceDbTimezoneOffset()),
            SQLServerDMLGenerator::getCustomValueBinding);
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
   * Generates a SQL Server MERGE statement. Each value is bound once, in the {@code USING (SELECT
   * ... ) AS source} row, and referenced as {@code source.[col]} by the {@code ON}, {@code UPDATE}
   * and {@code INSERT} clauses.
   *
   * <p>The target is locked with {@code HOLDLOCK, UPDLOCK}. {@code HOLDLOCK} holds a key-range lock
   * for the statement so two concurrent MERGEs for the same key cannot both take the {@code WHEN
   * NOT MATCHED} branch and race into a primary key violation; {@code UPDLOCK} makes that initial
   * range lock an update lock (instead of a shared one that both sessions could hold), so the
   * second session blocks at the read rather than deadlocking when both try to convert to an insert
   * lock.
   *
   * <p>TODO: for generated PK column, populate onConditionColumns with old values.
   *
   * @param tableName The target SQL Server table name.
   * @param allColumnBindings Bindings of all non-generated columns, in order.
   * @param onConditionColumns Columns compared in the MERGE ON clause. When the primary key is a
   *     generated column, these are all non-generated columns so the database evaluates the
   *     generated key; otherwise they are the primary key columns. Each must be a key of {@code
   *     allColumnBindings}.
   * @param primaryKeyColumns Set of actual primary key column names defined on the source table,
   *     used to exclude primary key columns from the WHEN MATCHED THEN UPDATE SET clause.
   */
  @VisibleForTesting
  static DMLGeneratorResponse getUpsertStatement(
      String tableName,
      Map<String, ColumnBinding> allColumnBindings,
      Set<String> onConditionColumns,
      Set<String> primaryKeyColumns) {
    return getUpsertStatement(
        tableName, allColumnBindings, onConditionColumns, primaryKeyColumns, ImmutableSet.of());
  }

  /**
   * Same as {@link #getUpsertStatement(String, Map, Set, Set)}, for a table whose identity columns
   * are {@code identityColumns}.
   *
   * <p>SQL Server rejects an explicit value for an identity column with error 544 unless {@code
   * IDENTITY_INSERT} is ON for the table, and it checks this when the MERGE is compiled, so even a
   * MERGE that only updates an existing row fails. When the INSERT branch writes an identity
   * column, the MERGE is wrapped as {@code SET NOCOUNT ON; SET IDENTITY_INSERT [t] ON; BEGIN TRY
   * MERGE ... END TRY BEGIN CATCH SET IDENTITY_INSERT [t] OFF; SET NOCOUNT OFF; THROW; END CATCH;
   * SET IDENTITY_INSERT [t] OFF; SET NOCOUNT OFF;}. Identity columns are never in the {@code UPDATE
   * SET} list: SQL Server does not allow updating an identity column (error 8102), even with {@code
   * IDENTITY_INSERT} ON.
   *
   * <ul>
   *   <li>The CATCH block turns the settings off again when the MERGE fails, so {@code
   *       IDENTITY_INSERT} is not left ON for the next table written on the pooled connection
   *       (error 8107) when the statement runs as a plain batch.
   *   <li>{@code THROW} re-raises the original error (e.g. 547, 245), so it is classified as
   *       before. {@code SET NOCOUNT ON} is needed for the JDBC driver to report that error on the
   *       plain batch path: with row counts on, {@code executeUpdate} returns after the first count
   *       and the error is never raised.
   *   <li>{@code SET IDENTITY_INSERT} requires ALTER permission on the table (error 1088 without
   *       it). When the statement runs as a prepared statement, SQL Server restores {@code NOCOUNT}
   *       when the statement ends, so a failed {@code SET IDENTITY_INSERT} does not leave it ON.
   * </ul>
   */
  @VisibleForTesting
  static DMLGeneratorResponse getUpsertStatement(
      String tableName,
      Map<String, ColumnBinding> allColumnBindings,
      Set<String> onConditionColumns,
      Set<String> primaryKeyColumns,
      Set<String> identityColumns) {
    if (allColumnBindings.isEmpty()) {
      throw new InvalidDMLGenerationException(
          String.format("No columns to write for table %s", tableName));
    }
    List<String> sourceColumns = new ArrayList<>();
    List<String> insertColumns = new ArrayList<>();
    List<String> insertValues = new ArrayList<>();
    List<String> updates = new ArrayList<>();
    List<Object> params = new ArrayList<>();

    for (Map.Entry<String, ColumnBinding> entry : allColumnBindings.entrySet()) {
      String colName = entry.getKey();
      String quotedColumn = quoteIdentifier(colName);
      ColumnBinding binding = entry.getValue();
      // ? AS [col_name]
      sourceColumns.add(binding.getPlaceholderSql() + " AS " + quotedColumn);
      params.addAll(binding.getParams());
      insertColumns.add(quotedColumn);
      insertValues.add("source." + quotedColumn);
      if (!primaryKeyColumns.contains(colName) && !identityColumns.contains(colName)) {
        // target.[col_name] = source.[col_name]
        updates.add("target." + quotedColumn + " = source." + quotedColumn);
      }
    }

    List<String> onConditions = new ArrayList<>();
    for (String colName : onConditionColumns) {
      String quotedColumn = quoteIdentifier(colName);
      ColumnBinding binding = allColumnBindings.get(colName);
      if (binding == null || isNullBinding(binding)) {
        // "col = NULL" never matches. The ON columns include all non-primary-key columns (which
        // can be NULL) when the primary key contains a generated column.
        onConditions.add("target." + quotedColumn + " IS NULL");
      } else {
        onConditions.add("target." + quotedColumn + " = source." + quotedColumn);
      }
    }

    // MERGE INTO [TargetTable] WITH (HOLDLOCK, UPDLOCK) AS target
    // USING (SELECT ? AS [Id], ? AS [Name], ? AS [Age]) AS source
    //    ON (target.[Id] = source.[Id])
    // WHEN MATCHED THEN
    //    UPDATE SET target.[Name] = source.[Name], target.[Age] = source.[Age]
    // WHEN NOT MATCHED THEN
    //    INSERT ([Id], [Name], [Age]) VALUES (source.[Id], source.[Name], source.[Age]);
    StringBuilder sql =
        new StringBuilder("MERGE INTO ")
            .append(quoteIdentifier(tableName))
            .append(" WITH (HOLDLOCK, UPDLOCK) AS target USING (SELECT ")
            .append(String.join(", ", sourceColumns))
            .append(") AS source ON (")
            .append(String.join(" AND ", onConditions))
            .append(") ");
    if (!updates.isEmpty()) {
      sql.append("WHEN MATCHED THEN UPDATE SET ").append(String.join(", ", updates)).append(" ");
    }
    sql.append("WHEN NOT MATCHED THEN INSERT (")
        .append(String.join(", ", insertColumns))
        .append(") VALUES (")
        .append(String.join(", ", insertValues))
        .append(");");
    if (allColumnBindings.keySet().stream().anyMatch(identityColumns::contains)) {
      String identityInsert = "SET IDENTITY_INSERT " + quoteIdentifier(tableName);
      sql.insert(0, "SET NOCOUNT ON; " + identityInsert + " ON; BEGIN TRY ")
          .append(" END TRY BEGIN CATCH ")
          .append(identityInsert)
          .append(" OFF; SET NOCOUNT OFF; THROW; END CATCH; ")
          .append(identityInsert)
          .append(" OFF; SET NOCOUNT OFF;");
    }
    return newResponse(tableName, sql.toString(), params);
  }

  @VisibleForTesting
  static String quoteIdentifier(String identifier) {
    if (identifier == null) {
      return "";
    }
    return "[" + identifier.replace("]", "]]") + "]";
  }

  /** Builds {@code DELETE FROM [t] WHERE [pk1] = ? AND ...} ({@code IS NULL} for NULL values). */
  @VisibleForTesting
  static DMLGeneratorResponse getDeleteStatement(
      String tableName, Map<String, ColumnBinding> pkColumnBindings) {
    List<String> conditions = new ArrayList<>();
    List<Object> params = new ArrayList<>();
    for (Map.Entry<String, ColumnBinding> entry : pkColumnBindings.entrySet()) {
      ColumnBinding binding = entry.getValue();
      if (isNullBinding(binding)) {
        // [col_name] IS NULL
        conditions.add(quoteIdentifier(entry.getKey()) + " IS NULL");
      } else {
        // [col_name] = ?
        conditions.add(quoteIdentifier(entry.getKey()) + " = " + binding.getPlaceholderSql());
        params.addAll(binding.getParams());
      }
    }
    String sql =
        "DELETE FROM " + quoteIdentifier(tableName) + " WHERE " + String.join(" AND ", conditions);
    return newResponse(tableName, sql, params);
  }

  /**
   * Returns true for the binding of a {@code NULL} value. The value is always the first parameter
   * (see {@link #getNullColumnBinding}); non-null bindings never start with a {@code NULL}.
   */
  private static boolean isNullBinding(ColumnBinding binding) {
    return !binding.getParams().isEmpty() && binding.getParams().get(0).isNull();
  }

  private static DMLGeneratorResponse newResponse(
      String tableName, String sql, List<Object> params) {
    if (params.size() > MAX_PARAMETERS) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot write to table %s: the statement needs %d parameters, more than the %d that"
                  + " SQL Server accepts in one statement.",
              tableName, params.size(), MAX_PARAMETERS));
    }
    DMLGeneratorResponse response = new DMLGeneratorResponse(sql);
    response.setPreparedStatementParameters(params);
    return response;
  }

  private static DMLGeneratorResponse generateUpsertStatement(
      Table spannerTable,
      SourceTable sourceTable,
      DMLGeneratorRequest dmlGeneratorRequest,
      Map<String, ColumnBinding> pkColumnBindings) {
    Map<String, ColumnBinding> columnBindings =
        DMLGeneratorUtils.getColumnBindings(
            dmlGeneratorRequest.getSchemaMapper(),
            spannerTable,
            sourceTable,
            dmlGeneratorRequest.getNewValuesJson(),
            dmlGeneratorRequest.getKeyValuesJson(),
            dmlGeneratorRequest.getSourceDbTimezoneOffset(),
            dmlGeneratorRequest.getCustomTransformationResponse(),
            columnBindingMapper(dmlGeneratorRequest.getSourceDbTimezoneOffset()),
            SQLServerDMLGenerator::getCustomValueBinding);
    Map<String, ColumnBinding> allColumnBindings = new LinkedHashMap<>();
    allColumnBindings.putAll(pkColumnBindings);
    allColumnBindings.putAll(columnBindings);
    return getUpsertStatement(
        sourceTable.name(),
        allColumnBindings,
        pkColumnBindings.keySet(),
        new HashSet<>(sourceTable.primaryKeyColumns()),
        sourceTable.columns().stream()
            .filter(SourceColumn::isIdentity)
            .map(SourceColumn::name)
            .collect(Collectors.toSet()));
  }

  /**
   * Maps a non-null Spanner column value to a {@link ColumnBinding} based on the Spanner column
   * type and the SQL Server source column type.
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
    String sourceType = DMLGeneratorUtils.normalizeSourceType(sourceColDef.type());

    // Spanner BYTES values are Base64 encoded in the change stream.
    if (code.equals(Type.Code.BYTES) || code.equals(Type.Code.PG_BYTEA)) {
      byte[] bytes = Base64.getDecoder().decode(valuesJson.getString(colName));
      return getBytesBinding(sourceType, bytes);
    }
    String value = getSpannerValueText(colType, valuesJson, colName, sourceType);
    return getTextBinding(sourceColDef, sourceType, value, code, sourceDbTimezoneOffset);
  }

  /**
   * Binding of a Spanner {@code BYTES} value for a column of SQL Server type {@code sourceType}.
   */
  private static ColumnBinding getBytesBinding(String sourceType, byte[] bytes) {
    PreparedStatementValue value = PreparedStatementValue.ofBytes(bytes);
    if (NATIONAL_TEXT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(NVARCHAR_FROM_BYTES, ImmutableList.of(value));
    }
    if (TEXT_TYPES.contains(sourceType) || DATETIME_TYPES.containsKey(sourceType)) {
      return ColumnBinding.of(VARCHAR_FROM_BYTES, ImmutableList.of(value));
    }
    if (UNIQUEIDENTIFIER_TYPE.equals(sourceType)) {
      return ColumnBinding.of(UNIQUEIDENTIFIER_FROM_BYTES, ImmutableList.of(value));
    }
    if (BIT_TYPE.equals(sourceType)) {
      // The previous literal (0x...) was neither "true" nor "1", which was written as 0.
      return ColumnBinding.of(PreparedStatementValue.ofBoolean(false));
    }
    // Binary, numeric and unknown types received the 0x... literal unquoted.
    return ColumnBinding.of(value);
  }

  /**
   * Binding of the text of a non-BYTES Spanner value for a column of SQL Server type {@code
   * sourceType}.
   */
  private static ColumnBinding getTextBinding(
      SourceColumn sourceColDef,
      String sourceType,
      String value,
      Type.Code code,
      String sourceDbTimezoneOffset) {
    String cleaned = DMLGeneratorUtils.removeNullBytes(value);
    if (NATIONAL_TEXT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofNString(cleaned));
    }
    if (TEXT_TYPES.contains(sourceType)) {
      return getStringBinding(sourceColDef, sourceType, cleaned);
    }
    if (UNIQUEIDENTIFIER_TYPE.equals(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofString(cleaned));
    }
    if (DATETIME_TYPES.containsKey(sourceType)) {
      if (sourceDbTimezoneOffset != null
          && !sourceDbTimezoneOffset.isEmpty()
          && (code.equals(Type.Code.TIMESTAMP) || code.equals(Type.Code.PG_TIMESTAMPTZ))) {
        // Converts the UTC timestamp to the source database timezone.
        return ColumnBinding.of(
            "CAST(SWITCHOFFSET(?, ?) AS " + DATETIME_TYPES.get(sourceType) + ")",
            ImmutableList.of(
                PreparedStatementValue.ofString(cleaned),
                PreparedStatementValue.ofString(sourceDbTimezoneOffset)));
      }
      return ColumnBinding.of(PreparedStatementValue.ofString(cleaned));
    }
    if (BINARY_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofBytes(parseHex(cleaned, "")));
    }
    if (BIT_TYPE.equals(sourceType)) {
      // SQL Server bit: 1 for "true" (or "1", the text of a Spanner BOOL true), 0 otherwise.
      return ColumnBinding.of(
          PreparedStatementValue.ofBoolean("true".equalsIgnoreCase(value) || "1".equals(value)));
    }
    PreparedStatementValue number = toNumericValue(value);
    if (FLOAT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(toDoubleValue(value, number));
    }
    if (DECIMAL_TYPES.contains(sourceType)) {
      return ColumnBinding.of(toBigDecimalValue(number));
    }
    if (INTEGER_TYPES.contains(sourceType) && number.getValue() instanceof String) {
      // A decimal with more than 38 digits: converted (truncated) through float, as before.
      return ColumnBinding.of(toDoubleValue(value, number));
    }
    return ColumnBinding.of(number);
  }

  /**
   * Binding of a string for a column of one of the {@link #TEXT_TYPES}. ASCII text, which all code
   * pages store as is, is sent as {@code varchar}. The driver would convert other text to the code
   * page of the database of the connection, so for {@code varchar} / {@code char} / {@code text}
   * columns it is sent as Unicode and converted to {@code varchar} with the collation of the column
   * ({@code CAST(? COLLATE <collation> AS VARCHAR(MAX))}, a {@code varchar} value, so a key column
   * is still compared without converting the column). Text that the code page of the column cannot
   * store is rejected: SQL Server would silently replace its characters (e.g. with {@code ?}).
   * {@code sysname} ({@code nvarchar}) and {@code json} columns receive such text as Unicode, and
   * {@code xml} columns as described in {@link #getXmlBinding}. Other types (date/time, ...)
   * receive it as {@code varchar}, as before.
   */
  @VisibleForTesting
  static ColumnBinding getStringBinding(
      SourceColumn sourceColDef, String sourceType, String value) {
    if (XML_TYPE.equals(sourceType)) {
      return getXmlBinding(sourceColDef, value);
    }
    if (CharMatcher.ascii().matchesAllOf(value)) {
      return ColumnBinding.of(PreparedStatementValue.ofString(value));
    }
    if (SYSNAME_TYPE.equals(sourceType) || JSON_TYPE.equals(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofNString(value));
    }
    if (!CODE_PAGE_TEXT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofString(value));
    }
    checkCodePage(sourceColDef, value);
    String collation = sourceColDef.collation();
    if (collation == null || !COLLATION_NAME.matcher(collation).matches()) {
      // Unknown collation: SQL Server converts the value with the collation of the column.
      return ColumnBinding.of(PreparedStatementValue.ofNString(value));
    }
    return ColumnBinding.of(
        "CAST(? COLLATE " + collation + " AS VARCHAR(MAX))",
        ImmutableList.of(PreparedStatementValue.ofNString(value)));
  }

  /**
   * Binding of an XML document for an {@code xml} column. SQL Server parses a {@code varchar} or
   * {@code nvarchar} document with the code page of the database or as UTF-16, and fails if the XML
   * declaration names another encoding. ASCII text without an encoding declaration is sent as
   * {@code varchar}, as before. Other documents are sent as bytes in the encoding of their
   * declaration (UTF-8 without one), which SQL Server parses like an XML parser ({@code CAST(? AS
   * XML)}). A document that its declared encoding cannot represent (SQL Server would silently
   * replace its characters with {@code ?}) or with an encoding unknown to Java is rejected.
   */
  private static ColumnBinding getXmlBinding(SourceColumn sourceColDef, String value) {
    Matcher declaration = XML_ENCODING_DECLARATION.matcher(value);
    boolean hasEncoding = declaration.find();
    if (!hasEncoding && CharMatcher.ascii().matchesAllOf(value)) {
      return ColumnBinding.of(PreparedStatementValue.ofString(value));
    }
    Charset charset = StandardCharsets.UTF_8;
    if (hasEncoding) {
      String encoding = declaration.group(2);
      if (encoding.equalsIgnoreCase("UCS-2") || encoding.equalsIgnoreCase("ISO-10646-UCS-2")) {
        // SQL Server reads UCS-2 as UTF-16.
        encoding = "UTF-16";
      }
      try {
        charset = Charset.forName(encoding);
      } catch (IllegalArgumentException e) {
        throw new InvalidDMLGenerationException(
            String.format(
                "Cannot write '%s' to column %s: the encoding %s of its XML declaration is not"
                    + " supported.",
                StringUtils.abbreviate(value, 64), sourceColDef.name(), encoding),
            e);
      }
    }
    if (!charset.canEncode() || !charset.newEncoder().canEncode(value)) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot write '%s' to column %s: the encoding %s of the XML document cannot represent"
                  + " all of its characters, SQL Server would silently replace them (e.g. with"
                  + " '?').",
              StringUtils.abbreviate(value, 64), sourceColDef.name(), charset.name()));
    }
    return ColumnBinding.of(
        XML_FROM_BYTES, ImmutableList.of(PreparedStatementValue.ofBytes(value.getBytes(charset))));
  }

  /**
   * Rejects {@code value} if the code page of the collation of the column cannot store all of its
   * characters. Code pages without a known Java charset are not checked.
   */
  private static void checkCodePage(SourceColumn sourceColDef, String value) {
    Integer codePage = sourceColDef.codePage();
    Charset charset = codePage == null ? null : CODE_PAGE_CHARSETS.get(codePage);
    if (charset == null) {
      return;
    }
    if (!charset.newEncoder().canEncode(value)) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot write '%s' to column %s: its collation %s (code page %d) cannot store all of"
                  + " its characters, SQL Server would silently replace them (e.g. with '?').",
              StringUtils.abbreviate(value, 64),
              sourceColDef.name(),
              sourceColDef.collation(),
              codePage));
    }
  }

  /**
   * Binds a number for a {@code float} / {@code real} column as a {@code float} parameter, so that
   * all values of the column have the same parameter type. Text that is not a finite number is
   * kept.
   */
  private static PreparedStatementValue toDoubleValue(String text, PreparedStatementValue number) {
    if (number.getValue() instanceof String) {
      String trimmed = text.trim();
      if (INTEGER_LITERAL.matcher(trimmed).matches()
          || DECIMAL_LITERAL.matcher(trimmed).matches()) {
        double d = Double.parseDouble(trimmed);
        if (Double.isFinite(d)) {
          return PreparedStatementValue.ofDouble(d);
        }
      }
      return number;
    }
    return PreparedStatementValue.ofDouble(((Number) number.getValue()).doubleValue());
  }

  /**
   * Binds an integer for a {@code decimal} / {@code numeric} / {@code money} column as a {@code
   * decimal} parameter, like the other exact values of the column. Numbers that do not fit a {@code
   * decimal} (bound as {@code float} or text) are kept.
   */
  private static PreparedStatementValue toBigDecimalValue(PreparedStatementValue number) {
    Object value = number.getValue();
    if (value instanceof Long) {
      return PreparedStatementValue.ofBigDecimal(BigDecimal.valueOf((Long) value));
    }
    return number;
  }

  /**
   * Text of a non-BYTES Spanner change stream value: floating point and {@code PG_NUMERIC} values
   * in decimal notation, booleans as {@code 1} / {@code 0}, arrays as their JSON text and
   * everything else as the JSON string. {@code NaN} / {@code Infinity} are only accepted for
   * character columns, which receive the text.
   */
  private static String getSpannerValueText(
      Type colType, JSONObject valuesJson, String colName, String sourceType) {
    Type.Code code = colType.getCode();
    if (code.equals(Type.Code.FLOAT64)
        || code.equals(Type.Code.FLOAT32)
        || code.equals(Type.Code.PG_FLOAT4)
        || code.equals(Type.Code.PG_FLOAT8)
        || code.equals(Type.Code.PG_NUMERIC)) {
      String nonFiniteText = DMLGeneratorUtils.getNonFiniteText(valuesJson, colName);
      if (nonFiniteText != null) {
        if (NATIONAL_TEXT_TYPES.contains(sourceType) || TEXT_TYPES.contains(sourceType)) {
          return nonFiniteText;
        }
        throw new InvalidDMLGenerationException(
            String.format(
                "Cannot write %s to column %s: SQL Server numeric types do not support NaN or"
                    + " Infinity.",
                nonFiniteText, colName));
      }
      return valuesJson.getBigDecimal(colName).toString();
    }
    if (code.equals(Type.Code.BOOL) || code.equals(Type.Code.PG_BOOL)) {
      return valuesJson.getBoolean(colName) ? "1" : "0";
    }
    if (code.equals(Type.Code.ARRAY) || code.equals(Type.Code.PG_ARRAY)) {
      if (valuesJson.optJSONArray(colName) != null) {
        return valuesJson.getJSONArray(colName).toString();
      }
    }
    return valuesJson.getString(colName);
  }

  /**
   * Binding of a {@code NULL} value with the same SQL text and parameter types as the non-null
   * values of the column, so that SQL Server reuses one cached plan whether the value is {@code
   * NULL} or not: {@code varbinary} for binary columns, {@code nvarchar} for national character
   * columns, {@code bigint} / {@code bit} / {@code float} / {@code decimal} for integer / {@code
   * bit} / floating point / exact numeric columns and {@code varchar} for all other columns.
   * Spanner {@code BYTES} values cast to text or {@code uniqueidentifier} keep the cast, and
   * timestamps converted to the source database timezone keep {@code CAST(SWITCHOFFSET(?, ?) AS
   * ...)} (which is {@code NULL} for a {@code NULL} timestamp). The {@code NULL} is always the
   * first parameter.
   */
  @VisibleForTesting
  static ColumnBinding getNullColumnBinding(
      @Nullable Column spannerColDef, SourceColumn sourceColDef, String sourceDbTimezoneOffset) {
    String sourceType = DMLGeneratorUtils.normalizeSourceType(sourceColDef.type());
    Type.Code code = spannerColDef == null ? null : spannerColDef.type().getCode();
    if (Type.Code.BYTES.equals(code) || Type.Code.PG_BYTEA.equals(code)) {
      PreparedStatementValue nullBytes = PreparedStatementValue.nullValue(Types.VARBINARY);
      if (NATIONAL_TEXT_TYPES.contains(sourceType)) {
        return ColumnBinding.of(NVARCHAR_FROM_BYTES, ImmutableList.of(nullBytes));
      }
      if (TEXT_TYPES.contains(sourceType) || DATETIME_TYPES.containsKey(sourceType)) {
        return ColumnBinding.of(VARCHAR_FROM_BYTES, ImmutableList.of(nullBytes));
      }
      if (UNIQUEIDENTIFIER_TYPE.equals(sourceType)) {
        return ColumnBinding.of(UNIQUEIDENTIFIER_FROM_BYTES, ImmutableList.of(nullBytes));
      }
      if (BIT_TYPE.equals(sourceType)) {
        return ColumnBinding.of(PreparedStatementValue.nullValue(Types.BOOLEAN));
      }
      return ColumnBinding.of(nullBytes);
    }
    if (BINARY_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.VARBINARY));
    }
    if (NATIONAL_TEXT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofNString(null));
    }
    if (DATETIME_TYPES.containsKey(sourceType)
        && sourceDbTimezoneOffset != null
        && !sourceDbTimezoneOffset.isEmpty()
        && (Type.Code.TIMESTAMP.equals(code) || Type.Code.PG_TIMESTAMPTZ.equals(code))) {
      return ColumnBinding.of(
          "CAST(SWITCHOFFSET(?, ?) AS " + DATETIME_TYPES.get(sourceType) + ")",
          ImmutableList.of(
              PreparedStatementValue.nullValue(Types.VARCHAR),
              PreparedStatementValue.ofString(sourceDbTimezoneOffset)));
    }
    if (INTEGER_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.BIGINT));
    }
    if (BIT_TYPE.equals(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.BOOLEAN));
    }
    if (FLOAT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.DOUBLE));
    }
    if (DECIMAL_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.nullValue(Types.DECIMAL));
    }
    return ColumnBinding.of(PreparedStatementValue.nullValue(Types.VARCHAR));
  }

  /**
   * Maps a custom transformation value of a source column to a {@link ColumnBinding}. The value is
   * written as returned: bound to a plain {@code ?} with the setter of its Java type, without any
   * conversion. Strings for national character columns are sent as Unicode, strings for other
   * character columns as described in {@link #getStringBinding}.
   *
   * <p>SQL Server does not convert a string parameter to a binary column, so a {@code String} for a
   * {@code binary} / {@code varbinary} / {@code image} column is read as hexadecimal text (with or
   * without a {@code 0x} prefix), like a Spanner {@code STRING} value written to such a column and
   * like the {@code 0x...} literal such a custom transformation returned before values were bound.
   * A {@code byte[]} is written as is.
   */
  @VisibleForTesting
  static ColumnBinding getCustomValueBinding(
      SourceColumn sourceColDef, @Nullable Object customValue) {
    if (customValue == null || JSONObject.NULL.equals(customValue)) {
      // Custom values are bound to a plain ?, so their NULLs are typed by the column only.
      return getNullColumnBinding(null, sourceColDef, null);
    }
    String sourceType = DMLGeneratorUtils.normalizeSourceType(sourceColDef.type());
    if (customValue instanceof String && NATIONAL_TEXT_TYPES.contains(sourceType)) {
      return ColumnBinding.of(PreparedStatementValue.ofNString((String) customValue));
    }
    if (customValue instanceof String && TEXT_TYPES.contains(sourceType)) {
      return getStringBinding(sourceColDef, sourceType, (String) customValue);
    }
    if (customValue instanceof String && BINARY_TYPES.contains(sourceType)) {
      return ColumnBinding.of(
          PreparedStatementValue.ofBytes(
              parseHex(
                  (String) customValue,
                  " (a custom transformation returns byte[] or hexadecimal text for column "
                      + sourceColDef.name()
                      + ")")));
    }
    return ColumnBinding.of(PreparedStatementValue.fromObject(customValue));
  }

  /**
   * Binds the text written to a numeric (or unknown type) column the way SQL Server evaluated the
   * unquoted literal previously generated for it: integers that fit a {@code bigint} as {@link
   * Long}, other numbers that fit a {@code decimal} as {@link BigDecimal}, scientific notation of
   * larger / smaller magnitudes as {@link Double}. Any other text (including integers and decimals
   * with more than 38 digits, which SQL Server parses at the precision of the column) is bound as a
   * string (it is never interpreted as SQL), which SQL Server converts to the column type. Blank
   * text is rejected: SQL Server would silently convert it to {@code 0}.
   */
  @VisibleForTesting
  static PreparedStatementValue toNumericValue(String value) {
    String trimmed = value.trim();
    if (trimmed.isEmpty()) {
      throw new InvalidDMLGenerationException(
          "Cannot write blank text to a numeric column: it is not a number");
    }
    boolean isInteger = INTEGER_LITERAL.matcher(trimmed).matches();
    if (isInteger) {
      try {
        return PreparedStatementValue.ofLong(Long.parseLong(trimmed));
      } catch (NumberFormatException e) {
        // Larger than a bigint, handled as a decimal below.
      }
    }
    if (isInteger
        || DECIMAL_LITERAL.matcher(trimmed).matches()
        || SCIENTIFIC_LITERAL.matcher(trimmed).matches()) {
      BigDecimal decimal = toSqlServerDecimal(trimmed);
      if (decimal != null) {
        return PreparedStatementValue.ofBigDecimal(decimal);
      }
      if (SCIENTIFIC_LITERAL.matcher(trimmed).matches()) {
        double d = Double.parseDouble(trimmed);
        if (Double.isFinite(d)) {
          return PreparedStatementValue.ofDouble(d);
        }
      }
    }
    return PreparedStatementValue.ofString(DMLGeneratorUtils.removeNullBytes(value));
  }

  /**
   * Returns {@code value} as a {@link BigDecimal} that a SQL Server {@code decimal} can hold
   * exactly (at most 38 digits, non-negative scale), or {@code null} if it cannot.
   */
  @Nullable
  private static BigDecimal toSqlServerDecimal(String value) {
    BigDecimal decimal;
    try {
      decimal = new BigDecimal(value);
    } catch (NumberFormatException e) {
      return null; // Exponent outside the int range.
    }
    long scale = decimal.scale();
    long digits = Math.max(decimal.precision() - scale, 0L) + Math.max(scale, 0L);
    if (digits > MAX_DECIMAL_DIGITS || scale > MAX_DECIMAL_DIGITS) {
      // Trailing zeros of the fraction (e.g. 1.000...0) do not change the value.
      decimal = decimal.stripTrailingZeros();
      scale = decimal.scale();
      digits = Math.max(decimal.precision() - scale, 0L) + Math.max(scale, 0L);
      if (digits > MAX_DECIMAL_DIGITS || scale > MAX_DECIMAL_DIGITS) {
        return null;
      }
    }
    return scale < 0 ? decimal.setScale(0) : decimal;
  }

  /**
   * Decodes the hex text of a binary value, with or without a {@code 0x} prefix. Like a SQL Server
   * binary constant, an odd number of digits is read with a leading zero ({@code ABC} is {@code
   * 0x0ABC}). {@code hint} is appended to the error message.
   */
  private static byte[] parseHex(String value, String hint) {
    String hex = value.startsWith("0x") || value.startsWith("0X") ? value.substring(2) : value;
    if (hex.length() % 2 != 0) {
      hex = "0" + hex;
    }
    try {
      return HexFormat.of().parseHex(hex);
    } catch (IllegalArgumentException e) {
      throw new InvalidDMLGenerationException(
          String.format(
              "Cannot write '%s' to a binary column: it is not hexadecimal text%s",
              StringUtils.abbreviate(value, 64), hint),
          e);
    }
  }
}
