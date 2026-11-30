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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SessionBasedMapper;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceColumn;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceDatabaseType;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceSchema;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceTable;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.templates.changestream.TrimmedShardedDataChangeRecord;
import com.google.cloud.teleport.v2.templates.dbutils.dml.ColumnBinding;
import com.google.cloud.teleport.v2.templates.dbutils.dml.PreparedStatementValue;
import com.google.cloud.teleport.v2.templates.exceptions.InvalidDMLGenerationException;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorRequest;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.google.cloud.teleport.v2.templates.utils.SchemaUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.gson.FieldNamingPolicy;
import com.google.gson.GsonBuilder;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.commons.io.IOUtils;
import org.json.JSONObject;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class PostgreSQLDMLGeneratorTest {

  @Test
  public void tableAndAllColumnNameTypesMatch() {
    String sessionFile = "src/test/resources/allMatchSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}");
    JSONObject keyValuesJson = new JSONObject("{\"SingerId\":\"999\"}");

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    assertThat(sql).contains("\"FirstName\" = EXCLUDED.\"FirstName\"");
    assertThat(sql).contains("\"LastName\" = EXCLUDED.\"LastName\"");
    assertThat(sql).contains("ON CONFLICT (\"SingerId\") DO UPDATE SET");
    assertThat(sql).doesNotContain("kk");
    assertThat(sql).doesNotContain("ll");
    assertThat(sql).doesNotContain("999");
    assertThat(bound.value("FirstName")).isEqualTo("kk");
    assertThat(bound.value("LastName")).isEqualTo("ll");
    assertThat(bound.value("SingerId")).isEqualTo(999L);
  }

  @Test
  public void deleteMultiplePKColumns() {
    String sessionFile = "src/test/resources/MultiColmPKSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"LastName\":null}");
    JSONObject keyValuesJson = new JSONObject("{\"SingerId\":\"999\",\"FirstName\":\"kk\"}");

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "DELETE", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    assertThat(sql).startsWith("DELETE FROM \"Singers\" WHERE ");
    assertThat(sql).doesNotContain("kk");
    assertThat(sql).doesNotContain("999");
    assertThat(bound.placeholder("FirstName")).isEqualTo("?");
    assertThat(bound.value("FirstName")).isEqualTo("kk");
    assertThat(bound.placeholder("SingerId")).isEqualTo("?");
    assertThat(bound.value("SingerId")).isEqualTo(999L);
  }

  @Test
  public void primaryKeyNotFoundInJson() {
    String sessionFile = "src/test/resources/allMatchSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}");
    JSONObject keyValuesJson = new JSONObject("{\"SomeRandomName\":\"999\"}");

    PostgreSQLDMLGenerator postgreSQLDMLGenerator = new PostgreSQLDMLGenerator();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            postgreSQLDMLGenerator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));
  }

  @Test
  public void primaryKeyNotPresentInSourceSchema() {
    String sessionFile = "src/test/resources/sourceNoPkSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}");
    JSONObject keyValuesJson = new JSONObject("{\"SingerId\":\"999\"}");

    PostgreSQLDMLGenerator postgreSQLDMLGenerator = new PostgreSQLDMLGenerator();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            postgreSQLDMLGenerator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));
  }

  @Test
  public void allDatatypesDML() throws Exception {
    assertAllDatatypesDML("src/test/resources/pgAllDatatypesSession.json");
  }

  @Test
  public void pgDialectAllDatatypesDML() throws Exception {
    assertAllDatatypesDML("src/test/resources/pgDialectPostgresSession.json");
  }

  private static void assertAllDatatypesDML(String sessionFile) throws Exception {
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    String record;
    try (InputStream stream =
        Channels.newInputStream(
            FileSystems.open(
                FileSystems.matchNewResource(
                    "src/test/resources/bufferInputAllDatatypes.json", false)))) {
      record = IOUtils.toString(stream, StandardCharsets.UTF_8);
    }

    TrimmedShardedDataChangeRecord chrec =
        new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.IDENTITY)
            .create()
            .fromJson(record, TrimmedShardedDataChangeRecord.class);

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        chrec.getModType().name(),
                        chrec.getTableName(),
                        new JSONObject(chrec.getMod().getNewValuesJson()),
                        new JSONObject(chrec.getMod().getKeysJson()),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    // No raw data values appear in the SQL text.
    assertThat(sql).doesNotContain("aaaaaddd");
    assertThat(sql).doesNotContain("<longtext_column>");
    assertThat(sql).doesNotContain("2023-05-18");
    assertThat(sql).doesNotContain("\\x616263");

    // Numeric & boolean columns (integer targets always bind as Long to keep PG B-tree indexes;
    // real binds as Float; double precision binds as Double; numeric binds as BigDecimal).
    assertThat(bound.value("id")).isEqualTo(12L);
    assertThat(bound.value("mediumint_column")).isEqualTo(333L);
    assertThat(bound.value("tinyint_column")).isEqualTo(1L);
    assertThat(bound.value("smallint_column")).isEqualTo(22L);
    assertThat(bound.value("bigint_column")).isEqualTo(4444L);
    assertThat(bound.value("year_column")).isEqualTo(2023L);
    assertThat(bound.param("float_column")).isEqualTo(PreparedStatementValue.ofFloat(4.2f));
    assertThat(bound.param("double_column")).isEqualTo(PreparedStatementValue.ofDouble(42.42));
    assertThat(bound.decimal("decimal_column")).isEqualTo(new BigDecimal("444.222"));
    assertThat(bound.value("bool_column")).isEqualTo(false);

    // Bytea columns (Base64 decoded).
    assertThat(bound.bytes("tinyblob_column")).isEqualTo(base64("YWJj"));
    assertThat(bound.bytes("binary_column")).isEqualTo(base64("YWJjbGFyZ2U="));
    assertThat(bound.bytes("mediumblob_column")).isEqualTo(base64("YWJjbGFyZ2U="));
    assertThat(bound.bytes("varbinary_column")).isEqualTo(base64("YWJjbGFyZ2U="));
    assertThat(bound.bytes("longblob_column")).isEqualTo(base64("YWJsb25nYmxvYmM="));
    assertThat(bound.bytes("blob_column")).isEqualTo(base64("YWJiaWdj"));

    // Character & scalar-mapped string-array columns.
    assertThat(bound.param("varchar_column")).isEqualTo(PreparedStatementValue.ofString("abc"));
    assertThat(bound.param("text_column")).isEqualTo(PreparedStatementValue.ofString("aaaaaddd"));
    assertThat(bound.param("char_column")).isEqualTo(PreparedStatementValue.ofString("<char_c"));
    assertThat(bound.param("enum_column")).isEqualTo(PreparedStatementValue.ofString("1"));
    assertThat(bound.param("tinytext_column"))
        .isEqualTo(PreparedStatementValue.ofString("<tinytext_column>"));
    assertThat(bound.param("mediumtext_column"))
        .isEqualTo(PreparedStatementValue.ofString("<mediumtext_column>"));
    assertThat(bound.param("longtext_column"))
        .isEqualTo(PreparedStatementValue.ofString("<longtext_column>"));
    assertThat(bound.param("set_column")).isEqualTo(PreparedStatementValue.ofString("1,2"));

    // Temporal columns (Types.OTHER for date/time; ?::timestamptz for timestamp/datetime).
    assertThat(bound.placeholder("date_column")).isEqualTo("?");
    assertThat(bound.param("date_column"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2023-05-18"));
    assertThat(bound.placeholder("time_column")).isEqualTo("?");
    assertThat(bound.param("time_column"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("10:10:10"));
    assertThat(bound.placeholder("datetime_column")).isEqualTo("?::timestamptz");
    assertThat(bound.param("datetime_column"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2023-05-18T12:01:13.088397258Z"));
    assertThat(bound.placeholder("timestamp_column")).isEqualTo("?::timestamptz");
    assertThat(bound.param("timestamp_column"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2023-05-18T12:01:13.088397258Z"));

    // ON CONFLICT DO UPDATE SET references EXCLUDED.
    assertThat(sql).contains("\"mediumint_column\" = EXCLUDED.\"mediumint_column\"");
    assertThat(sql).contains("\"tinyblob_column\" = EXCLUDED.\"tinyblob_column\"");
    assertThat(sql).contains("\"datetime_column\" = EXCLUDED.\"datetime_column\"");
    assertThat(sql).contains("\"float_column\" = EXCLUDED.\"float_column\"");
    assertThat(sql).contains("\"decimal_column\" = EXCLUDED.\"decimal_column\"");
    assertThat(sql).contains("\"bool_column\" = EXCLUDED.\"bool_column\"");
    assertThat(sql).contains("\"char_column\" = EXCLUDED.\"char_column\"");
  }

  @Test
  public void testNullValidationsRequest() {
    PostgreSQLDMLGenerator generator = new PostgreSQLDMLGenerator();
    assertThrows(InvalidDMLGenerationException.class, () -> generator.getDMLStatement(null));

    Ddl ddl = Ddl.builder().build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL).databaseName("test").build();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "T", new JSONObject(), new JSONObject(), "+00:00")
                    .setSchemaMapper(null)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));

    ISchemaMapper schemaMapper =
        new SessionBasedMapper("src/test/resources/allMatchSession.json", ddl);

    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "T", new JSONObject(), new JSONObject(), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(null)
                    .setSourceSchema(sourceSchema)
                    .build()));

    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "T", new JSONObject(), new JSONObject(), "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(null)
                    .build()));
  }

  @Test
  public void testUnsupportedModType() {
    String sessionFile = "src/test/resources/allMatchSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    PostgreSQLDMLGenerator generator = new PostgreSQLDMLGenerator();
    assertThrows(
        InvalidDMLGenerationException.class,
        () ->
            generator.getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "REPLACE",
                        "Singers",
                        new JSONObject("{\"FirstName\":\"a\"}"),
                        new JSONObject("{\"SingerId\":\"1\"}"),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build()));
  }

  @Test
  public void testBytesAndStringBindings() {
    // Spanner BYTES -> bytea binds decoded bytes directly as byte[].
    assertThat(bindValue(Type.bytes(), "bytea", "{\"c\":\"SGVsbG8=\"}"))
        .isEqualTo(PreparedStatementValue.ofBytes("Hello".getBytes(StandardCharsets.UTF_8)));
    assertThat(bindValue(Type.pgBytea(), "bytea", "{\"c\":\"\"}"))
        .isEqualTo(PreparedStatementValue.ofBytes(new byte[0]));
    // Null bytes inside bytea are preserved.
    assertThat(bindValue(Type.bytes(), "bytea", "{\"c\":\"AA==\"}"))
        .isEqualTo(PreparedStatementValue.ofBytes(new byte[] {0}));
    // Invalid Base64 fails fast.
    assertThrows(
        IllegalArgumentException.class,
        () -> bindValue(Type.bytes(), "bytea", "{\"c\":\"invalid-base64!\"}"));

    // Spanner BYTES -> character column binds PostgreSQL hex bytea text (\x...) as VARCHAR so both
    // INSERT and DELETE work without text=bytea operator errors (including negative signed bytes).
    assertThat(bindValue(Type.bytes(), "text", "{\"c\":\"YWJj\"}"))
        .isEqualTo(PreparedStatementValue.ofString("\\x616263"));
    assertThat(bindValue(Type.pgBytea(), "varchar", "{\"c\":\"\"}"))
        .isEqualTo(PreparedStatementValue.ofString("\\x"));
    String highBytesBase64 =
        Base64.getEncoder().encodeToString(new byte[] {(byte) 0xFF, (byte) 0x80, 0x00});
    assertThat(bindValue(Type.bytes(), "text", "{\"c\":\"" + highBytesBase64 + "\"}"))
        .isEqualTo(PreparedStatementValue.ofString("\\xff8000"));

    // Spanner STRING -> text binds raw value (single quotes unescaped, NUL stripped).
    assertThat(bindValue(Type.string(), "text", "{\"c\":\"it's a\\u0000 string\"}"))
        .isEqualTo(PreparedStatementValue.ofString("it's a string"));

    // Spanner STRING -> bytea binds as Types.OTHER so PostgreSQL parses bytea text safely.
    assertThat(bindValue(Type.string(), "bytea", "{\"c\":\"\\\\x48656c6c6f\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("\\x48656c6c6f"));
  }

  @Test
  public void testStructuredTemporalAndArrayBindings() {
    assertThat(bindValue(Type.string(), "uuid", "{\"c\":\"123e4567-e89b-12d3-a456-426614174000\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("123e4567-e89b-12d3-a456-426614174000"));
    assertThat(bindValue(Type.uuid(), "uuid", "{\"c\":\"123e4567-e89b-12d3-a456-426614174000\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("123e4567-e89b-12d3-a456-426614174000"));
    assertThat(bindValue(Type.pgUuid(), "uuid", "{\"c\":\"123e4567-e89b-12d3-a456-426614174000\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("123e4567-e89b-12d3-a456-426614174000"));
    assertThat(bindValue(Type.string(), "jsonb", "{\"c\":\"{\\\"a\\\": 1}\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"a\": 1}"));
    assertThat(bindValue(Type.json(), "json", "{\"c\":\"{\\\"k\\\": \\\"v\\\"}\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"k\": \"v\"}"));
    assertThat(bindValue(Type.pgJsonb(), "jsonb", "{\"c\":\"{\\\"k\\\": \\\"v\\\"}\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"k\": \"v\"}"));
    assertThat(bindValue(Type.date(), "date", "{\"c\":\"2012-09-17\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2012-09-17"));
    assertThat(bindValue(Type.pgDate(), "date", "{\"c\":\"2012-09-17\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2012-09-17"));
    assertThat(bindValue(Type.string(), "time without time zone", "{\"c\":\"10:10:10\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("10:10:10"));
    assertThat(bindValue(Type.string(), "timetz", "{\"c\":\"10:10:10+00\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("10:10:10+00"));

    // Native PostgreSQL array columns format valid "{...}" literals with proper escaping and NULLs.
    assertThat(
            bindValue(
                Type.array(Type.string()),
                "text[]",
                "{\"c\":[\"a,b\",\"say \\\"hi\\\"\",\"back\\\\slash\",null,\"x\\u0000y\"]}"))
        .isEqualTo(
            PreparedStatementValue.ofUnspecified(
                "{\"a,b\",\"say \\\"hi\\\"\",\"back\\\\slash\",NULL,\"xy\"}"));
    assertThat(bindValue(Type.array(Type.int64()), "bigint[]", "{\"c\":[\"1\",2,null]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"1\",\"2\",NULL}"));
    assertThat(bindValue(Type.pgArray(Type.pgText()), "character varying[]", "{\"c\":[\"x\"]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"x\"}"));
    assertThat(bindValue(Type.pgArray(Type.pgInt8()), "integer[]", "{\"c\":[10,20]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"10\",\"20\"}"));
    // ARRAY<BYTES> / PG_ARRAY<PG_BYTEA> -> bytea[] Base64-decodes each element into hex bytea.
    assertThat(bindValue(Type.array(Type.bytes()), "bytea[]", "{\"c\":[\"SGVsbG8=\",null,\"\"]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"\\\\x48656c6c6f\",NULL,\"\\\\x\"}"));
    assertThat(bindValue(Type.pgArray(Type.pgBytea()), "bytea[]", "{\"c\":[\"YWJj\"]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"\\\\x616263\"}"));
    // Empty array and string literal "NULL" (distinct from SQL NULL element).
    assertThat(bindValue(Type.array(Type.string()), "text[]", "{\"c\":[]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{}"));
    assertThat(bindValue(Type.array(Type.string()), "text[]", "{\"c\":[\"NULL\",null]}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"NULL\",NULL}"));
    // Scalar text target still receives comma-joined string for backward compatibility.
    assertThat(bindValue(Type.array(Type.string()), "text", "{\"c\":[\"1\",\"2\"]}"))
        .isEqualTo(PreparedStatementValue.ofString("1,2"));

    // Timestamp & timestamptz use ?::timestamptz placeholder and Types.OTHER parameter.
    for (Type spannerTsType :
        new Type[] {Type.timestamp(), Type.pgTimestamptz(), Type.pgCommitTimestamp()}) {
      for (String tsType :
          new String[] {
            "timestamp",
            "timestamp without time zone",
            "timestamp with time zone",
            "timestamptz",
            "TIMESTAMP(6) WITH TIME ZONE"
          }) {
        ColumnBinding binding =
            bind(spannerTsType, tsType, "{\"c\":\"2023-05-18T12:01:13.088397258Z\"}");
        assertThat(binding.getPlaceholderSql()).isEqualTo("?::timestamptz");
        assertThat(binding.getParams())
            .containsExactly(
                PreparedStatementValue.ofUnspecified("2023-05-18T12:01:13.088397258Z"));
      }
    }
  }

  @Test
  public void testBooleanAndNumericCrossTypeSafety() {
    // Boolean target: BOOL -> ofBoolean; INT64 / STRING "0"/"1" -> ofUnspecified (never
    // int8/numeric
    // OID, which PostgreSQL rejects for boolean columns).
    assertThat(bindValue(Type.bool(), "boolean", "{\"c\":true}"))
        .isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(bindValue(Type.pgBool(), "bool", "{\"c\":false}"))
        .isEqualTo(PreparedStatementValue.ofBoolean(false));
    assertThat(bindValue(Type.string(), "boolean", "{\"c\":\"TRUE\"}"))
        .isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(bindValue(Type.string(), "boolean", "{\"c\":\"1\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1"));
    assertThat(bindValue(Type.int64(), "boolean", "{\"c\":\"0\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("0"));

    // Numeric target: BOOL or "true" must NEVER bind as OID BOOL (no cast bool -> int/numeric).
    assertThat(bindValue(Type.bool(), "integer", "{\"c\":true}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("true"));
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"false\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("false"));

    // JSON numbers (not just strings) work for INT64 / PG_INT8.
    assertThat(bindValue(Type.int64(), "bigint", "{\"c\":42}"))
        .isEqualTo(PreparedStatementValue.ofLong(42L));
    assertThat(bindValue(Type.pgInt8(), "integer", "{\"c\":99}"))
        .isEqualTo(PreparedStatementValue.ofLong(99L));
  }

  @Test
  public void testNumericScientificNotationBoundsOverflowUnderflowAndNonFinite() {
    // Integer targets bind integer strings (including exact-integer decimals/scientific notation)
    // as Long (OID INT8) to preserve PostgreSQL PK indexes; fractional strings bind as BigDecimal.
    assertThat(bindValue(Type.string(), "integer", "{\"c\":\"42\"}"))
        .isEqualTo(PreparedStatementValue.ofLong(42L));
    assertThat(bindValue(Type.string(), "integer", "{\"c\":\"1.00\"}"))
        .isEqualTo(PreparedStatementValue.ofLong(1L));
    assertThat(bindValue(Type.string(), "integer", "{\"c\":\"1e2\"}"))
        .isEqualTo(PreparedStatementValue.ofLong(100L));
    assertThat(bindValue(Type.string(), "integer", "{\"c\":\"1.5\"}"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("1.5")));
    assertThat(bindValue(Type.string(), "bigint", "{\"c\":\"9223372036854775807\"}"))
        .isEqualTo(PreparedStatementValue.ofLong(Long.MAX_VALUE));

    // Scientific notation for numeric/decimal preserves full precision (no Double.parseDouble loss
    // or underflow to 0.0).
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"1.234567890123456789E+10\"}"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("1.234567890123456789E+10")));
    assertThat(bindValue(Type.string(), "numeric(10, 2)", "{\"c\":\"1E-500\"}"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("1E-500")));
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"1E+50000\"}"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("1E+50000")));

    // Out-of-bounds exponents & huge digit strings fall back cleanly to Types.OTHER without DoS.
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"1E+200000\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E+200000"));
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"1E-20000\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E-20000"));
    String hugeDigits = "9".repeat(200_000);
    assertThat(bindValue(Type.string(), "numeric", "{\"c\":\"" + hugeDigits + "\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified(hugeDigits));

    // Float4 (real) binds as Float (OID REAL); Float8 (double precision) binds as Double.
    assertThat(bindValue(Type.float32(), "real", "{\"c\":1.1}"))
        .isEqualTo(PreparedStatementValue.ofFloat(1.1f));
    assertThat(bindValue(Type.string(), "double precision", "{\"c\":\"1.7976931348623157E308\"}"))
        .isEqualTo(PreparedStatementValue.ofDouble(Double.MAX_VALUE));
    // Explicit zero stays 0.0 / 0.0f.
    assertThat(bindValue(Type.string(), "double precision", "{\"c\":\"0.0e-400\"}"))
        .isEqualTo(PreparedStatementValue.ofDouble(0.0d));
    assertThat(bindValue(Type.string(), "real", "{\"c\":\"0.0e-50\"}"))
        .isEqualTo(PreparedStatementValue.ofFloat(0.0f));
    // Non-zero overflow or underflow falls back to Types.OTHER instead of silent Infinity / 0.0.
    assertThat(bindValue(Type.string(), "double precision", "{\"c\":\"1E+500\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E+500"));
    assertThat(bindValue(Type.string(), "double precision", "{\"c\":\"1e-400\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1e-400"));
    assertThat(bindValue(Type.string(), "real", "{\"c\":\"1e-50\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1e-50"));
    assertThat(bindValue(Type.pgNumeric(), "double precision", "{\"c\":\"1E+500\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E+500"));
    assertThat(bindValue(Type.pgNumeric(), "double precision", "{\"c\":\"1E-500\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E-500"));

    // Non-finite floats/numerics do not throw NumberFormatException.
    assertThat(bindValue(Type.float64(), "double precision", "{\"c\":\"NaN\"}").getValue())
        .isEqualTo(Double.NaN);
    assertThat(bindValue(Type.float64(), "double precision", "{\"c\":\"Infinity\"}").getValue())
        .isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(bindValue(Type.float32(), "real", "{\"c\":\"-Infinity\"}").getValue())
        .isEqualTo(Float.NEGATIVE_INFINITY);
    assertThat(bindValue(Type.pgNumeric(), "numeric", "{\"c\":\"NaN\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("NaN"));
    assertThat(bindValue(Type.float64(), "numeric", "{\"c\":\"-Infinity\"}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("-Infinity"));
    assertThat(bindValue(Type.float64(), "text", "{\"c\":\"NaN\"}"))
        .isEqualTo(PreparedStatementValue.ofString("NaN"));
  }

  @Test
  public void testCustomTransformationBindingsDispatchedByTargetType() {
    // Character targets always bind as VARCHAR regardless of Java object type (so DELETE works).
    assertThat(customValue("text", "kk ll")).isEqualTo(PreparedStatementValue.ofString("kk ll"));
    assertThat(customValue("varchar(50)", "'quoted'"))
        .isEqualTo(PreparedStatementValue.ofString("'quoted'"));
    assertThat(customValue("text", 42)).isEqualTo(PreparedStatementValue.ofString("42"));
    assertThat(customValue("text", Boolean.TRUE))
        .isEqualTo(PreparedStatementValue.ofString("true"));
    assertThat(customValue("text", 3.14)).isEqualTo(PreparedStatementValue.ofString("3.14"));
    assertThat(customValue("text", Double.NaN)).isEqualTo(PreparedStatementValue.ofString("NaN"));
    assertThat(customValue("text", "abc".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo(PreparedStatementValue.ofString("\\x616263"));

    // Numeric targets bind according to target PG column type.
    assertThat(customValue("integer", "42")).isEqualTo(PreparedStatementValue.ofLong(42L));
    assertThat(customValue("bigint", 7L)).isEqualTo(PreparedStatementValue.ofLong(7L));
    assertThat(customValue("numeric", "1.234567890123456789E+10"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("1.234567890123456789E+10")));
    assertThat(customValue("numeric", new BigInteger("12345678901234567890")))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("12345678901234567890")));
    assertThat(customValue("numeric", new BigDecimal("1E+200000")))
        .isEqualTo(PreparedStatementValue.ofUnspecified("1E+200000"));
    assertThat(customValue("real", 1.1f)).isEqualTo(PreparedStatementValue.ofFloat(1.1f));
    assertThat(customValue("double precision", 1.1f))
        .isEqualTo(PreparedStatementValue.ofDouble(1.1));
    assertThat(customValue("double precision", Double.NaN).getValue()).isEqualTo(Double.NaN);
    assertThat(customValue("real", Double.NaN).getValue()).isEqualTo(Float.NaN);
    assertThat(customValue("numeric", Double.POSITIVE_INFINITY))
        .isEqualTo(PreparedStatementValue.ofUnspecified("Infinity"));
    assertThat(customValue("integer", Boolean.TRUE))
        .isEqualTo(PreparedStatementValue.ofUnspecified("true"));

    // Boolean targets bind Boolean as ofBoolean and numbers/other strings as Types.OTHER.
    assertThat(customValue("boolean", Boolean.TRUE))
        .isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(customValue("boolean", "true")).isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(customValue("boolean", 1)).isEqualTo(PreparedStatementValue.ofUnspecified("1"));

    // Structured & binary targets.
    assertThat(customValue("jsonb", "{\"k\":1}"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("{\"k\":1}"));
    assertThat(customValue("jsonb", 42)).isEqualTo(PreparedStatementValue.ofUnspecified("42"));
    UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    assertThat(customValue("uuid", uuid))
        .isEqualTo(PreparedStatementValue.ofUnspecified("123e4567-e89b-12d3-a456-426614174000"));
    byte[] bytes = "raw".getBytes(StandardCharsets.UTF_8);
    assertThat(customValue("bytea", bytes)).isEqualTo(PreparedStatementValue.ofBytes(bytes));

    // Null & JSONObject.NULL both bind as Types.NULL.
    assertThat(customValue("integer", null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(customValue("text", JSONObject.NULL))
        .isEqualTo(PreparedStatementValue.nullValue(Types.NULL));

    // Timestamp custom value uses plain ? placeholder (no ::timestamptz cast).
    SourceColumn tsCol = mock(SourceColumn.class);
    when(tsCol.type()).thenReturn("timestamp with time zone");
    ColumnBinding tsBinding =
        PostgreSQLDMLGenerator.getCustomValueBinding(tsCol, "2024-01-01 10:00:00");
    assertThat(tsBinding.getPlaceholderSql()).isEqualTo("?");
    assertThat(tsBinding.getParams())
        .containsExactly(PreparedStatementValue.ofUnspecified("2024-01-01 10:00:00"));
  }

  @Test
  public void testCustomTransformationEndToEndIncludingNull() {
    String sessionFile = "src/test/resources/customTransformation.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    Map<String, Object> customTransformation = new HashMap<>();
    customTransformation.put("FullName", "kk ll");
    customTransformation.put("SingerId", "1");

    DMLGeneratorResponse response =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT",
                        "Singers",
                        new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}"),
                        new JSONObject("{\"SingerId\":\"999\"}"),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .setCustomTransformationResponse(customTransformation)
                    .build());
    BoundDml bound = BoundDml.of(response);
    assertThat(response.getDmlStatement()).doesNotContain("kk ll");
    assertThat(bound.value("FullName")).isEqualTo("kk ll");
    assertThat(bound.param("SingerId")).isEqualTo(PreparedStatementValue.ofLong(1L));

    // Null custom transformation output must bind as NULL without throwing NPE.
    Map<String, Object> nullCustom = new HashMap<>();
    nullCustom.put("FullName", null);
    DMLGeneratorResponse nullResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT",
                        "Singers",
                        new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}"),
                        new JSONObject("{\"SingerId\":\"999\"}"),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .setCustomTransformationResponse(nullCustom)
                    .build());
    BoundDml nullBound = BoundDml.of(nullResponse);
    assertThat(nullBound.param("FullName")).isEqualTo(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(nullBound.value("SingerId")).isEqualTo(999L);
  }

  @Test
  public void testSymmetricalDeleteAcrossPgPkTypes() {
    Ddl ddl =
        Ddl.builder()
            .createTable("TypedPk")
            .column("real_pk")
            .float32()
            .endColumn()
            .column("dbl_pk")
            .float64()
            .endColumn()
            .column("num_pk")
            .numeric()
            .endColumn()
            .column("uuid_pk")
            .uuid()
            .endColumn()
            .column("date_pk")
            .date()
            .endColumn()
            .column("ts_pk")
            .timestamp()
            .endColumn()
            .column("bytea_pk")
            .bytes()
            .max()
            .endColumn()
            .column("bool_pk")
            .bool()
            .endColumn()
            .column("int_pk")
            .string()
            .max()
            .endColumn()
            .column("text_pk")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("real_pk")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("TypedPk")
            .columns(
                ImmutableList.of(
                    srcCol("real_pk", "real"),
                    srcCol("dbl_pk", "double precision"),
                    srcCol("num_pk", "numeric"),
                    srcCol("uuid_pk", "uuid"),
                    srcCol("date_pk", "date"),
                    srcCol("ts_pk", "timestamp with time zone"),
                    srcCol("bytea_pk", "bytea"),
                    srcCol("bool_pk", "boolean"),
                    srcCol("int_pk", "integer"),
                    srcCol("text_pk", "text")))
            .primaryKeyColumns(
                ImmutableList.of(
                    "real_pk",
                    "dbl_pk",
                    "num_pk",
                    "uuid_pk",
                    "date_pk",
                    "ts_pk",
                    "bytea_pk",
                    "bool_pk",
                    "int_pk",
                    "text_pk"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL)
            .databaseName("testdb")
            .tables(ImmutableMap.of("TypedPk", sourceTable))
            .build();
    ISchemaMapper mapper =
        identityMapper(
            "TypedPk",
            "real_pk",
            "dbl_pk",
            "num_pk",
            "uuid_pk",
            "date_pk",
            "ts_pk",
            "bytea_pk",
            "bool_pk",
            "int_pk",
            "text_pk");

    JSONObject keys =
        new JSONObject()
            .put("real_pk", 1.1)
            .put("dbl_pk", 2.2)
            .put("num_pk", "3.3")
            .put("uuid_pk", "123e4567-e89b-12d3-a456-426614174000")
            .put("date_pk", "2024-01-02")
            .put("ts_pk", "2024-01-02T03:04:05Z")
            .put("bytea_pk", "YWJj")
            .put("bool_pk", true)
            .put("int_pk", "42")
            .put("text_pk", "ignored");
    Map<String, Object> custom = new HashMap<>();
    // Custom transform returns boxed Integer for text_pk: must bind as VARCHAR so DELETE matches.
    custom.put("text_pk", 123);

    DMLGeneratorResponse response =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder("DELETE", "TypedPk", new JSONObject(), keys, "+00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .setCustomTransformationResponse(custom)
                    .build());
    BoundDml bound = BoundDml.of(response);

    assertThat(bound.param("real_pk")).isEqualTo(PreparedStatementValue.ofFloat(1.1f));
    assertThat(bound.param("dbl_pk")).isEqualTo(PreparedStatementValue.ofDouble(2.2));
    assertThat(bound.param("num_pk"))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("3.3")));
    assertThat(bound.param("uuid_pk"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("123e4567-e89b-12d3-a456-426614174000"));
    assertThat(bound.param("date_pk"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2024-01-02"));
    assertThat(bound.placeholder("ts_pk")).isEqualTo("?::timestamptz");
    assertThat(bound.param("ts_pk"))
        .isEqualTo(PreparedStatementValue.ofUnspecified("2024-01-02T03:04:05Z"));
    assertThat(bound.param("bytea_pk"))
        .isEqualTo(PreparedStatementValue.ofBytes("abc".getBytes(StandardCharsets.UTF_8)));
    assertThat(bound.param("bool_pk")).isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(bound.param("int_pk")).isEqualTo(PreparedStatementValue.ofLong(42L));
    assertThat(bound.param("text_pk")).isEqualTo(PreparedStatementValue.ofString("123"));
  }

  @Test
  public void testGeneratedColumnsAndGeneratedPkUpsertAndDeleteWithNull() {
    Ddl ddl =
        Ddl.builder()
            .createTable("Singers")
            .column("GenPk")
            .string()
            .max()
            .endColumn()
            .column("FirstName")
            .string()
            .max()
            .endColumn()
            .column("LastName")
            .string()
            .max()
            .endColumn()
            .column("GenNonPk")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("GenPk")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("Singers")
            .columns(
                ImmutableList.of(
                    SourceColumn.builder(SourceDatabaseType.POSTGRESQL)
                        .name("GenPk")
                        .type("text")
                        .isGenerated(true)
                        .build(),
                    srcCol("FirstName", "text"),
                    srcCol("LastName", "text"),
                    SourceColumn.builder(SourceDatabaseType.POSTGRESQL)
                        .name("GenNonPk")
                        .type("text")
                        .isGenerated(true)
                        .build()))
            .primaryKeyColumns(ImmutableList.of("GenPk"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL)
            .databaseName("testdb")
            .tables(ImmutableMap.of("Singers", sourceTable))
            .build();
    ISchemaMapper mapper = identityMapper("Singers", "GenPk", "FirstName", "LastName", "GenNonPk");

    JSONObject newValues = new JSONObject("{\"FirstName\":\"Ada\",\"LastName\":null}");
    JSONObject keyValues = new JSONObject("{\"GenPk\":\"Ada\"}");

    // Upsert skips both generated PK and generated non-PK, binding non-PK columns once.
    DMLGeneratorResponse upsertResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder("INSERT", "Singers", newValues, keyValues, "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    BoundDml upsertBound = BoundDml.of(upsertResp);
    assertThat(upsertResp.getDmlStatement()).doesNotContain("GenNonPk");
    assertThat(upsertResp.getDmlStatement()).contains("ON CONFLICT (\"GenPk\") DO UPDATE SET");
    assertThat(upsertBound.value("FirstName")).isEqualTo("Ada");
    assertThat(upsertBound.param("LastName"))
        .isEqualTo(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(upsertResp.getPreparedStatementParameters()).hasSize(2);

    // Delete on generated-PK table emits IS NULL for null non-PK columns instead of "= ?".
    DMLGeneratorResponse deleteResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder("DELETE", "Singers", newValues, keyValues, "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    assertThat(deleteResp.getDmlStatement())
        .isEqualTo("DELETE FROM \"Singers\" WHERE \"FirstName\" = ? AND \"LastName\" IS NULL");
    assertThat(deleteResp.getPreparedStatementParameters())
        .containsExactly(PreparedStatementValue.ofString("Ada"));
    BoundDml deleteBound = BoundDml.of(deleteResp);
    assertThat(deleteBound.value("FirstName")).isEqualTo("Ada");
    assertThat(deleteBound.placeholder("LastName")).isEqualTo("IS NULL");

    // All-NULL delete on generated-PK table emits pure IS NULL predicates with empty param list.
    DMLGeneratorResponse allNullDelete =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "DELETE",
                        "Singers",
                        new JSONObject("{\"FirstName\":null,\"LastName\":null}"),
                        keyValues,
                        "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    assertThat(allNullDelete.getDmlStatement())
        .isEqualTo("DELETE FROM \"Singers\" WHERE \"FirstName\" IS NULL AND \"LastName\" IS NULL");
    assertThat(allNullDelete.getPreparedStatementParameters()).isEmpty();
  }

  @Test
  public void testCompositeRegularAndGeneratedPrimaryKeyUpsertAndDelete() {
    Ddl ddl =
        Ddl.builder()
            .createTable("Items")
            .column("TenantId")
            .int64()
            .endColumn()
            .column("GenCode")
            .string()
            .max()
            .endColumn()
            .column("Name")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("TenantId")
            .asc("GenCode")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("Items")
            .columns(
                ImmutableList.of(
                    srcCol("TenantId", "bigint"),
                    SourceColumn.builder(SourceDatabaseType.POSTGRESQL)
                        .name("GenCode")
                        .type("text")
                        .isGenerated(true)
                        .build(),
                    srcCol("Name", "text")))
            .primaryKeyColumns(ImmutableList.of("TenantId", "GenCode"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL)
            .databaseName("testdb")
            .tables(ImmutableMap.of("Items", sourceTable))
            .build();
    ISchemaMapper mapper = identityMapper("Items", "TenantId", "GenCode", "Name");

    JSONObject keys = new JSONObject("{\"TenantId\":\"7\",\"GenCode\":\"C1\"}");
    JSONObject values = new JSONObject("{\"Name\":\"Widget\"}");

    DMLGeneratorResponse upsert =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder("INSERT", "Items", values, keys, "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    BoundDml upsertBound = BoundDml.of(upsert);
    assertThat(upsert.getDmlStatement())
        .isEqualTo(
            "INSERT INTO \"Items\" (\"TenantId\",\"Name\") VALUES (?,?) ON CONFLICT"
                + " (\"TenantId\",\"GenCode\") DO UPDATE SET \"Name\" = EXCLUDED.\"Name\"");
    assertThat(upsertBound.value("TenantId")).isEqualTo(7L);
    assertThat(upsertBound.value("Name")).isEqualTo("Widget");

    DMLGeneratorResponse delete =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder("DELETE", "Items", values, keys, "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    assertThat(delete.getDmlStatement())
        .isEqualTo("DELETE FROM \"Items\" WHERE \"TenantId\" = ? AND \"Name\" = ?");
    assertThat(delete.getPreparedStatementParameters())
        .containsExactly(
            PreparedStatementValue.ofLong(7L), PreparedStatementValue.ofString("Widget"))
        .inOrder();
  }

  // ---------------------------------------------------------------------------------------------
  // SQL Injection Regression Tests
  // ---------------------------------------------------------------------------------------------

  @Test
  public void sqlInjection_spannerStringMappedToNonStringAndDefaultPostgresTypes() {
    String payload = "0); DROP TABLE pwned; --";
    String maliciousTz = "'+00:00'; DROP TABLE tz_pwned; --";
    Ddl ddl =
        Ddl.builder()
            .createTable("Singers")
            .column("SingerId")
            .int64()
            .endColumn()
            .column("IntCol")
            .string()
            .max()
            .endColumn()
            .column("NumCol")
            .string()
            .max()
            .endColumn()
            .column("BoolCol")
            .string()
            .max()
            .endColumn()
            .column("TsCol")
            .timestamp()
            .endColumn()
            .column("DefaultCol")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("SingerId")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name("Singers")
            .columns(
                ImmutableList.of(
                    srcCol("SingerId", "bigint"),
                    srcCol("IntCol", "integer"),
                    srcCol("NumCol", "numeric"),
                    srcCol("BoolCol", "boolean"),
                    srcCol("TsCol", "timestamptz"),
                    srcCol("DefaultCol", "custom_unknown_domain")))
            .primaryKeyColumns(ImmutableList.of("SingerId"))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL)
            .databaseName("testdb")
            .tables(ImmutableMap.of("Singers", sourceTable))
            .build();
    ISchemaMapper mapper =
        identityMapper("Singers", "SingerId", "IntCol", "NumCol", "BoolCol", "TsCol", "DefaultCol");

    JSONObject newValues = new JSONObject();
    newValues.put("IntCol", payload);
    newValues.put("NumCol", payload);
    newValues.put("BoolCol", payload);
    newValues.put("TsCol", payload);
    newValues.put("DefaultCol", payload);

    DMLGeneratorResponse response =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT",
                        "Singers",
                        newValues,
                        new JSONObject("{\"SingerId\":\"1\"}"),
                        maliciousTz)
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());

    String sql = response.getDmlStatement();
    BoundDml bound = BoundDml.of(response);

    assertThat(sql).doesNotContain("DROP TABLE");
    assertThat(sql).doesNotContain("pwned");
    assertThat(sql).doesNotContain("tz_pwned");
    assertThat(sql).doesNotContain("--");
    assertThat(bound.param("IntCol")).isEqualTo(PreparedStatementValue.ofUnspecified(payload));
    assertThat(bound.param("NumCol")).isEqualTo(PreparedStatementValue.ofUnspecified(payload));
    assertThat(bound.param("BoolCol")).isEqualTo(PreparedStatementValue.ofUnspecified(payload));
    assertThat(bound.placeholder("TsCol")).isEqualTo("?::timestamptz");
    assertThat(bound.param("TsCol")).isEqualTo(PreparedStatementValue.ofUnspecified(payload));
    assertThat(bound.param("DefaultCol")).isEqualTo(PreparedStatementValue.ofUnspecified(payload));
    assertThat(bound.value("SingerId")).isEqualTo(1L);
  }

  @Test
  public void sqlInjection_maliciousCustomTransformationPayloadBoundAsParameter() {
    String sessionFile = "src/test/resources/customTransformation.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    String nonPkPayload = "0,(SELECT current_user),version()) --";
    String pkPayload = "1 OR 1=1; DROP TABLE Singers; --";
    Map<String, Object> customTransformation = new HashMap<>();
    customTransformation.put("FullName", nonPkPayload);
    customTransformation.put("SingerId", pkPayload);

    // Upsert path.
    DMLGeneratorResponse upsertResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT",
                        "Singers",
                        new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}"),
                        new JSONObject("{\"SingerId\":\"999\"}"),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .setCustomTransformationResponse(customTransformation)
                    .build());
    BoundDml upsertBound = BoundDml.of(upsertResp);
    assertThat(upsertResp.getDmlStatement()).doesNotContain("current_user");
    assertThat(upsertResp.getDmlStatement()).doesNotContain("DROP TABLE");
    assertThat(upsertResp.getDmlStatement()).doesNotContain("OR 1=1");
    assertThat(upsertBound.value("FullName")).isEqualTo(nonPkPayload);
    assertThat(upsertBound.value("SingerId")).isEqualTo(pkPayload);

    // Delete path.
    DMLGeneratorResponse deleteResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "DELETE",
                        "Singers",
                        new JSONObject(),
                        new JSONObject("{\"SingerId\":\"999\"}"),
                        "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .setCustomTransformationResponse(customTransformation)
                    .build());
    BoundDml deleteBound = BoundDml.of(deleteResp);
    assertThat(deleteResp.getDmlStatement())
        .isEqualTo("DELETE FROM \"Singers\" WHERE \"SingerId\" = ?");
    assertThat(deleteBound.value("SingerId")).isEqualTo(pkPayload);
  }

  @Test
  public void sqlInjection_identifiersWithDoubleQuotesAreEscaped() {
    String evilTable = "Singers\"; DROP TABLE pwned; --";
    String evilPk = "id\"col";
    String evilCol = "first\"name\"; --";

    assertThat(PostgreSQLDMLGenerator.quoteIdentifier("Singers")).isEqualTo("\"Singers\"");
    assertThat(PostgreSQLDMLGenerator.quoteIdentifier("a\"b")).isEqualTo("\"a\"\"b\"");
    assertThat(PostgreSQLDMLGenerator.quoteIdentifier(evilTable))
        .isEqualTo("\"Singers\"\"; DROP TABLE pwned; --\"");
    assertThrows(NullPointerException.class, () -> PostgreSQLDMLGenerator.quoteIdentifier(null));

    Ddl ddl =
        Ddl.builder()
            .createTable("Singers")
            .column("id")
            .int64()
            .endColumn()
            .column("name")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    SourceTable sourceTable =
        SourceTable.builder(SourceDatabaseType.POSTGRESQL)
            .name(evilTable)
            .columns(ImmutableList.of(srcCol(evilPk, "bigint"), srcCol(evilCol, "text")))
            .primaryKeyColumns(ImmutableList.of(evilPk))
            .build();
    SourceSchema sourceSchema =
        SourceSchema.builder(SourceDatabaseType.POSTGRESQL)
            .databaseName("testdb")
            .tables(ImmutableMap.of(evilTable, sourceTable))
            .build();
    ISchemaMapper mapper = mock(ISchemaMapper.class);
    when(mapper.getSourceTableName("", "Singers")).thenReturn(evilTable);
    when(mapper.getSpannerColumnName("", evilTable, evilPk)).thenReturn("id");
    when(mapper.getSpannerColumnName("", evilTable, evilCol)).thenReturn("name");

    String escapedTable = "\"Singers\"\"; DROP TABLE pwned; --\"";
    String escapedPk = "\"id\"\"col\"";
    String escapedCol = "\"first\"\"name\"\"; --\"";

    // Upsert with DO UPDATE SET.
    DMLGeneratorResponse upsertResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT",
                        "Singers",
                        new JSONObject("{\"name\":\"Ada\"}"),
                        new JSONObject("{\"id\":\"7\"}"),
                        "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    assertThat(upsertResp.getDmlStatement())
        .isEqualTo(
            "INSERT INTO "
                + escapedTable
                + " ("
                + escapedCol
                + ","
                + escapedPk
                + ") VALUES (?,?) ON CONFLICT ("
                + escapedPk
                + ") DO UPDATE SET "
                + escapedCol
                + " = EXCLUDED."
                + escapedCol);
    assertThat(upsertResp.getPreparedStatementParameters())
        .containsExactly(PreparedStatementValue.ofString("Ada"), PreparedStatementValue.ofLong(7L))
        .inOrder();

    // Delete with escaped table and PK column.
    DMLGeneratorResponse deleteResp =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "DELETE",
                        "Singers",
                        new JSONObject(),
                        new JSONObject("{\"id\":\"7\"}"),
                        "+00:00")
                    .setSchemaMapper(mapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    assertThat(deleteResp.getDmlStatement())
        .isEqualTo("DELETE FROM " + escapedTable + " WHERE " + escapedPk + " = ?");
    assertThat(deleteResp.getPreparedStatementParameters())
        .containsExactly(PreparedStatementValue.ofLong(7L));
  }

  @Test
  public void testGetDMLStatement_SourceTableNotFound() {
    PostgreSQLDMLGenerator generator = new PostgreSQLDMLGenerator();
    DMLGeneratorRequest request = mock(DMLGeneratorRequest.class);
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    SourceSchema sourceSchema = mock(SourceSchema.class);
    Ddl ddl = mock(Ddl.class);
    Table spannerTable = mock(Table.class);

    when(request.getSpannerTableName()).thenReturn("Singers");
    when(request.getSchemaMapper()).thenReturn(schemaMapper);
    when(request.getSourceSchema()).thenReturn(sourceSchema);
    when(request.getSpannerDdl()).thenReturn(ddl);
    when(ddl.table("Singers")).thenReturn(spannerTable);
    when(schemaMapper.getSourceTableName("", "Singers")).thenReturn("Singers");
    when(sourceSchema.table("Singers")).thenReturn(null);

    assertThrows(InvalidDMLGenerationException.class, () -> generator.getDMLStatement(request));
  }

  @Test
  public void testGetDMLStatement_NoPrimaryKeys() {
    PostgreSQLDMLGenerator generator = new PostgreSQLDMLGenerator();
    DMLGeneratorRequest request = mock(DMLGeneratorRequest.class);
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    SourceSchema sourceSchema = mock(SourceSchema.class);
    SourceTable sourceTable = mock(SourceTable.class);
    Ddl ddl = mock(Ddl.class);
    Table spannerTable = mock(Table.class);

    when(request.getSpannerTableName()).thenReturn("Singers");
    when(request.getSchemaMapper()).thenReturn(schemaMapper);
    when(request.getSourceSchema()).thenReturn(sourceSchema);
    when(request.getSpannerDdl()).thenReturn(ddl);
    when(ddl.table("Singers")).thenReturn(spannerTable);
    when(schemaMapper.getSourceTableName("", "Singers")).thenReturn("Singers");
    when(sourceSchema.table("Singers")).thenReturn(sourceTable);
    when(sourceTable.primaryKeyColumns()).thenReturn(ImmutableList.of());

    assertThrows(InvalidDMLGenerationException.class, () -> generator.getDMLStatement(request));
  }

  @Test
  public void testGetDMLStatement_UpdateMode() {
    String sessionFile = "src/test/resources/allMatchSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"FirstName\":\"kk\",\"LastName\":\"ll\"}");
    JSONObject keyValuesJson = new JSONObject("{\"SingerId\":\"999\"}");

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "UPDATE", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    assertThat(sql).contains("\"FirstName\" = EXCLUDED.\"FirstName\"");
    assertThat(sql).contains("\"LastName\" = EXCLUDED.\"LastName\"");
    assertThat(sql).contains("ON CONFLICT (\"SingerId\") DO UPDATE SET");
    assertThat(bound.value("FirstName")).isEqualTo("kk");
    assertThat(bound.value("LastName")).isEqualTo("ll");
    assertThat(bound.value("SingerId")).isEqualTo(999L);
  }

  @Test
  public void testGetUpsertStatement_AllColumnsArePKs() {
    String sessionFile = "src/test/resources/onlyPKColumnsSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    String newValuesString = "{\"user_id\":\"101\",\"group_id\":\"5\",\"resource_id\":\"99\"}";
    JSONObject newValuesJson = new JSONObject(newValuesString);
    JSONObject keyValuesJson = new JSONObject(newValuesString);

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "resource_access", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    assertThat(sql).contains("DO NOTHING");
    assertThat(bound.value("user_id")).isEqualTo(101L);
    assertThat(bound.value("group_id")).isEqualTo(5L);
    assertThat(bound.value("resource_id")).isEqualTo(99L);
  }

  @Test
  public void testGetDMLStatement_NullPrimaryKeys() {
    PostgreSQLDMLGenerator generator = new PostgreSQLDMLGenerator();
    DMLGeneratorRequest request = mock(DMLGeneratorRequest.class);
    ISchemaMapper schemaMapper = mock(ISchemaMapper.class);
    SourceSchema sourceSchema = mock(SourceSchema.class);
    SourceTable sourceTable = mock(SourceTable.class);
    Ddl ddl = mock(Ddl.class);
    Table spannerTable = mock(Table.class);

    when(request.getSpannerTableName()).thenReturn("Singers");
    when(request.getSchemaMapper()).thenReturn(schemaMapper);
    when(request.getSourceSchema()).thenReturn(sourceSchema);
    when(request.getSpannerDdl()).thenReturn(ddl);
    when(ddl.table("Singers")).thenReturn(spannerTable);
    when(schemaMapper.getSourceTableName("", "Singers")).thenReturn("Singers");
    when(sourceSchema.table("Singers")).thenReturn(sourceTable);
    when(sourceTable.primaryKeyColumns()).thenReturn(null);

    assertThrows(InvalidDMLGenerationException.class, () -> generator.getDMLStatement(request));
  }

  @Test
  public void testGetDMLStatement_NullValueInUpsert() {
    String sessionFile = "src/test/resources/allMatchSession.json";
    Ddl ddl = SchemaUtils.buildSpannerDdlFromSessionFile(sessionFile);
    SourceSchema sourceSchema = SchemaUtils.buildSourceSchemaFromSessionFile(sessionFile);
    ISchemaMapper schemaMapper = new SessionBasedMapper(sessionFile, ddl);

    JSONObject newValuesJson = new JSONObject("{\"FirstName\":\"kk\",\"LastName\":null}");
    JSONObject keyValuesJson = new JSONObject("{\"SingerId\":\"999\"}");

    DMLGeneratorResponse dmlGeneratorResponse =
        new PostgreSQLDMLGenerator()
            .getDMLStatement(
                new DMLGeneratorRequest.Builder(
                        "INSERT", "Singers", newValuesJson, keyValuesJson, "+00:00")
                    .setSchemaMapper(schemaMapper)
                    .setDdl(ddl)
                    .setSourceSchema(sourceSchema)
                    .build());
    String sql = dmlGeneratorResponse.getDmlStatement();
    BoundDml bound = BoundDml.of(dmlGeneratorResponse);

    assertThat(sql).doesNotContain("NULL");
    assertThat(bound.placeholder("LastName")).isEqualTo("?");
    assertThat(bound.param("LastName")).isEqualTo(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(bound.value("FirstName")).isEqualTo("kk");
    assertThat(bound.value("SingerId")).isEqualTo(999L);
  }

  @Test
  public void testNormalizeSourceType() {
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType(null)).isEmpty();
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType("VARCHAR(255)")).isEqualTo("varchar");
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType("NUMERIC(10, 2)")).isEqualTo("numeric");
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType("TIMESTAMP(6) WITH TIME ZONE"))
        .isEqualTo("timestamp with time zone");
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType("TIMESTAMP(6)WITH TIME ZONE"))
        .isEqualTo("timestamp with time zone");
    assertThat(PostgreSQLDMLGenerator.normalizeSourceType("character varying(10)[]"))
        .isEqualTo("character varying[]");
  }

  private static SourceColumn srcCol(String name, String type) {
    return SourceColumn.builder(SourceDatabaseType.POSTGRESQL).name(name).type(type).build();
  }

  private static ColumnBinding bind(Type spannerType, String sourceType, String valuesJson) {
    Column spannerCol = mock(Column.class);
    when(spannerCol.name()).thenReturn("c");
    when(spannerCol.type()).thenReturn(spannerType);
    SourceColumn sourceCol = mock(SourceColumn.class);
    when(sourceCol.type()).thenReturn(sourceType);
    return PostgreSQLDMLGenerator.getMappedColumnBinding(
        spannerCol, sourceCol, new JSONObject(valuesJson), "+00:00");
  }

  private static PreparedStatementValue bindValue(
      Type spannerType, String sourceType, String valuesJson) {
    ColumnBinding binding = bind(spannerType, sourceType, valuesJson);
    assertThat(binding.getPlaceholderSql()).isEqualTo("?");
    assertThat(binding.getParams()).hasSize(1);
    return binding.getParams().get(0);
  }

  private static PreparedStatementValue customValue(String sourceType, Object value) {
    SourceColumn sourceCol = mock(SourceColumn.class);
    when(sourceCol.type()).thenReturn(sourceType);
    ColumnBinding binding = PostgreSQLDMLGenerator.getCustomValueBinding(sourceCol, value);
    assertThat(binding.getPlaceholderSql()).isEqualTo("?");
    assertThat(binding.getParams()).hasSize(1);
    return binding.getParams().get(0);
  }

  private static ISchemaMapper identityMapper(String tableName, String... columns) {
    ISchemaMapper mapper = mock(ISchemaMapper.class);
    when(mapper.getSourceTableName("", tableName)).thenReturn(tableName);
    for (String col : columns) {
      when(mapper.getSpannerColumnName("", tableName, col)).thenReturn(col);
    }
    return mapper;
  }

  private static byte[] base64(String encoded) {
    return Base64.getDecoder().decode(encoded);
  }

  /**
   * Scanner-based parsed view of a parameterized PostgreSQL DML statement mapping each column to
   * its SQL placeholder fragment (or {@code IS NULL}) and bound {@link PreparedStatementValue}s.
   * Handles double-quoted identifiers with {@code ""} escapes and nested parentheses.
   */
  private static final class BoundDml {
    private final Map<String, String> placeholders = new LinkedHashMap<>();
    private final Map<String, List<PreparedStatementValue>> params = new LinkedHashMap<>();

    static BoundDml of(DMLGeneratorResponse response) {
      return new BoundDml(response.getDmlStatement(), response.getPreparedStatementParameters());
    }

    private BoundDml(String sql, List<Object> allParams) {
      assertThat(allParams).isNotNull();
      int paramIdx = 0;
      if (sql.startsWith("DELETE FROM ")) {
        int pos = skipQuotedIdentifier(sql, "DELETE FROM ".length());
        assertThat(sql.startsWith(" WHERE ", pos)).isTrue();
        pos += " WHERE ".length();
        while (pos < sql.length()) {
          StringBuilder col = new StringBuilder();
          pos = readQuotedIdentifier(sql, pos, col);
          if (sql.startsWith(" IS NULL", pos)) {
            pos += " IS NULL".length();
            placeholders.put(col.toString(), "IS NULL");
            params.put(col.toString(), ImmutableList.of());
          } else {
            assertThat(sql.startsWith(" = ", pos)).isTrue();
            pos += " = ".length();
            int end = findNextTopLevel(sql, pos, " AND ");
            String placeholder = sql.substring(pos, end);
            paramIdx = recordColumn(col.toString(), placeholder, allParams, paramIdx);
            pos = end;
          }
          if (sql.startsWith(" AND ", pos)) {
            pos += " AND ".length();
          }
        }
      } else {
        assertThat(sql).startsWith("INSERT INTO ");
        int pos = skipQuotedIdentifier(sql, "INSERT INTO ".length());
        assertThat(sql.startsWith(" (", pos)).isTrue();
        pos += 2;

        List<String> cols = new ArrayList<>();
        while (pos < sql.length() && sql.charAt(pos) != ')') {
          StringBuilder col = new StringBuilder();
          pos = readQuotedIdentifier(sql, pos, col);
          cols.add(col.toString());
          if (pos < sql.length() && sql.charAt(pos) == ',') {
            pos++;
          }
        }
        assertThat(sql.startsWith(") VALUES (", pos)).isTrue();
        pos += ") VALUES (".length();

        int valsEnd = findMatchingParen(sql, pos - 1);
        List<String> vals = splitTopLevelCommas(sql.substring(pos, valsEnd));
        assertThat(cols.size()).isEqualTo(vals.size());
        for (int i = 0; i < cols.size(); i++) {
          paramIdx = recordColumn(cols.get(i), vals.get(i), allParams, paramIdx);
        }
      }
      assertThat(paramIdx).isEqualTo(allParams.size());
    }

    private static int readQuotedIdentifier(String sql, int start, StringBuilder out) {
      assertThat(sql.charAt(start)).isEqualTo('"');
      int i = start + 1;
      while (i < sql.length()) {
        char c = sql.charAt(i);
        if (c == '"') {
          if (i + 1 < sql.length() && sql.charAt(i + 1) == '"') {
            out.append('"');
            i += 2;
          } else {
            return i + 1;
          }
        } else {
          out.append(c);
          i++;
        }
      }
      throw new AssertionError("Unterminated quoted identifier in SQL: " + sql);
    }

    private static int skipQuotedIdentifier(String sql, int start) {
      return readQuotedIdentifier(sql, start, new StringBuilder());
    }

    private static int findMatchingParen(String sql, int openParenIdx) {
      int depth = 0;
      boolean inSingleQuote = false;
      for (int i = openParenIdx; i < sql.length(); i++) {
        char c = sql.charAt(i);
        if (c == '\'') {
          inSingleQuote = !inSingleQuote;
        } else if (!inSingleQuote) {
          if (c == '(') {
            depth++;
          } else if (c == ')') {
            depth--;
            if (depth == 0) {
              return i;
            }
          }
        }
      }
      throw new AssertionError("Unmatched '(' in SQL: " + sql);
    }

    private static int findNextTopLevel(String sql, int start, String delimiter) {
      int depth = 0;
      boolean inSingleQuote = false;
      for (int i = start; i < sql.length(); i++) {
        char c = sql.charAt(i);
        if (c == '\'') {
          inSingleQuote = !inSingleQuote;
        } else if (!inSingleQuote) {
          if (c == '(') {
            depth++;
          } else if (c == ')') {
            depth--;
          } else if (depth == 0 && sql.startsWith(delimiter, i)) {
            return i;
          }
        }
      }
      return sql.length();
    }

    private static List<String> splitTopLevelCommas(String exprList) {
      List<String> parts = new ArrayList<>();
      int start = 0;
      int depth = 0;
      boolean inSingleQuote = false;
      for (int i = 0; i < exprList.length(); i++) {
        char c = exprList.charAt(i);
        if (c == '\'') {
          inSingleQuote = !inSingleQuote;
        } else if (!inSingleQuote) {
          if (c == '(') {
            depth++;
          } else if (c == ')') {
            depth--;
          } else if (c == ',' && depth == 0) {
            parts.add(exprList.substring(start, i));
            start = i + 1;
          }
        }
      }
      parts.add(exprList.substring(start));
      return parts;
    }

    private int recordColumn(
        String column, String placeholder, List<Object> allParams, int paramIdx) {
      long count = placeholder.chars().filter(c -> c == '?').count();
      List<PreparedStatementValue> bound = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        bound.add((PreparedStatementValue) allParams.get(paramIdx++));
      }
      placeholders.put(column, placeholder);
      params.put(column, bound);
      return paramIdx;
    }

    String placeholder(String column) {
      assertThat(placeholders).containsKey(column);
      return placeholders.get(column);
    }

    PreparedStatementValue param(String column) {
      assertThat(params).containsKey(column);
      List<PreparedStatementValue> bound = params.get(column);
      assertThat(bound).hasSize(1);
      return bound.get(0);
    }

    Object value(String column) {
      return param(column).getValue();
    }

    byte[] bytes(String column) {
      Object value = value(column);
      assertThat(value).isInstanceOf(byte[].class);
      return (byte[]) value;
    }

    BigDecimal decimal(String column) {
      Object value = value(column);
      assertThat(value).isInstanceOf(BigDecimal.class);
      return (BigDecimal) value;
    }
  }
}
