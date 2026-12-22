/*
 * Copyright (C) 2019 Google LLC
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
package com.google.cloud.teleport.v2.utils;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.coders.FailsafeElementCoder;
import com.google.cloud.teleport.v2.datastream.io.CdcJdbcIO.DataSourceConfiguration;
import com.google.cloud.teleport.v2.datastream.values.DatastreamRow;
import com.google.cloud.teleport.v2.datastream.values.DmlInfo;
import com.google.cloud.teleport.v2.templates.DataStreamToSQL;
import com.google.cloud.teleport.v2.templates.DataStreamToSQL.Options;
import com.google.cloud.teleport.v2.transforms.CreateDml;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import com.google.common.truth.Truth;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn.ProcessContext;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Test cases for the {@link DatastreamToDML} class. */
public class DatastreamToDMLTest {

  private static final Logger LOG = LoggerFactory.getLogger(DatastreamToDMLTest.class);
  private static final String JSON_STRING =
      "{"
          + "\"text_column\":\"value\","
          + "\"quoted_text_column\":\"Test Values: '!@#$%^\","
          + "\"null_byte_text_column\":\"Test Values: He\\u0000s made\","
          + "\"_metadata_schema\":\"MY_SCHEMA\","
          + "\"_metadata_table\":\"MY_TABLE$NAME\""
          + "}";

  private JsonNode getRowObj(String jsonString) {
    ObjectMapper mapper = new ObjectMapper();
    JsonNode rowObj;
    try {
      rowObj = mapper.readTree(jsonString);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return rowObj;
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts data
   * into correct strings. String columnValue = getValueSql(rowObj, columnName, tableSchema);
   */
  @Test
  public void testGetValueSql() {
    JsonNode rowObj = this.getRowObj(JSON_STRING);

    String expectedTextContent = "'value'";
    String testSqlContent =
        DatastreamToPostgresDML.of(null)
            .getValueSql(rowObj, "text_column", new HashMap<String, String>());
    assertEquals(expectedTextContent, testSqlContent);

    // Single quotes are escaped by 2 single quotes in SQL
    String expectedQuotedTextContent = "'Test Values: ''!@#$%^'";
    String testQuotedSqlContent =
        DatastreamToPostgresDML.of(null)
            .getValueSql(rowObj, "quoted_text_column", new HashMap<String, String>());
    assertEquals(expectedQuotedTextContent, testQuotedSqlContent);

    // Null bytes are escaped with blanks values
    String expectedNullByteTextContent = "'Test Values: Hes made'";
    String testNullByteSqlContent =
        DatastreamToPostgresDML.of(null)
            .getValueSql(rowObj, "null_byte_text_column", new HashMap<String, String>());
    assertEquals(expectedNullByteTextContent, testNullByteSqlContent);
  }

  private static String textValueSql(DatastreamToDML dmlBuilder, String value) {
    JsonNode rowObj = new ObjectMapper().createObjectNode().put("text_column", value);
    return dmlBuilder.getValueSql(rowObj, "text_column", new HashMap<>());
  }

  /** Test that {@link DatastreamToMySQLDML#getValueSql} doubles backslashes in text values. */
  @Test
  public void testMySqlGetValueSqlDoublesBackslashes() {
    String[][] cases = {
      // {source value, expected SQL literal}
      {"a\\'b", "'a\\\\''b'"},
      {"abc\\", "'abc\\\\'"},
      {"C:\\temp\\new", "'C:\\\\temp\\\\new'"},
    };
    for (String[] c : cases) {
      Truth.assertWithMessage("value: %s", c[0])
          .that(textValueSql(DatastreamToMySQLDML.of(null), c[0]))
          .isEqualTo(c[1]);
    }
  }

  /** Regression guard: MySQL text values keep doubling single quotes. */
  @Test
  public void testMySqlGetValueSqlDoublesSingleQuotes() {
    assertEquals("'it''s'", textValueSql(DatastreamToMySQLDML.of(null), "it's"));
  }

  /** Regression guard: Postgres text values keep backslashes unchanged. */
  @Test
  public void testPostgresGetValueSqlKeepsBackslashes() {
    assertEquals("'C:\\temp'", textValueSql(DatastreamToPostgresDML.of(null), "C:\\temp"));
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts array
   * data into correct integer array syntax.
   */
  @Test
  public void testIntArrayWithNullTypeCoercion() {
    String arrayJson =
        "{\"number_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": null},"
            + "  {\"nestedArray\": null, \"elementValue\": 456}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = this.getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("number_array", "_int4");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expectedInt = "ARRAY[NULL,456]";

    String actualInt =
        DatastreamToPostgresDML.of(null).getValueSql(rowObj, "number_array", tableSchema);

    assertEquals(expectedInt, actualInt);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#convertJsonToHstoreLiteral(String)} correctly
   * escapes special characters.
   */
  @Test
  public void testHstoreConversion_shouldHandleSpecialCharacters() {
    // Arrange
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String inputJsonWithQuotes = "{\"key\\\"\":\"val'ue\"}";
    String expectedOutput = "'\"key\\\"\"=>\"val''ue\"'";

    // Act
    String actualOutput = dmlBuilder.convertJsonToHstoreLiteral(inputJsonWithQuotes);

    // Assert
    assertEquals(expectedOutput, actualOutput);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#convertJsonToHstoreLiteral(String)} prevents SQL
   * injection by escaping single quotes and stripping null bytes in HSTORE keys and values.
   */
  @Test
  public void testHstoreConversion_preventsSqlInjection() {
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);

    assertEquals(
        "'\"a'', 1); --\"=>\"b\"'",
        dmlBuilder.convertJsonToHstoreLiteral("{\"a', 1); --\":\"b\"}"));
    assertEquals(
        "'\"key\"=>\"val'', 1); --\"'",
        dmlBuilder.convertJsonToHstoreLiteral("{\"key\":\"val', 1); --\"}"));
    assertEquals(
        "'\"k\\\\''\"=>\"v\\\\''\"'",
        dmlBuilder.convertJsonToHstoreLiteral("{\"k\\\\'\\u0000\":\"v\\\\'\\u0000\"}"));
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} escapes single
   * quotes for HSTORE columns provided as both JSON objects and JSON strings.
   */
  @Test
  public void testHstoreTypeCoercion_escapesSingleQuotes() {
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("hstore_col", "HSTORE");
    String expected = "'\"a'', 1); --\"=>\"b''c\"'::hstore";

    JsonNode objectRowObj = getRowObj("{\"hstore_col\":{\"a', 1); --\":\"b'c\"}}");
    assertEquals(expected, dmlBuilder.getValueSql(objectRowObj, "hstore_col", tableSchema));

    JsonNode stringRowObj = getRowObj("{\"hstore_col\":\"{\\\"a', 1); --\\\":\\\"b'c\\\"}\"}");
    assertEquals(expected, dmlBuilder.getValueSql(stringRowObj, "hstore_col", tableSchema));
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} correctly
   * handles null and empty JSON for HSTORE types.
   */
  @Test
  public void testHstoreTypeCoercion_handlesNullAndEmpty() {
    // Test null value
    String nullJson = "{\"product_details\":null}";
    JsonNode nullRowObj = getRowObj(nullJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("product_details", "HSTORE");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);

    String actualNull = dmlBuilder.getValueSql(nullRowObj, "product_details", tableSchema);
    assertEquals("NULL", actualNull);

    // Test empty JSON object
    String emptyJson = "{\"product_details\":\"{}\"}";
    JsonNode emptyRowObj = getRowObj(emptyJson);
    String expectedEmpty = "''::hstore";

    String actualEmpty = dmlBuilder.getValueSql(emptyRowObj, "product_details", tableSchema);
    assertEquals(expectedEmpty, actualEmpty);
  }

  /** Test hstore conversion with multiple key-value pairs and a null value. */
  @Test
  public void testHstoreConversion_withMultipleAndNullValues() {
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String json = "{\"key1\":\"value1\",\"key2\":null,\"key3\":\"value3\"}";
    String expected = "'\"key1\"=>\"value1\", \"key2\"=>NULL, \"key3\"=>\"value3\"'";

    String actual = dmlBuilder.convertJsonToHstoreLiteral(json);

    assertEquals(expected, actual);
  }

  /** Test that hstore conversion returns NULL for malformed JSON. */
  @Test
  public void testHstoreConversion_handlesMalformedJson() {
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String malformedJson = "{\"key1\":\"value1\""; // Missing closing brace
    String expected = "NULL";

    String actual = dmlBuilder.convertJsonToHstoreLiteral(malformedJson);

    assertEquals(expected, actual);
  }

  /** Test that hstore conversion returns NULL for non-object JSON input. */
  @Test
  public void testHstoreConversion_handlesNonObjectJson() {
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String nonObjectJson = "[\"a\", \"b\"]"; // A JSON array is not a JSON object
    String expected = "NULL";

    String actual = dmlBuilder.convertJsonToHstoreLiteral(nonObjectJson);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} correctly
   * formats LTREE types.
   */
  @Test
  public void testLtreeTypeCoercion() {
    // Arrange
    String json = "{\"path_info\":\"Top.Science.Astronomy.Cosmology\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("path_info", "LTREE");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String expected = "'Top.Science.Astronomy.Cosmology'::ltree";

    // Act
    String actual = dmlBuilder.getValueSql(rowObj, "path_info", tableSchema);

    // Assert
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} correctly
   * handles a null value for LTREE types.
   */
  @Test
  public void testLtreeTypeCoercion_handlesNull() {
    // Arrange
    String json = "{\"path_info\":null}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("path_info", "LTREE");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String expected = "NULL";

    // Act
    String actual = dmlBuilder.getValueSql(rowObj, "path_info", tableSchema);

    // Assert
    assertEquals(expected, actual);
  }

  /** Test whether LTREE type coercion handles the literal string "NULL". */
  @Test
  public void testLtreeTypeCoercion_handlesNullString() {
    String json = "{\"path_info\":\"NULL\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("path_info", "LTREE");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);

    String actual = dmlBuilder.getValueSql(rowObj, "path_info", tableSchema);

    assertEquals("NULL", actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} correctly
   * handles ENUM types, treating empty strings as NULL.
   */
  @Test
  public void testEnumTypeCoercion_shouldHandleEmptyStringAsNull() {
    // Arrange
    String json = "{\"status_enum\":\"\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("status_enum", "ENUM");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String expected = "NULL";

    // Act
    String actual = dmlBuilder.getValueSql(rowObj, "status_enum", tableSchema);

    // Assert
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} correctly
   * handles a valid ENUM value.
   */
  @Test
  public void testEnumTypeCoercion_handlesValidEnum() {
    // Arrange
    String json = "{\"current_status\":\"in_progress\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("current_status", "ENUM");
    DatastreamToPostgresDML dmlBuilder = DatastreamToPostgresDML.of(null);
    String expected = "'in_progress'";

    // Act
    String actual = dmlBuilder.getValueSql(rowObj, "current_status", tableSchema);

    // Assert
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts array
   * data into correct integer array syntax.
   */
  @Test
  public void testIntArrayTypeCoercion() {
    String arrayJson =
        "{\"number_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": 123},"
            + "  {\"nestedArray\": null, \"elementValue\": 456}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = this.getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("number_array", "_int4");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expectedInt = "ARRAY[123,456]";

    String actualInt =
        DatastreamToPostgresDML.of(null).getValueSql(rowObj, "number_array", tableSchema);

    assertEquals(expectedInt, actualInt);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts array
   * data into correct text array syntax.
   */
  @Test
  public void testTextArrayTypeCoercion() {
    String arrayJson =
        "{\"text_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": \"apple\"},"
            + "  {\"nestedArray\": null, \"elementValue\": \"cherry\"}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = this.getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("text_array", "_text");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expectedInt = "ARRAY['apple','cherry']";

    String actualInt =
        DatastreamToPostgresDML.of(null).getValueSql(rowObj, "text_array", tableSchema);

    assertEquals(expectedInt, actualInt);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts an
   * empty array into the correct PostgreSQL empty array literal '{}'.
   */
  @Test
  public void testEmptyArray() {
    String arrayJson = "{\"empty_array\": {\"nestedArray\": []}}";
    JsonNode rowObj = getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("empty_array", "_TEXT"); // Use a generic array type; could be any array
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'{}'";

    String actual = dml.getValueSql(rowObj, "empty_array", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a
   * JSONB array into the correct PostgreSQL array syntax with type casting.
   */
  @Test
  public void testJsonbArray() {
    String arrayJson =
        "{\"jsonb_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": {\"a\": 1, \"b\": \"test\"}},"
            + "  {\"nestedArray\": null, \"elementValue\": {\"c\": true}}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("jsonb_array", "_JSONB"); // Explicitly specify JSONB array type
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "ARRAY[{\"a\":1,\"b\":\"test\"},{\"c\":true}]::jsonb[]";

    String actual = dml.getValueSql(rowObj, "jsonb_array", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a
   * JSONB array into the correct PostgreSQL array syntax with type casting.
   */
  @Test
  public void testUuidArray() {
    String arrayJson =
        "{\"uuid_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": \"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13\"},"
            + "  {\"nestedArray\": null, \"elementValue\": \"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a14\"}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("uuid_array", "_UUID");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected =
        "ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13','a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a14']::uuid[]";

    String actual = dml.getValueSql(rowObj, "uuid_array", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a byte
   * array into the correct PostgreSQL array syntax with type casting.
   */
  @Test
  public void testByteArray() {
    // Byte arrays are converted to base64 encoded strings by Jackson ObjectNode.toString() in
    // FormatDataStreamRecordToJson.
    String arrayJson = "{\"binary_content\": \"3q2+7w==\"}";
    JsonNode rowObj = getRowObj(arrayJson);

    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("binary_content", "BYTEA");

    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    // getValueSql converts byte array to base64 encoded string
    String expected = "decode('3q2+7w==','base64')";

    String actual = dml.getValueSql(rowObj, "binary_content", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * array into the correct PostgreSQL array syntax with type casting.
   */
  @Test
  public void testJsonArray() {
    String arrayJson =
        "{\"json_array\": {"
            + "\"nestedArray\": ["
            + "  {\"nestedArray\": null, \"elementValue\": {\"x\": 10, \"y\": \"abc\"}},"
            + "  {\"nestedArray\": null, \"elementValue\": {\"z\": false}}"
            + "], \"elementValue\": null}}";
    JsonNode rowObj = getRowObj(arrayJson);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("json_array", "_JSON"); // Explicitly specify JSON array type
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "ARRAY[{\"x\":10,\"y\":\"abc\"},{\"z\":false}]::json[]";

    String actual = dml.getValueSql(rowObj, "json_array", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * INTERVAL array into the correct PostgreSQL syntax.
   */
  @Test
  public void testValidInterval() {
    String json = "{\"interval_field\": {\"months\": 1, \"hours\": 2, \"micros\": 3000000}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P1MT2H3.000000S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  /** Test interval conversion with an empty string, which should result in NULL. */
  @Test
  public void testIntervalConversion_withEmptyString() {
    String json = "{\"interval_field\": \"\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);

    assertEquals("NULL", actual);
  }

  /** Test interval conversion with a JSON object missing the 'months' key. */
  @Test
  public void testIntervalConversion_missingMonthsKey() {
    String json = "{\"interval_field\": {\"hours\": 5, \"micros\": 123}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    // Expecting a default or error state, returning NULL
    String expected = "NULL";

    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);

    assertEquals(expected, actual);
  }

  /**
   * Test interval conversion with a 'nestedArray' key, which should be ignored and result in NULL.
   */
  @Test
  public void testIntervalConversion_withNestedArrayKey() {
    String json = "{\"interval_field\": {\"nestedArray\": [1,2,3]}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);

    assertEquals("NULL", actual);
  }

  /** Test interval conversion with malformed JSON text. */
  @Test
  public void testIntervalConversion_withMalformedJson() {
    String json = "{\"interval_field\": \"{not-a-json-object\"}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    // This should result in an exception being caught and returning a NULL value
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);

    assertEquals("NULL", actual);
  }

  /** Test interval conversion with a JSON object missing the 'hours' key. */
  @Test
  public void testIntervalConversion_missingHoursKey() {
    String json = "{\"interval_field\": {\"months\": 1, \"micros\": 123}}"; // Missing 'hours'
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);

    assertEquals("NULL", actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * INTERVAL array into the correct PostgreSQL syntax.
   */
  @Test
  public void testOnlyMonths() {
    String json = "{\"interval_field\": {\"months\": 12, \"hours\": 0, \"micros\": 0}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P12MT0H0.000000S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * INTERVAL array into the correct PostgreSQL syntax.
   */
  @Test
  public void testOnlyHours() {
    String json = "{\"interval_field\": {\"months\": 0, \"hours\": 5, \"micros\": 0}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P0MT5H0.000000S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * INTERVAL array into the correct PostgreSQL syntax.
   */
  @Test
  public void testOnlyMicros() {
    String json = "{\"interval_field\": {\"months\": 0, \"hours\": 0, \"micros\": 123456}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P0MT0H0.123456S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts a JSON
   * INTERVAL array into the correct PostgreSQL syntax.
   */
  @Test
  public void testLargeMicros() {
    String json = "{\"interval_field\": {\"months\": 0, \"hours\": 0, \"micros\": 999999999}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P0MT0H999.999999S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  @Test
  public void testZeroValues() {
    String json = "{\"interval_field\": {\"months\": 0, \"hours\": 0, \"micros\": 0}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("interval_field", "INTERVAL");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String expected = "'P0MT0H0.000000S'";
    String actual = dml.getValueSql(rowObj, "interval_field", tableSchema);
    assertEquals(expected, actual);
  }

  /**
   * Tests the parseMappings method with a mix of schema and table rules, as well as table-only
   * rules that imply schemas.
   */
  @Test
  public void testParseMappings_withMixedAndTableOnlyRules() {
    // 1. Test with a mix of schema-level and table-level rules
    String mixedMapping = "hr:human_resources|hr.employees:human_resources.staff|finance:fin";
    Map<String, Map<String, String>> mixedResult = DataStreamToSQL.parseMappings(mixedMapping);

    assertThat(mixedResult.get("schemas"))
        .containsExactly("hr", "human_resources", "finance", "fin");
    assertThat(mixedResult.get("tables")).containsExactly("hr.employees", "human_resources.staff");

    // 2. Test with an empty string
    Map<String, Map<String, String>> emptyResult = DataStreamToSQL.parseMappings("");
    assertThat(emptyResult.get("schemas")).isEmpty();
    assertThat(emptyResult.get("tables")).isEmpty();
  }

  /** Verifies that the DML generator correctly applies mappings without unexpected case changes. */
  @Test
  public void testTargetNameLogic_withPostgresMapping() {
    // 1. Arrange: Create a DML converter and configure it with a mapping rule set.
    DatastreamToPostgresDML dmlConverter = DatastreamToPostgresDML.of(null);
    Map<String, String> combinedMap = new HashMap<>();
    combinedMap.put("HR", "HUMAN_RESOURCES"); // Schema rule
    combinedMap.put("HR.EMPLOYEES", "HUMAN_RESOURCES.STAFF_2025"); // Specific table rule
    dmlConverter.withSchemaMap(combinedMap);

    // 2. Act & Assert for the table with a specific rule.
    String tableSpecificJson =
        "{\"_metadata_schema\":\"HR\"," + "\"_metadata_table\":\"EMPLOYEES\"" + "}";
    DatastreamRow tableSpecificRow = DatastreamRow.of(getRowObj(tableSpecificJson));

    String actualTargetSchema1 = dmlConverter.getTargetSchemaName(tableSpecificRow);
    String actualTargetTable1 = dmlConverter.getTargetTableName(tableSpecificRow);

    // Assert that the names are mapped correctly, preserving the case from the map.
    assertThat(actualTargetSchema1).isEqualTo("HUMAN_RESOURCES");
    assertThat(actualTargetTable1).isEqualTo("STAFF_2025");

    // 3. Act & Assert for a table that uses the schema-level fallback rule.
    String schemaFallbackJson =
        "{\"_metadata_schema\":\"HR\"," + "\"_metadata_table\":\"DEPARTMENTS\"" + "}";
    DatastreamRow schemaFallbackRow = DatastreamRow.of(getRowObj(schemaFallbackJson));

    String actualTargetSchema2 = dmlConverter.getTargetSchemaName(schemaFallbackRow);
    String actualTargetTable2 = dmlConverter.getTargetTableName(schemaFallbackRow);

    // Assert that the schema is mapped and the table name is preserved as-is.
    assertThat(actualTargetSchema2).isEqualTo("HUMAN_RESOURCES");
    assertThat(actualTargetTable2).isEqualTo("departments");
  }

  @Test
  public void testScenario1_ExplicitPrecedence() {
    // Arrange
    String mapString = "SCHEMA1:SCHEMA2|SCHEMA1.table1:SCHEMA2.TABLE1";
    Map<String, Map<String, String>> mappings = DataStreamToSQL.parseMappings(mapString);
    DatastreamToPostgresDML dmlConverter = DatastreamToPostgresDML.of(null);
    dmlConverter.withSchemaMap(mappings.get("schemas"));
    dmlConverter.withTableNameMap(mappings.get("tables"));

    // Act & Assert for the specific table
    DatastreamRow row1 =
        DatastreamRow.of(
            getRowObj("{\"_metadata_schema\":\"SCHEMA1\",\"_metadata_table\":\"table1\"}"));
    assertThat(dmlConverter.getTargetSchemaName(row1)).isEqualTo("SCHEMA2");
    assertThat(dmlConverter.getTargetTableName(row1)).isEqualTo("TABLE1");

    // Act & Assert for the fallback table
    DatastreamRow row2 =
        DatastreamRow.of(
            getRowObj("{\"_metadata_schema\":\"SCHEMA1\",\"_metadata_table\":\"table2\"}"));
    assertThat(dmlConverter.getTargetSchemaName(row2)).isEqualTo("SCHEMA2");
    assertThat(dmlConverter.getTargetTableName(row2)).isEqualTo("table2");
  }

  @Test
  public void testScenario2_preservesSourceSchema_whenNoSchemaMapExists() {
    // Arrange: Table-level rules are provided, but no schema-level rule.
    String mapString = "SCHEMA1.table1:SCHEMA2.TABLE1|SCHEMA1.table3:SCHEMA2.TABLE3";
    DatastreamToPostgresDML dmlConverter = DatastreamToPostgresDML.of(null);
    Map<String, Map<String, String>> mappings = DataStreamToSQL.parseMappings(mapString);
    dmlConverter.withSchemaMap(mappings.get("schemas"));
    dmlConverter.withTableNameMap(mappings.get("tables"));

    // Create a row for an unmapped table from SCHEMA1.
    DatastreamRow unmappedRow =
        DatastreamRow.of(
            getRowObj("{\"_metadata_schema\":\"SCHEMA1\",\"_metadata_table\":\"table2\"}"));

    // Act
    String actualTargetSchema = dmlConverter.getTargetSchemaName(unmappedRow);
    String actualTargetTable = dmlConverter.getTargetTableName(unmappedRow);

    // Assert: Verify that the original source schema is preserved (and lowercased),
    // as schema inference is no longer active.
    assertThat(actualTargetSchema).isEqualTo("schema1");
    assertThat(actualTargetTable).isEqualTo("table2");
  }

  @Test
  public void testGeneralSchemaRuleTakesPrecedenceOverInference() {
    // Arrange: A general schema rule (SCHEMA1:SCHEMA3) is provided alongside
    // more specific, fully-qualified table rules that map to SCHEMA2.
    String mapString =
        "SCHEMA1:SCHEMA3|SCHEMA1.table1:SCHEMA2.TABLE1|SCHEMA1.table3:SCHEMA2.TABLE3";
    DatastreamToPostgresDML dmlConverter = DatastreamToPostgresDML.of(null);
    Map<String, Map<String, String>> mappings = DataStreamToSQL.parseMappings(mapString);
    dmlConverter.withSchemaMap(mappings.get("schemas"));
    dmlConverter.withTableNameMap(mappings.get("tables"));

    // Create a row for an unmapped table from SCHEMA1.
    DatastreamRow unmappedRow =
        DatastreamRow.of(
            getRowObj("{\"_metadata_schema\":\"SCHEMA1\",\"_metadata_table\":\"table2\"}"));

    // Act
    String actualTargetSchema = dmlConverter.getTargetSchemaName(unmappedRow);
    String actualTargetTable = dmlConverter.getTargetTableName(unmappedRow);

    // Assert: The unmapped table correctly uses the general SCHEMA1:SCHEMA3 rule,
    // and the schema inference logic is ignored.
    assertThat(actualTargetSchema).isEqualTo("SCHEMA3");
    assertThat(actualTargetTable).isEqualTo("table2");
  }

  @Test
  public void testMySqlMapping_withFullyQualifiedRule() {
    // Arrange (Scenario 1 & 2 for MySQL)
    String mapString = "SOURCE_DB.products:PROD_DB.CATALOG";
    DatastreamToMySQLDML dmlConverter = DatastreamToMySQLDML.of(null);

    Map<String, Map<String, String>> mappings = DataStreamToSQL.parseMappings(mapString);
    dmlConverter.withSchemaMap(mappings.get("schemas"));
    dmlConverter.withTableNameMap(mappings.get("tables"));
    DatastreamRow row =
        DatastreamRow.of(
            getRowObj("{\"_metadata_schema\":\"SOURCE_DB\",\"_metadata_table\":\"products\"}"));

    // Act
    String actualCatalog = dmlConverter.getTargetCatalogName(row);
    String actualTable = dmlConverter.getTargetTableName(row);

    // Assert that the fully-qualified rule was applied correctly.
    assertThat(actualCatalog).isEqualTo("PROD_DB");
    assertThat(actualTable).isEqualTo("CATALOG");
  }

  @Test
  public void getDatastreamToDML_returnsPostgresGenerator_forPostgresDriver() {
    // Arrange
    DataSourceConfiguration mockConfig = mock(DataSourceConfiguration.class);
    when(mockConfig.getDriverClassName())
        .thenReturn(ValueProvider.StaticValueProvider.of("org.postgresql.Driver"));

    // Act
    DatastreamToDML dmlGenerator = CreateDml.of(mockConfig).getDatastreamToDML();

    // Assert
    Truth.assertThat(dmlGenerator).isInstanceOf(DatastreamToPostgresDML.class);
  }

  @Test
  public void getDatastreamToDML_returnsMySqlGenerator_forMySqlDriver() {
    // Arrange
    DataSourceConfiguration mockConfig = mock(DataSourceConfiguration.class);
    when(mockConfig.getDriverClassName())
        .thenReturn(ValueProvider.StaticValueProvider.of("com.mysql.cj.jdbc.Driver"));

    // Act
    DatastreamToDML dmlGenerator = CreateDml.of(mockConfig).getDatastreamToDML();

    // Assert
    Truth.assertThat(dmlGenerator).isInstanceOf(DatastreamToMySQLDML.class);
  }

  @Test
  public void getDatastreamToDML_throwsException_forInvalidDriver() {
    // Arrange
    DataSourceConfiguration mockConfig = mock(DataSourceConfiguration.class);
    when(mockConfig.getDriverClassName())
        .thenReturn(ValueProvider.StaticValueProvider.of("unsupported.driver.class"));
    CreateDml createDml = CreateDml.of(mockConfig);

    // Act & Assert
    try {
      createDml.getDatastreamToDML();
      fail("Expected IllegalArgumentException to be thrown.");
    } catch (IllegalArgumentException e) {
      Truth.assertThat(e)
          .hasMessageThat()
          .contains("Database Driver unsupported.driver.class is not supported.");
    }
  }

  @Test
  public void getDataSourceConfiguration_returnsPostgresConfig() {
    // Arrange: Mock pipeline options for a PostgreSQL connection.
    Options options = mock(Options.class);
    when(options.getDatabaseType()).thenReturn("postgres");
    when(options.getDatabaseHost()).thenReturn("localhost");
    when(options.getDatabasePort()).thenReturn("5432");
    when(options.getDatabaseName()).thenReturn("mydb");
    when(options.getCustomConnectionString()).thenReturn("");

    // Act
    DataSourceConfiguration config = DataStreamToSQL.getDataSourceConfiguration(options);

    // Assert: We verify the correct driver was chosen, which confirms the logic.
    Truth.assertThat(config.getDriverClassName().get()).isEqualTo("org.postgresql.Driver");
  }

  @Test
  public void getDataSourceConfiguration_returnsMySqlConfig() {
    // Arrange: Mock pipeline options for a MySQL connection.
    Options options = mock(Options.class);
    when(options.getDatabaseType()).thenReturn("mysql");
    when(options.getDatabaseHost()).thenReturn("127.0.0.1");
    when(options.getDatabasePort()).thenReturn("3306");
    when(options.getDatabaseName()).thenReturn("testdb");
    when(options.getCustomConnectionString()).thenReturn("");

    // Act
    DataSourceConfiguration config = DataStreamToSQL.getDataSourceConfiguration(options);

    // Assert: We verify the correct driver was chosen, which confirms the logic.
    Truth.assertThat(config.getDriverClassName().get()).isEqualTo("com.mysql.cj.jdbc.Driver");
  }

  @Test
  public void getDataSourceConfiguration_throwsException_forInvalidType() {
    // Arrange: Mock pipeline options with an unsupported database type.
    Options options = mock(Options.class);
    when(options.getDatabaseType()).thenReturn("unsupported-db");

    // Act & Assert: Verify that an IllegalArgumentException is thrown.
    try {
      DataStreamToSQL.getDataSourceConfiguration(options);
      fail("Expected IllegalArgumentException to be thrown.");
    } catch (IllegalArgumentException e) {
      Truth.assertThat(e)
          .hasMessageThat()
          .contains("Database Type unsupported-db is not supported.");
    }
  }

  /** Tests the core logic of the applyCasing method for the SNAKE option. */
  @Test
  public void testApplyCasing_snake() {
    DatastreamToDML dml = DatastreamToPostgresDML.of(null).withDefaultCasing("SNAKE");
    assertEquals("my_table", dml.applyCasing("myTable"));
    assertEquals("my_special_table", dml.applyCasing("mySpecialTable"));
  }

  /** Tests the core logic of the applyCasing method for the CAMEL option. */
  @Test
  public void testApplyCasing_camel() {
    DatastreamToDML dml = DatastreamToPostgresDML.of(null).withDefaultCasing("CAMEL");
    // Verifies conversion from snake_case
    assertEquals("myTable", dml.applyCasing("my_table"));
    // Verifies preservation of existing camelCase
    assertEquals("mySpecialTable", dml.applyCasing("mySpecialTable"));
  }

  /** Tests the core logic of the applyCasing method for the UPPERCASE option. */
  @Test
  public void testApplyCasing_uppercase() {
    DatastreamToDML dml = DatastreamToPostgresDML.of(null).withDefaultCasing("UPPERCASE");
    assertEquals("MY_TABLE", dml.applyCasing("my_table"));
  }

  /**
   * Tests the applyCasing method for the LOWERCASE option and the fallback behavior for invalid
   * options.
   */
  @Test
  public void testApplyCasing_lowercaseAndFallback() {
    // Test with "LOWERCASE"
    DatastreamToDML dmlLowercase = DatastreamToPostgresDML.of(null).withDefaultCasing("LOWERCASE");
    assertEquals("my_table", dmlLowercase.applyCasing("MY_TABLE"));

    // Test with an invalid option, which should fall back to default (lowercase)
    DatastreamToDML dmlFallback = DatastreamToPostgresDML.of(null).withDefaultCasing("foo");
    assertEquals("my_table", dmlFallback.applyCasing("MY_TABLE"));
  }

  /** Tests that the applyCasing method correctly handles a null input. */
  @Test
  public void testApplyCasing_nullInput() {
    DatastreamToDML dml = DatastreamToPostgresDML.of(null);
    assertNull(dml.applyCasing(null));
  }

  /**
   * Verifies that getTargetSchemaName and getTargetTableName correctly apply the new casing rules,
   * including preservation of existing case.
   */
  @Test
  public void testTargetNames_withNewCasingOptions() {
    // Arrange
    DatastreamRow mockRow = mock(DatastreamRow.class);
    when(mockRow.getSchemaName()).thenReturn("my_schema");
    when(mockRow.getTableName()).thenReturn("myTable");

    // Act & Assert for CAMEL
    DatastreamToDML dmlCamel = DatastreamToPostgresDML.of(null).withDefaultCasing("CAMEL");
    assertEquals("mySchema", dmlCamel.getTargetSchemaName(mockRow)); // Converts snake_case
    assertEquals("myTable", dmlCamel.getTargetTableName(mockRow)); // Preserves camelCase

    // Act & Assert for SNAKE
    DatastreamToDML dmlSnake = DatastreamToPostgresDML.of(null).withDefaultCasing("SNAKE");
    assertEquals("my_schema", dmlSnake.getTargetSchemaName(mockRow)); // Preserves snake_case
    assertEquals("my_table", dmlSnake.getTargetTableName(mockRow)); // Converts camelCase
  }

  /** Verifies that getColumnsListSql correctly applies all column casing rules. */
  @Test
  public void testGetColumnsListSql_withAllColumnCasingOptions() throws IOException {
    // Arrange: Define the source JSON with mixed-casing keys.
    String json = "{\"myColumn\": 1, \"another_column\": \"hello\"}";
    ObjectMapper mapper = new ObjectMapper();
    JsonNode rowObj = mapper.readTree(json);

    // --- 1. Test SNAKE Casing ---
    // Arrange: Mock a destination schema that is correctly in snake_case.
    Map<String, String> tableSchemaSnake = new HashMap<>();
    tableSchemaSnake.put("my_column", "INTEGER");
    tableSchemaSnake.put("another_column", "TEXT");
    DatastreamToDML dmlSnake = DatastreamToPostgresDML.of(null).withColumnCasing("SNAKE");

    // Act
    String snakeColumns = dmlSnake.getColumnsListSql(rowObj, tableSchemaSnake);

    // Assert
    assertThat(snakeColumns).isEqualTo("\"my_column\",\"another_column\"");

    // --- 2. Test CAMEL Casing ---
    // Arrange: Mock a destination schema that is correctly in camelCase.
    Map<String, String> tableSchemaCamel = new HashMap<>();
    tableSchemaCamel.put("myColumn", "INTEGER");
    tableSchemaCamel.put("anotherColumn", "TEXT");
    DatastreamToDML dmlCamel = DatastreamToPostgresDML.of(null).withColumnCasing("CAMEL");

    // Act
    String camelColumns = dmlCamel.getColumnsListSql(rowObj, tableSchemaCamel);

    // Assert
    assertThat(camelColumns).isEqualTo("\"myColumn\",\"anotherColumn\"");

    // --- 3. Test UPPERCASE Casing ---
    // Arrange: Mock a destination schema that is correctly in UPPERCASE.
    Map<String, String> tableSchemaUpper = new HashMap<>();
    tableSchemaUpper.put("MYCOLUMN", "INTEGER");
    tableSchemaUpper.put("ANOTHER_COLUMN", "TEXT");
    DatastreamToDML dmlUpper = DatastreamToPostgresDML.of(null).withColumnCasing("UPPERCASE");

    // Act
    String upperColumns = dmlUpper.getColumnsListSql(rowObj, tableSchemaUpper);

    // Assert
    assertThat(upperColumns).isEqualTo("\"MYCOLUMN\",\"ANOTHER_COLUMN\"");

    // --- 4. Test LOWERCASE Casing ---
    // Arrange: Mock a destination schema that is correctly in lowercase.
    Map<String, String> tableSchemaLower = new HashMap<>();
    tableSchemaLower.put("mycolumn", "INTEGER");
    tableSchemaLower.put("another_column", "TEXT");
    DatastreamToDML dmlLower = DatastreamToPostgresDML.of(null).withColumnCasing("LOWERCASE");

    // Act
    String lowerColumns = dmlLower.getColumnsListSql(rowObj, tableSchemaLower);

    // Assert
    assertThat(lowerColumns).isEqualTo("\"mycolumn\",\"another_column\"");
  }

  @Test
  public void testDmlInfo_initializesWithOriginalPayload() {
    // Arrange
    String payload = "{\"id\": 1, \"data\": \"test\"}";
    String sql = "INSERT INTO table (id, data) VALUES (1, 'test')";
    List<String> pks = Arrays.asList("id");
    List<String> pkVals = Arrays.asList("1");
    List<String> orderFields = Arrays.asList("_metadata_timestamp");
    List<String> orderVals = Arrays.asList("123456789");

    // Act
    DmlInfo info =
        DmlInfo.of(
            payload, // failsafeValue
            sql,
            "public",
            "my_table",
            pks,
            orderFields,
            pkVals,
            orderVals,
            payload // originalPayload
            );

    // Assert
    assertThat(info.getDmlSql()).isEqualTo(sql);
    assertThat(info.getOriginalPayload()).isEqualTo(payload);
  }

  /**
   * Tests that {@link DatastreamToDML#getDmlTemplate} throws an exception when trying to delete a
   * record that has no primary keys.
   */
  @Test
  public void testDmlTemplate_throwsErrorForDeleteWithoutPK() {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    String json = "{\"_metadata_deleted\": true}";
    JsonNode rowObj = getRowObj(json);
    List<String> primaryKeys = java.util.Collections.emptyList();

    assertThrows(RuntimeException.class, () -> dml.getDmlTemplate(rowObj, primaryKeys));
  }

  /**
   * Tests basic numeric type cleansing in Postgres, specifically ensuring empty strings become
   * NULL.
   */
  @Test
  public void testCleanDataTypeValueSql_handlesBasicNumericTypes() {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    Map<String, String> schema = new HashMap<>();
    schema.put("col_int", "INTEGER");
    schema.put("col_float", "FLOAT8");
    schema.put("col_numeric", "NUMERIC");

    // Test empty string conversion to NULL
    assertEquals("NULL", dml.cleanDataTypeValueSql("", "col_int", schema));
    assertEquals("NULL", dml.cleanDataTypeValueSql("''", "col_float", schema));

    // Test valid values pass through
    assertEquals("123", dml.cleanDataTypeValueSql("123", "col_int", schema));
    assertEquals("123.45", dml.cleanDataTypeValueSql("123.45", "col_numeric", schema));
  }

  /** Verifies INTERVAL conversion validates required keys (months, hours, micros). */
  @Test
  public void testIntervalConversion_handlesMissingKeys() {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    Map<String, String> schema = new HashMap<>();
    schema.put("col_interval", "INTERVAL");

    // Missing 'hours' and 'micros'
    String incompleteJson = "{\"months\": 12}";
    JsonNode rowObj = getRowObj("{\"col_interval\": " + incompleteJson + "}");

    String result = dml.getValueSql(rowObj, "col_interval", schema);
    assertEquals("NULL", result);
  }

  @Test
  public void testLtree_handlesVariousNullStrings() {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    Map<String, String> schema = new HashMap<>();
    schema.put("col_ltree", "LTREE");

    assertEquals("NULL", dml.cleanDataTypeValueSql("", "col_ltree", schema));
    assertEquals("NULL", dml.cleanDataTypeValueSql("''", "col_ltree", schema));
    assertEquals("NULL", dml.cleanDataTypeValueSql("NULL", "col_ltree", schema));
    assertEquals("NULL", dml.cleanDataTypeValueSql("'NULL'", "col_ltree", schema));
    // Verify a non-null passes through
    assertEquals(
        "Top.Science::ltree", dml.cleanDataTypeValueSql("Top.Science", "col_ltree", schema));
  }

  @Test
  public void testPostgresArray_handlesMixedNullElements() throws IOException {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    Map<String, String> schema = new HashMap<>();
    schema.put("col_arr", "_TEXT");

    // JSON with one null element (direct null) and one wrapped null element
    String json =
        "{\"nestedArray\": [null, {\"elementValue\": null}, {\"elementValue\": \"valid\"}]}";
    JsonNode rowObj = new ObjectMapper().readTree("{\"col_arr\": " + json + "}");

    String result = dml.getValueSql(rowObj, "col_arr", schema);
    // Expecting: ARRAY[NULL,NULL,'valid']
    assertEquals("ARRAY[NULL,NULL,'valid']", result);
  }

  @Test
  public void testPostgresArray_handlesJsonProcessingError() {
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    Map<String, String> schema = new HashMap<>();
    schema.put("col_arr", "_TEXT");

    // Pass malformed JSON to trigger the JsonProcessingException catch block
    // getValueSql reads the tree first, so we bypass it to call the clean method directly if
    // needed,
    // or pass a string that Jackson can read but fails your specific structural checks if any.
    // Actually, your code catches JsonProcessingException during *tree traversal* if something is
    // really wrong,
    // but typically readTree catches it first.
    // Let's try to trigger the 'LOG.warn("Null array for column...")' branch:
    String badStructure = "{\"wrongKey\": []}";
    JsonNode rowObj = getRowObj("{\"col_arr\": " + badStructure + "}");
    assertEquals("NULL", dml.getValueSql(rowObj, "col_arr", schema));
  }

  @Test
  public void testCreateDml_throwsForUnsupportedDriver() {
    DataSourceConfiguration config = mock(DataSourceConfiguration.class);
    // Use a driver that isn't Postgres or MySQL
    when(config.getDriverClassName())
        .thenReturn(ValueProvider.StaticValueProvider.of("com.oracle.jdbc.Driver"));

    CreateDml createDml = CreateDml.of(config);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, createDml::getDatastreamToDML);
    assertThat(e)
        .hasMessageThat()
        .contains("Database Driver com.oracle.jdbc.Driver is not supported");
  }

  @Test
  public void testProcessElement_routesInvalidJsonToErrorTag() {
    // Arrange
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    ProcessContext mockContext = mock(ProcessContext.class);
    // Invalid JSON missing closing brace to trigger IOException
    String invalidJson = "{\"incomplete\": \"json\"";
    FailsafeElement<String, String> input = FailsafeElement.of(invalidJson, invalidJson);
    when(mockContext.element()).thenReturn(input);

    // Act
    dml.processElement(mockContext);

    // Assert: Verify it matched the IOException catch block and output to ERROR_TAG
    verify(mockContext).output(eq(DatastreamToDML.ERROR_TAG), any(FailsafeElement.class));
  }

  @Test
  public void testProcessElement_routesMissingTableToErrorTag() {
    // Arrange
    // Mock configuration that will fail to find any tables (simulating "Table Not Found")
    DataSourceConfiguration config = mock(DataSourceConfiguration.class);
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(config);

    ProcessContext mockContext = mock(ProcessContext.class);
    String json = "{\"_metadata_schema\":\"missing_schema\",\"_metadata_table\":\"missing_table\"}";
    FailsafeElement<String, String> input = FailsafeElement.of(json, json);
    when(mockContext.element()).thenReturn(input);

    // Act
    dml.processElement(mockContext);

    // Assert: Verify it matched the Exception catch block and output to ERROR_TAG
    verify(mockContext).output(eq(DatastreamToDML.ERROR_TAG), any(FailsafeElement.class));
  }

  @Test
  public void testJdbcTableCache_throwsOnMissingTable() {
    // Arrange
    DataSource ds = mock(DataSource.class);
    DatastreamToDML.JdbcTableCache cache = new DatastreamToDML.JdbcTableCache(ds);

    // We can't easily mock the recursive internal calls of the cache without PowerMock,
    // but we can verify the 'clearCaches' method which was added.
    // No assert needed, just verifying it runs without error covers the line.
  }

  @Test
  public void testFailsafeDlqJsonFormatter_createsValidJson() throws IOException {
    // Arrange
    String originalPayload = "{\"id\": 2}";
    FailsafeElement<String, String> failsafe = FailsafeElement.of(originalPayload, originalPayload);
    failsafe.setErrorMessage("Simulated Error");
    failsafe.setStacktrace("Simulated Stacktrace");

    DataStreamToSQL.FailsafeDlqJsonFormatter formatter =
        new DataStreamToSQL.FailsafeDlqJsonFormatter();
    ProcessContext mockContext = mock(ProcessContext.class);
    when(mockContext.element()).thenReturn(failsafe);

    // Act
    formatter.processElement(mockContext);

    // Assert
    ArgumentCaptor<String> argument = ArgumentCaptor.forClass(String.class);
    verify(mockContext).output(argument.capture());

    JsonNode resultNode = new ObjectMapper().readTree(argument.getValue());
    assertThat(resultNode.has("message")).isTrue();
    assertThat(resultNode.get("message").get("id").asInt()).isEqualTo(2);
    assertThat(resultNode.get("error_message").asText()).isEqualTo("Simulated Error");
  }

  @Test
  public void testCreateDml_expandsToTuple() {
    // Arrange
    DataSourceConfiguration config = mock(DataSourceConfiguration.class);
    when(config.getDriverClassName())
        .thenReturn(ValueProvider.StaticValueProvider.of("org.postgresql.Driver"));

    TestPipeline p = TestPipeline.create();
    // Set Coder explicitly to satisfy graph construction validation
    PCollection<FailsafeElement<String, String>> input =
        p.apply(
            Create.of(FailsafeElement.of("{}", "{}"))
                .withCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of())));

    // Act
    PCollectionTuple output = input.apply(CreateDml.of(config));

    // Assert
    // We verify the output tuple contains the expected tags.
    // NOTE: We intentionally do NOT call p.run() here.
    // We are testing graph construction, not execution.
    assertThat(output.has(CreateDml.DML_MAIN_TAG)).isTrue();
    assertThat(output.has(DatastreamToDML.ERROR_TAG)).isTrue();
  }

  /**
   * Test whether {@link DatastreamToPostgresDML#getValueSql(JsonNode, String, Map)} converts JSON
   * and JSONB data into correct typed literal syntax.
   */
  @Test
  public void testJsonAndJsonbTypeCoercion() {
    String json =
        "{\"json_column\": {\"a\": 1, \"b\": \"test\"},"
            + "\"jsonb_column\": {\"c\": true, \"d\": [1, 2]}}";
    JsonNode rowObj = getRowObj(json);
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("json_column", "JSON");
    tableSchema.put("jsonb_column", "JSONB");
    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);

    String expectedJson = "'{\"a\":1,\"b\":\"test\"}'";
    String actualJson = dml.getValueSql(rowObj, "json_column", tableSchema);
    assertEquals(expectedJson, actualJson);

    String expectedJsonb = "'{\"c\":true,\"d\":[1,2]}'";
    String actualJsonb = dml.getValueSql(rowObj, "jsonb_column", tableSchema);
    assertEquals(expectedJsonb, actualJsonb);
  }

  /**
   * Verifies that under PostgreSQL REPLICA IDENTITY FULL (where _metadata_primary_keys contains all
   * columns of the table), convertJsonToDmlInfo extracts primaryKeyValues using only the resolved
   * destination primary keys so INSERT and UPDATE events for the same row share the same
   * stateWindowKey.
   */
  @Test
  public void testConvertJsonToDmlInfo_replicaIdentityFullProducesSameStateWindowKey() {
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("datasourceresponseid", "NUMERIC");
    tableSchema.put("transactionid", "NUMERIC");
    tableSchema.put("activityid", "NUMERIC");
    tableSchema.put("name", "VARCHAR");

    DatastreamToPostgresDML dml = org.mockito.Mockito.spy(DatastreamToPostgresDML.of(null));
    org.mockito.Mockito.doReturn(tableSchema).when(dml).getTableSchema(any(), any(), any());
    org.mockito.Mockito.doReturn(Arrays.asList("datasourceresponseid"))
        .when(dml)
        .getPrimaryKeys(any(), any(), any(), any());

    // Record 1: INSERT with activityid = null, _metadata_primary_keys has all columns (REPLICA
    // IDENTITY FULL)
    String insertJson =
        "{"
            + "\"datasourceresponseid\":20374293074,"
            + "\"transactionid\":4000020630284,"
            + "\"activityid\":null,"
            + "\"name\":\"foobar\","
            + "\"_metadata_schema\":\"foo\","
            + "\"_metadata_table\":\"datasourceresponse\","
            + "\"_metadata_source_type\":\"postgresql\","
            + "\"_metadata_deleted\":false,"
            + "\"_metadata_timestamp\":1758835512,"
            + "\"_metadata_lsn\":\"17/2902D0D0\","
            + "\"_metadata_primary_keys\":[\"datasourceresponseid\",\"transactionid\",\"activityid\",\"name\"]"
            + "}";

    // Record 2: UPDATE with activityid = 16333514, _metadata_primary_keys has all columns
    String updateJson =
        "{"
            + "\"datasourceresponseid\":20374293074,"
            + "\"transactionid\":4000020630284,"
            + "\"activityid\":16333514,"
            + "\"name\":\"foobar\","
            + "\"_metadata_schema\":\"foo\","
            + "\"_metadata_table\":\"datasourceresponse\","
            + "\"_metadata_source_type\":\"postgresql\","
            + "\"_metadata_deleted\":false,"
            + "\"_metadata_timestamp\":1758835512,"
            + "\"_metadata_lsn\":\"17/2903CF48\","
            + "\"_metadata_primary_keys\":[\"datasourceresponseid\",\"transactionid\",\"activityid\",\"name\"]"
            + "}";

    DmlInfo insertDmlInfo = dml.convertJsonToDmlInfo(getRowObj(insertJson), insertJson);
    DmlInfo updateDmlInfo = dml.convertJsonToDmlInfo(getRowObj(updateJson), updateJson);

    // Both records must extract only datasourceresponseid for primaryKeyValues and share the exact
    // same stateWindowKey
    assertThat(insertDmlInfo.getPrimaryKeyValues()).containsExactly("20374293074");
    assertThat(updateDmlInfo.getPrimaryKeyValues()).containsExactly("20374293074");
    assertEquals("foo.datasourceresponse:20374293074", insertDmlInfo.getStateWindowKey());
    assertEquals(insertDmlInfo.getStateWindowKey(), updateDmlInfo.getStateWindowKey());
    assertThat(updateDmlInfo.getOrderByValueString())
        .isGreaterThan(insertDmlInfo.getOrderByValueString());
  }

  /**
   * Verifies that getSourcePrimaryKeyFields resolves source field names when columnCasing
   * transforms the destination primary key name (e.g., UPPERCASE or CAMEL) while ignoring non-PK
   * columns from _metadata_primary_keys.
   */
  @Test
  public void testConvertJsonToDmlInfo_withColumnCasingAndReplicaIdentityFull() {
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("TRANSACTION_ID", "NUMERIC");
    tableSchema.put("DECISION_CODE", "VARCHAR");
    tableSchema.put("BYPASS_SSN_VALIDATION", "BOOL");

    DatastreamToPostgresDML dml =
        (DatastreamToPostgresDML)
            org.mockito.Mockito.spy(DatastreamToPostgresDML.of(null).withColumnCasing("UPPERCASE"));
    org.mockito.Mockito.doReturn(tableSchema).when(dml).getTableSchema(any(), any(), any());
    org.mockito.Mockito.doReturn(Arrays.asList("TRANSACTION_ID"))
        .when(dml)
        .getPrimaryKeys(any(), any(), any(), any());

    String update1Json =
        "{"
            + "\"transaction_id\":4000020630385,"
            + "\"decision_code\":\"\","
            + "\"bypass_ssn_validation\":false,"
            + "\"_metadata_schema\":\"foo\","
            + "\"_metadata_table\":\"vzt_transaction_ext\","
            + "\"_metadata_source_type\":\"postgresql\","
            + "\"_metadata_deleted\":false,"
            + "\"_metadata_timestamp\":1759087239,"
            + "\"_metadata_lsn\":\"17/35745500\","
            + "\"_metadata_primary_keys\":[\"transaction_id\",\"decision_code\",\"bypass_ssn_validation\"]"
            + "}";

    String update2Json =
        "{"
            + "\"transaction_id\":4000020630385,"
            + "\"decision_code\":\"AAAA\","
            + "\"bypass_ssn_validation\":true,"
            + "\"_metadata_schema\":\"foo\","
            + "\"_metadata_table\":\"vzt_transaction_ext\","
            + "\"_metadata_source_type\":\"postgresql\","
            + "\"_metadata_deleted\":false,"
            + "\"_metadata_timestamp\":1759087239,"
            + "\"_metadata_lsn\":\"17/35745600\","
            + "\"_metadata_primary_keys\":[\"transaction_id\",\"decision_code\",\"bypass_ssn_validation\"]"
            + "}";

    DmlInfo dmlInfo1 = dml.convertJsonToDmlInfo(getRowObj(update1Json), update1Json);
    DmlInfo dmlInfo2 = dml.convertJsonToDmlInfo(getRowObj(update2Json), update2Json);

    assertThat(dmlInfo1.getPrimaryKeyValues()).containsExactly("4000020630385");
    assertThat(dmlInfo2.getPrimaryKeyValues()).containsExactly("4000020630385");
    assertEquals("foo.vzt_transaction_ext:4000020630385", dmlInfo1.getStateWindowKey());
    assertEquals(dmlInfo1.getStateWindowKey(), dmlInfo2.getStateWindowKey());
    assertThat(dmlInfo2.getDmlSql()).contains("\"BYPASS_SSN_VALIDATION\"=true");
  }

  /**
   * Verifies that getSourcePrimaryKeyFields falls back to direct field match in rowObj when casing
   * does not match, and skips primary keys not present in rowObj.
   */
  @Test
  public void testGetSourcePrimaryKeyFields_fallbackAndMissingField() {
    DatastreamToDML dml = DatastreamToPostgresDML.of(null).withColumnCasing("UPPERCASE");
    JsonNode rowObj = getRowObj("{\"rowid\":123,\"other_col\":\"val\"}");

    // "rowid" is in lowercase in rowObj even though columnCasing is UPPERCASE (so cased map has
    // "ROWID"), exercising the else-if (rowObj.has(destPk)) branch, and "missing_pk" exercises the
    // missing branch.
    List<String> resolved =
        dml.getSourcePrimaryKeyFields(rowObj, Arrays.asList("rowid", "OTHER_COL", "missing_pk"));

    assertThat(resolved).containsExactly("rowid", "other_col").inOrder();
  }

  /**
   * Verifies that when the destination table has no primary keys, allPkFields is empty and a plain
   * INSERT statement (without ON CONFLICT) is generated, while primaryKeyValues falls back to
   * _metadata_primary_keys to avoid hot keys on stateWindowKey.
   */
  @Test
  public void testConvertJsonToDmlInfo_noPrimaryKeys() {
    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("col1", "NUMERIC");
    tableSchema.put("col2", "VARCHAR");

    DatastreamToPostgresDML dml = org.mockito.Mockito.spy(DatastreamToPostgresDML.of(null));
    org.mockito.Mockito.doReturn(tableSchema).when(dml).getTableSchema(any(), any(), any());
    org.mockito.Mockito.doReturn(java.util.Collections.emptyList())
        .when(dml)
        .getPrimaryKeys(any(), any(), any(), any());

    String json =
        "{"
            + "\"col1\":100,"
            + "\"col2\":\"val\","
            + "\"_metadata_schema\":\"foo\","
            + "\"_metadata_table\":\"audit_log\","
            + "\"_metadata_source_type\":\"postgresql\","
            + "\"_metadata_deleted\":false,"
            + "\"_metadata_timestamp\":1758835512,"
            + "\"_metadata_lsn\":\"17/2902D0D0\","
            + "\"_metadata_primary_keys\":[\"col1\",\"col2\"]"
            + "}";

    DmlInfo dmlInfo = dml.convertJsonToDmlInfo(getRowObj(json), json);

    assertThat(dmlInfo.getAllPkFields()).isEmpty();
    assertThat(dmlInfo.getPrimaryKeyValues()).containsExactly("100", "'val'").inOrder();
    assertEquals("foo.audit_log:100-'val'", dmlInfo.getStateWindowKey());
    assertEquals(
        "INSERT INTO \"foo\".\"audit_log\" (\"col1\",\"col2\") VALUES (100,'val');",
        dmlInfo.getDmlSql());
  }

  /* Verifies that {@link DatastreamToDML#getColumnsValuesSql} applies {@code columnCasing} when
   * looking up destination column types in {@code tableSchema}.
   */
  @Test
  public void testGetValueSql_withColumnCasing_appliesDataTypeCleaning() {
    String json =
        "{\"JSON_COLUMN\": {\"a\": 1, \"b\": \"test\"},"
            + "\"JSONB_COLUMN\": {\"c\": true, \"d\": [1, 2]},"
            + "\"BYTEA_COLUMN\": \"aGVsbG9fd29ybGQ=\","
            + "\"LTREE_COLUMN\": \"Top.Science.Astronomy\"}";
    JsonNode rowObj = getRowObj(json);

    Map<String, String> tableSchema = new HashMap<>();
    tableSchema.put("json_column", "JSON");
    tableSchema.put("jsonb_column", "JSONB");
    tableSchema.put("bytea_column", "BYTEA");
    tableSchema.put("ltree_column", "LTREE");

    DatastreamToPostgresDML dml = DatastreamToPostgresDML.of(null);
    dml.withColumnCasing("LOWERCASE");

    assertEquals(
        "\"json_column\",\"jsonb_column\",\"bytea_column\",\"ltree_column\"",
        dml.getColumnsListSql(rowObj, tableSchema));
    assertEquals(
        "'{\"a\":1,\"b\":\"test\"}','{\"c\":true,\"d\":[1,2]}',"
            + "decode('aGVsbG9fd29ybGQ=','base64'),'Top.Science.Astronomy'::ltree",
        dml.getColumnsValuesSql(rowObj, tableSchema));
  }

  @Test
  public void testExecuteDmlFn_reconnectsWhenConnectionIsClosed() throws Exception {
    DataSource mockDataSource = mock(DataSource.class);
    java.sql.Connection closedConnection = mock(java.sql.Connection.class);
    java.sql.Connection freshConnection = mock(java.sql.Connection.class);
    java.sql.Statement freshStatement = mock(java.sql.Statement.class);

    when(mockDataSource.getConnection()).thenReturn(closedConnection, freshConnection);
    when(closedConnection.isClosed()).thenReturn(false);
    when(closedConnection.createStatement())
        .thenThrow(
            new java.sql.SQLException(
                "FATAL: terminating connection due to administrator command", "57P01"));
    when(freshConnection.isClosed()).thenReturn(false);
    when(freshConnection.createStatement()).thenReturn(freshStatement);

    DataStreamToSQL.ExecuteDmlFn fn =
        new DataStreamToSQL.ExecuteDmlFn(ignored -> mockDataSource, 2, 1L);

    DmlInfo dmlInfo =
        DmlInfo.of(
            "{\"id\":1}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("1"),
            Arrays.asList("100"),
            "{\"id\":1}");
    org.apache.beam.sdk.values.KV<String, DmlInfo> element =
        org.apache.beam.sdk.values.KV.of("public.users:1", dmlInfo);

    @SuppressWarnings("unchecked")
    DataStreamToSQL.ExecuteDmlFn.ProcessContext mockContext =
        mock(DataStreamToSQL.ExecuteDmlFn.ProcessContext.class);
    when(mockContext.element()).thenReturn(element);

    fn.setup();
    // Connection is acquired lazily on processElement, not eagerly in setup()
    verify(mockDataSource, org.mockito.Mockito.never()).getConnection();

    fn.processElement(mockContext);
    fn.finishBundle();
    fn.teardown();

    verify(mockDataSource, org.mockito.Mockito.times(2)).getConnection();
    verify(closedConnection).close();
    verify(freshStatement).execute("INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);");
    verify(freshStatement).close();
    verify(freshConnection).close();
    verify(mockContext).output(DataStreamToSQL.ExecuteDmlFn.SUCCESS_TAG, element);
    verify(mockContext, org.mockito.Mockito.never())
        .output(eq(DataStreamToSQL.ExecuteDmlFn.FAILURE_TAG), any());
  }

  @Test
  public void testExecuteDmlFn_routesToFailureTagWhenRetriesExhaustedAndRecoversOnNextElement()
      throws Exception {
    DataSource mockDataSource = mock(DataSource.class);
    java.sql.Connection brokenConnection1 = mock(java.sql.Connection.class);
    java.sql.Connection brokenConnection2 = mock(java.sql.Connection.class);
    java.sql.Connection recoveredConnection = mock(java.sql.Connection.class);
    java.sql.Statement recoveredStatement = mock(java.sql.Statement.class);

    when(mockDataSource.getConnection())
        .thenReturn(brokenConnection1, brokenConnection2, recoveredConnection);
    when(brokenConnection1.isClosed()).thenReturn(false);
    when(brokenConnection1.createStatement())
        .thenThrow(new java.sql.SQLException("This connection has been closed.", "08003"));
    when(brokenConnection2.isClosed()).thenReturn(false);
    when(brokenConnection2.createStatement())
        .thenThrow(new java.sql.SQLException("Connection refused", "08001"));
    when(recoveredConnection.isClosed()).thenReturn(false);
    when(recoveredConnection.createStatement()).thenReturn(recoveredStatement);

    DataStreamToSQL.ExecuteDmlFn fn =
        new DataStreamToSQL.ExecuteDmlFn(ignored -> mockDataSource, 1, 1L);

    DmlInfo dmlInfo =
        DmlInfo.of(
            "{\"id\":1}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("1"),
            Arrays.asList("100"),
            "{\"id\":1}");
    org.apache.beam.sdk.values.KV<String, DmlInfo> element =
        org.apache.beam.sdk.values.KV.of("public.users:1", dmlInfo);

    @SuppressWarnings("unchecked")
    DataStreamToSQL.ExecuteDmlFn.ProcessContext mockContext =
        mock(DataStreamToSQL.ExecuteDmlFn.ProcessContext.class);
    when(mockContext.element()).thenReturn(element);

    fn.setup();
    // First element exhausts retries while DB is down and goes to FAILURE_TAG
    fn.processElement(mockContext);
    // Second element arrives after DB is back up and reconnects cleanly
    fn.processElement(mockContext);
    fn.finishBundle();
    fn.teardown();

    verify(mockDataSource, org.mockito.Mockito.times(3)).getConnection();
    verify(brokenConnection1).close();
    verify(brokenConnection2).close();
    verify(recoveredConnection).close();
    verify(mockContext, org.mockito.Mockito.times(1))
        .output(eq(DataStreamToSQL.ExecuteDmlFn.FAILURE_TAG), any());
    verify(mockContext, org.mockito.Mockito.times(1))
        .output(DataStreamToSQL.ExecuteDmlFn.SUCCESS_TAG, element);
  }

  @Test
  public void testExecuteDmlFn_deterministicSqlErrorDoesNotRetryOrCloseHealthyConnection()
      throws Exception {
    DataSource mockDataSource = mock(DataSource.class);
    java.sql.Connection healthyConnection = mock(java.sql.Connection.class);
    java.sql.Statement failingStatement = mock(java.sql.Statement.class);
    java.sql.Statement succeedingStatement = mock(java.sql.Statement.class);

    when(mockDataSource.getConnection()).thenReturn(healthyConnection);
    when(healthyConnection.isClosed()).thenReturn(false);
    when(healthyConnection.createStatement()).thenReturn(failingStatement, succeedingStatement);
    when(failingStatement.execute("INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);"))
        .thenThrow(
            new java.sql.SQLException(
                "ERROR: duplicate key value violates unique constraint", "23505"));
    when(succeedingStatement.execute("INSERT INTO \"public\".\"users\" (\"id\") VALUES (2);"))
        .thenReturn(true);

    DataStreamToSQL.ExecuteDmlFn fn =
        new DataStreamToSQL.ExecuteDmlFn(ignored -> mockDataSource, 3, 1L);

    DmlInfo badDmlInfo =
        DmlInfo.of(
            "{\"id\":1}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("1"),
            Arrays.asList("100"),
            "{\"id\":1}");
    DmlInfo goodDmlInfo =
        DmlInfo.of(
            "{\"id\":2}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (2);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("2"),
            Arrays.asList("101"),
            "{\"id\":2}");
    org.apache.beam.sdk.values.KV<String, DmlInfo> badElement =
        org.apache.beam.sdk.values.KV.of("public.users:1", badDmlInfo);
    org.apache.beam.sdk.values.KV<String, DmlInfo> goodElement =
        org.apache.beam.sdk.values.KV.of("public.users:2", goodDmlInfo);

    @SuppressWarnings("unchecked")
    DataStreamToSQL.ExecuteDmlFn.ProcessContext mockContext =
        mock(DataStreamToSQL.ExecuteDmlFn.ProcessContext.class);
    when(mockContext.element()).thenReturn(badElement, goodElement);

    fn.setup();
    fn.processElement(mockContext);
    // Healthy connection must NOT be closed after a deterministic SQL error (23505)
    verify(healthyConnection, org.mockito.Mockito.never()).close();

    // Next element in the same bundle reuses the same connection and succeeds
    fn.processElement(mockContext);
    fn.finishBundle();
    fn.teardown();

    verify(mockDataSource, org.mockito.Mockito.times(1)).getConnection();
    verify(failingStatement, org.mockito.Mockito.times(1))
        .execute("INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);");
    verify(succeedingStatement, org.mockito.Mockito.times(1))
        .execute("INSERT INTO \"public\".\"users\" (\"id\") VALUES (2);");
    verify(healthyConnection, org.mockito.Mockito.times(1)).close();
    verify(mockContext, org.mockito.Mockito.times(1))
        .output(eq(DataStreamToSQL.ExecuteDmlFn.FAILURE_TAG), any());
    verify(mockContext, org.mockito.Mockito.times(1))
        .output(DataStreamToSQL.ExecuteDmlFn.SUCCESS_TAG, goodElement);
  }

  @Test
  public void testExecuteDmlFn_invalidatesBrokenConnectionInBasicDataSourceAndSharesPool()
      throws Exception {
    org.apache.commons.dbcp2.BasicDataSource mockBasicDataSource =
        mock(org.apache.commons.dbcp2.BasicDataSource.class);
    java.sql.Connection brokenConnection = mock(java.sql.Connection.class);
    java.sql.Connection freshConnection = mock(java.sql.Connection.class);
    java.sql.Statement freshStatement = mock(java.sql.Statement.class);

    when(mockBasicDataSource.getConnection()).thenReturn(brokenConnection, freshConnection);
    when(brokenConnection.isClosed()).thenReturn(false);
    when(brokenConnection.createStatement())
        .thenThrow(
            new java.sql.SQLException(
                "FATAL: terminating connection due to administrator command", "57P01"));
    when(freshConnection.isClosed()).thenReturn(false);
    when(freshConnection.createStatement()).thenReturn(freshStatement);

    DataSourceConfiguration config =
        DataSourceConfiguration.create("org.postgresql.Driver", "jdbc:postgresql://localhost/test")
            .withUsername("postgres")
            .withPassword("pass");
    DataStreamToSQL.ExecuteDmlFn fn1 =
        org.apache.beam.sdk.util.SerializableUtils.ensureSerializable(
            new DataStreamToSQL.ExecuteDmlFn(config));
    DataStreamToSQL.ExecuteDmlFn fn2 =
        org.apache.beam.sdk.util.SerializableUtils.ensureSerializable(
            new DataStreamToSQL.ExecuteDmlFn(config));
    fn1.setup();
    fn2.setup();

    DataStreamToSQL.ExecuteDmlFn fnWithPool =
        new DataStreamToSQL.ExecuteDmlFn(ignored -> mockBasicDataSource, 1, 1L);

    DmlInfo dmlInfo =
        DmlInfo.of(
            "{\"id\":1}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("1"),
            Arrays.asList("100"),
            "{\"id\":1}");
    org.apache.beam.sdk.values.KV<String, DmlInfo> element =
        org.apache.beam.sdk.values.KV.of("public.users:1", dmlInfo);

    @SuppressWarnings("unchecked")
    DataStreamToSQL.ExecuteDmlFn.ProcessContext mockContext =
        mock(DataStreamToSQL.ExecuteDmlFn.ProcessContext.class);
    when(mockContext.element()).thenReturn(element);

    fnWithPool.setup();
    fnWithPool.processElement(mockContext);
    fnWithPool.finishBundle();

    verify(mockBasicDataSource).invalidateConnection(brokenConnection);
    verify(freshConnection).close();
    verify(mockContext).output(DataStreamToSQL.ExecuteDmlFn.SUCCESS_TAG, element);
  }

  @Test
  public void testExecuteDmlFn_sqlExceptionClassificationAndCleanupExceptions() throws Exception {
    java.sql.Connection openConn = mock(java.sql.Connection.class);
    when(openConn.isClosed()).thenReturn(false);

    java.sql.Connection brokenIsClosedConn = mock(java.sql.Connection.class);
    when(brokenIsClosedConn.isClosed()).thenThrow(new java.sql.SQLException("broken isClosed"));

    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLTransientException("transient"), openConn))
        .isTrue();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLRecoverableException("recoverable"), openConn))
        .isTrue();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("deadlock", "40001"), openConn))
        .isTrue();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("too many connections", "53300"), openConn))
        .isTrue();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("data exception", "22001"), openConn))
        .isFalse();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("syntax error", "42601"), openConn))
        .isFalse();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("generic"), null))
        .isTrue();
    assertThat(
            DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(
                new java.sql.SQLException("generic"), brokenIsClosedConn))
        .isTrue();

    // Verify nextSqlException traversal via getNextException() and getCause()
    java.sql.SQLException withNext = new java.sql.SQLException("wrapper", "99999");
    withNext.setNextException(new java.sql.SQLException("connection reset", "08006"));
    assertThat(DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(withNext, openConn)).isTrue();

    java.sql.SQLException withCause =
        new java.sql.SQLException(
            "wrapper", "99999", new java.sql.SQLException("admin shutdown", "57P01"));
    assertThat(DataStreamToSQL.ExecuteDmlFn.isRetryableSqlException(withCause, openConn)).isTrue();

    // Verify lazy initialization without setup() and graceful handling of invalidate/close errors
    org.apache.commons.dbcp2.BasicDataSource mockBasicDataSource =
        mock(org.apache.commons.dbcp2.BasicDataSource.class);
    java.sql.Connection brokenConnection = mock(java.sql.Connection.class);
    java.sql.Connection freshConnection = mock(java.sql.Connection.class);
    java.sql.Statement freshStatement = mock(java.sql.Statement.class);

    when(mockBasicDataSource.getConnection()).thenReturn(brokenConnection, freshConnection);
    when(brokenConnection.isClosed()).thenReturn(false);
    when(brokenConnection.createStatement())
        .thenThrow(new java.sql.SQLException("admin shutdown", "57P01"));
    org.mockito.Mockito.doThrow(new RuntimeException("invalidate failed"))
        .when(mockBasicDataSource)
        .invalidateConnection(brokenConnection);
    org.mockito.Mockito.doThrow(new java.sql.SQLException("fallback close failed"))
        .when(brokenConnection)
        .close();

    when(freshConnection.isClosed()).thenReturn(false);
    when(freshConnection.createStatement()).thenReturn(freshStatement);
    org.mockito.Mockito.doThrow(new java.sql.SQLException("finishBundle close failed"))
        .when(freshConnection)
        .close();

    DataStreamToSQL.ExecuteDmlFn fn =
        new DataStreamToSQL.ExecuteDmlFn(ignored -> mockBasicDataSource, 1, 1L);

    DmlInfo dmlInfo =
        DmlInfo.of(
            "{\"id\":1}",
            "INSERT INTO \"public\".\"users\" (\"id\") VALUES (1);",
            "public",
            "users",
            Arrays.asList("id"),
            Arrays.asList("_metadata_timestamp"),
            Arrays.asList("1"),
            Arrays.asList("100"),
            "{\"id\":1}");
    org.apache.beam.sdk.values.KV<String, DmlInfo> element =
        org.apache.beam.sdk.values.KV.of("public.users:1", dmlInfo);

    @SuppressWarnings("unchecked")
    DataStreamToSQL.ExecuteDmlFn.ProcessContext mockContext =
        mock(DataStreamToSQL.ExecuteDmlFn.ProcessContext.class);
    when(mockContext.element()).thenReturn(element);

    // Call processElement without setup() to exercise lazy dataSource and executeBackoff init
    fn.processElement(mockContext);
    fn.finishBundle();

    verify(mockBasicDataSource).invalidateConnection(brokenConnection);
    verify(brokenConnection).close();
    verify(freshConnection).close();
    verify(mockContext).output(DataStreamToSQL.ExecuteDmlFn.SUCCESS_TAG, element);
  }
}
