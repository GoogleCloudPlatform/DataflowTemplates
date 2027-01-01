/*
 * Copyright (C) 2020 Google LLC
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
package com.google.cloud.teleport.v2.datastream.transforms;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.teleport.v2.datastream.transforms.FormatDatastreamRecordToJson.UnifiedTypesFormatter;
import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.avro.util.Utf8;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

/** Tests for FormatDatastreamRecordToJson function. These check appropriate Avro-to-Json conv. */
@RunWith(JUnit4.class)
public class FormatDatastreamRecordToJsonTest {

  private static final String EVENT_UUID_KEY = "_metadata_uuid";

  private static final String EVENT_DATAFLOW_TIMESTAMP_KEY = "_metadata_dataflow_timestamp";

  private static final String EXPECTED_FIRST_RECORD =
      "{\"LOCATION_ID\":1000.0,\"STREET_ADDRESS\":\"1297 Via Cola di Rie\","
          + "\"POSTAL_CODE\":\"00989\",\"CITY\":\"Roma\",\"STATE_PROVINCE\":null,"
          + "\"COUNTRY_ID\":\"IT\",\"timestamp_with_tz\":\"2022-10-13T13:30:00.000056Z\","
          + "\"update_timestamp_micros\":1705320821122571751,\"update_timestamp_millis\":1705320821122571751,"
          + "\"update_time_micros\":1705320821122571751,\"update_time_millis\":1705320821122571751,"
          + "\"_metadata_stream\":\"projects/596161805475/locations/us-central1/streams/dylan-stream-20200810test2\","
          + "\"_metadata_timestamp\":1597101230,\"_metadata_read_timestamp\":1597101230,"
          + "\"_metadata_read_method\":\"oracle_dump\",\"_metadata_source_type\":\"oracle_dump\","
          + "\"_metadata_deleted\":false,\"_metadata_table\":\"LOCATIONS\","
          + "\"_metadata_change_type\":null,\"_metadata_primary_keys\":null,"
          + "\"_metadata_schema\":\"HR\",\"_metadata_scn\":null,\"_metadata_ssn\":null,"
          + "\"_metadata_rs_id\":null,\"_metadata_tx_id\":null,"
          + "\"_metadata_row_id\":\"AAAEALAAEAAAACdAAB\",\"_metadata_source\":{\"schema\":\"HR\","
          + "\"table\":\"LOCATIONS\",\"database\":\"XE\",\"row_id\":\"AAAEALAAEAAAACdAAB\"}}";

  // sort_keys of the first record in mysql_numbers_test.avro, as JSON.
  private static final String MYSQL_NUMBERS_SORT_KEYS =
      "[1628184910000,\"mysql-bin.000025\",78443180]";

  private static final String EXPECTED_NUMERIC_RECORD =
      "{\"id\":2,\"bitty\":0,\"booly\":0,\"tiny\":-1,\"small\":-1,\"medium\":-1,"
          + "\"inty\":-1,\"big\":-1,\"floater\":1.2,\"doubler\":1.3,"
          + "\"decimaler\":\"11.22\",\"tinyu\":255,\"smallu\":65535,\"mediumu\":16777215,"
          + "\"intyu\":4294967295,\"bigu\":\"0\","
          + "\"_metadata_stream\":\"projects/545418958905/locations/us-central1/streams/stream31\","
          + "\"_metadata_timestamp\":1628184913,"
          + "\"_metadata_read_timestamp\":1628184913,"
          + "\"_metadata_read_method\":\"mysql-cdc-binlog\","
          + "\"_metadata_source_type\":\"mysql\","
          + "\"_metadata_deleted\":false,"
          + "\"_metadata_table\":\"numbers\","
          + "\"_metadata_change_type\":\"INSERT\","
          + "\"_metadata_primary_keys\":[\"id\"],"
          + "\"_metadata_schema\":\"user1\","
          + "\"_metadata_log_file\":\"mysql-bin.000025\","
          + "\"_metadata_log_position\":\"78443804\","
          + "\"_metadata_source\":{\"table\":\"numbers\",\"database\":\"user1\","
          + "\"primary_keys\":[\"id\"],\"log_file\":\"mysql-bin.000025\","
          + "\"log_position\":78443804,\"change_type\":\"INSERT\",\"is_deleted\":false}}";

  private static final String EXPECTED_MYSQL_PEOPLE =
      "{\"id\":1,"
          + "\"email\":\"dylan@email.com\","
          + "\"first_name\":\"Dylan\","
          + "\"last_name\":\"Person\","
          + "\"gender\":\"M\","
          + "\"birth_date\":\"2020-01-01T00:00:00Z\","
          + "\"created_at\":\"2020-02-12T00:00:00Z\","
          + "\"datetime_at\":\"2020-02-12T00:00:00Z\","
          + "\"_0col\":1,"
          + "\"timestamp_with_tz\":\"2020-10-13T13:30:00.056483Z\","
          + "\"_metadata_stream\":"
          + "\"projects/269744978479/locations/us-central1/streams/datastream-test-fbefaf33\","
          + "\"_metadata_timestamp\":1623459160,"
          + "\"_metadata_read_timestamp\":1623459161,"
          + "\"_metadata_read_method\":\"mysql-backfill-fulldump\","
          + "\"_metadata_source_type\":\"mysql\","
          + "\"_metadata_deleted\":false,\"_metadata_table\":\"people\","
          + "\"_metadata_change_type\":\"INSERT\","
          + "\"_metadata_primary_keys\":[\"id\"],"
          + "\"_metadata_schema\":\"test\","
          + "\"_metadata_log_file\":null,"
          + "\"_metadata_log_position\":null,"
          + "\"_metadata_source\":{"
          + "\"table\":\"people\","
          + "\"database\":\"test\","
          + "\"primary_keys\":[\"id\"],"
          + "\"log_file\":null,"
          + "\"log_position\":null,"
          + "\"change_type\":\"INSERT\","
          + "\"is_deleted\":false}}";

  @Test
  public void testParseAvroGenRecord() throws IOException, URISyntaxException {
    URL resource =
        getClass()
            .getClassLoader()
            .getResource("FormatDatastreamRecordToJsonTest/avro_file_ut.avro");
    File file = new File(resource.toURI());
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
    DataFileReader<GenericRecord> dataFileReader = new DataFileReader<>(file, datumReader);
    GenericRecord record = dataFileReader.next();
    String jsonData = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    ObjectMapper mapper = new ObjectMapper();
    JsonNode changeEvent = mapper.readTree(jsonData);
    ((ObjectNode) changeEvent).remove(EVENT_UUID_KEY);
    ((ObjectNode) changeEvent).remove(EVENT_DATAFLOW_TIMESTAMP_KEY);
    assertEquals(EXPECTED_FIRST_RECORD, changeEvent.toString());
    while (dataFileReader.hasNext()) {
      record = dataFileReader.next();
      FormatDatastreamRecordToJson.create().apply(record);
    }
  }

  @Test
  public void testSqlServerSortKeys() throws IOException, URISyntaxException {
    // SQL Server change-tables event from Datastream; sort_keys = [1795996800, 46, 2944, 2, 1].
    URL resource =
        getClass()
            .getClassLoader()
            .getResource("FormatDatastreamRecordToJsonTest/sqlserver_cdc_sort_keys.avro");
    File file = new File(resource.toURI());
    ObjectMapper mapper = new ObjectMapper();
    GenericRecord record;
    try (DataFileReader<GenericRecord> dataFileReader =
        new DataFileReader<>(file, new GenericDatumReader<>())) {
      record = dataFileReader.next();
    }

    JsonNode withSortKeys =
        mapper.readTree(
            FormatDatastreamRecordToJson.create()
                .withDatastreamSourceType("sqlserver")
                .withSortKeys(true)
                .apply(record)
                .getOriginalPayload());
    JsonNode sortKeys = withSortKeys.get("_metadata_sort_keys");
    assertTrue(sortKeys.isArray());
    assertEquals("[1795996800,46,2944,2,1]", sortKeys.toString());
    assertTrue(sortKeys.get(0).isIntegralNumber());
    assertEquals("0000002E00000B800002", withSortKeys.get("_metadata_lsn").asText());

    JsonNode withoutSortKeys =
        mapper.readTree(
            FormatDatastreamRecordToJson.create()
                .withDatastreamSourceType("sqlserver")
                .apply(record)
                .getOriginalPayload());
    assertFalse(withoutSortKeys.has("_metadata_sort_keys"));
  }

  @Test
  public void testMySqlSortKeys() throws IOException, URISyntaxException {
    // MySQL event from Datastream; its sort_keys hold strings as well as numbers.
    URL resource =
        getClass()
            .getClassLoader()
            .getResource("FormatDatastreamRecordToJsonTest/mysql_numbers_test.avro");
    File file = new File(resource.toURI());
    ObjectMapper mapper = new ObjectMapper();
    GenericRecord record;
    try (DataFileReader<GenericRecord> dataFileReader =
        new DataFileReader<>(file, new GenericDatumReader<>())) {
      record = dataFileReader.next();
    }

    JsonNode withSortKeys =
        mapper.readTree(
            FormatDatastreamRecordToJson.create()
                .withSortKeys(true)
                .apply(record)
                .getOriginalPayload());
    assertEquals("mysql", withSortKeys.get("_metadata_source_type").asText());
    assertEquals(MYSQL_NUMBERS_SORT_KEYS, withSortKeys.get("_metadata_sort_keys").toString());

    JsonNode withoutSortKeys =
        mapper.readTree(FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload());
    assertFalse(withoutSortKeys.has("_metadata_sort_keys"));
  }

  @Test
  public void testSortKeysElementTypes() throws IOException {
    // Avro long/int -> JSON integer, double -> JSON number, boolean -> JSON boolean,
    // Utf8/String -> JSON string, null -> JSON null (same as the JSON-file converter).
    GenericRecord record =
        buildRecordWithSortKeys(
            "mysql-cdc-binlog",
            Arrays.asList(
                1640410924408L, new Utf8("mysql-bin.000001"), 4, null, "0/23A81C8", 2.5d, true));

    JsonNode sortKeys =
        new ObjectMapper()
            .readTree(
                FormatDatastreamRecordToJson.create()
                    .withSortKeys(true)
                    .apply(record)
                    .getOriginalPayload())
            .get("_metadata_sort_keys");

    assertTrue(sortKeys.isArray());
    assertEquals(
        "[1640410924408,\"mysql-bin.000001\",4,null,\"0/23A81C8\",2.5,true]", sortKeys.toString());
    assertTrue(sortKeys.get(2).isIntegralNumber());
    assertTrue(sortKeys.get(3).isNull());
    assertTrue(sortKeys.get(5).isDouble());
    assertTrue(sortKeys.get(6).isBoolean());
  }

  @Test
  public void testSortKeysMissing() throws IOException {
    GenericRecord record = buildRecordWithSortKeys("mysql-cdc-binlog", null);
    JsonNode output =
        new ObjectMapper()
            .readTree(
                FormatDatastreamRecordToJson.create()
                    .withSortKeys(true)
                    .apply(record)
                    .getOriginalPayload());
    assertTrue(output.has("_metadata_sort_keys"));
    assertTrue(output.get("_metadata_sort_keys").isNull());
  }

  @Test
  public void testParseMySQLPeoplePrimaryKeys() throws IOException, URISyntaxException {
    URL resource =
        getClass()
            .getClassLoader()
            .getResource("FormatDatastreamRecordToJsonTest/mysql_people_test.avro");
    File file = new File(resource.toURI());
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
    DataFileReader<GenericRecord> dataFileReader = new DataFileReader<>(file, datumReader);

    GenericRecord record = dataFileReader.next();
    String jsonData = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    ObjectMapper mapper = new ObjectMapper();
    JsonNode changeEvent = mapper.readTree(jsonData);
    ((ObjectNode) changeEvent).remove(EVENT_UUID_KEY);
    ((ObjectNode) changeEvent).remove(EVENT_DATAFLOW_TIMESTAMP_KEY);
    assertEquals(EXPECTED_MYSQL_PEOPLE, changeEvent.toString());

    while (dataFileReader.hasNext()) {
      record = dataFileReader.next();
      FormatDatastreamRecordToJson.create().apply(record);
    }
  }

  @Test
  public void testParseMySQLNumbers() throws IOException, URISyntaxException {
    URL resource =
        getClass()
            .getClassLoader()
            .getResource("FormatDatastreamRecordToJsonTest/mysql_numbers_test.avro");
    File file = new File(resource.toURI());
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
    DataFileReader<GenericRecord> dataFileReader = new DataFileReader<>(file, datumReader);
    // mysql_numbers_test.avro has 2 records. We are interested in testing the second record
    dataFileReader.next();
    GenericRecord record = dataFileReader.next();
    String jsonData = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    ObjectMapper mapper = new ObjectMapper();
    JsonNode changeEvent = mapper.readTree(jsonData);
    ((ObjectNode) changeEvent).remove(EVENT_UUID_KEY);
    ((ObjectNode) changeEvent).remove(EVENT_DATAFLOW_TIMESTAMP_KEY);
    assertEquals(EXPECTED_NUMERIC_RECORD, changeEvent.toString());
  }

  @Test
  public void testPostgresByteArray() throws IOException, URISyntaxException {
    URL resource =
        getClass().getClassLoader().getResource("FormatDatastreamRecordToJsonTest/bytearray.avro");
    File file = new File(resource.toURI());
    DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
    DataFileReader<GenericRecord> dataFileReader = new DataFileReader<>(file, datumReader);
    GenericRecord record = dataFileReader.next();
    String jsonData = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    ObjectMapper mapper = new ObjectMapper();
    JsonNode changeEvent = mapper.readTree(jsonData);
    // The avro file contains binary_content: b'\xde\xad\xbe\xef', which is converted to
    // base64 encoded string by Jackson.
    assertEquals("3q2+7w==", changeEvent.get("binary_content").textValue());
  }

  @Test
  public void testHashRowId_valid() {
    assertEquals(0L, FormatDatastreamRecord.hashRowIdToInt("AAAAAAAA++++++++++"));
    assertEquals(1L, FormatDatastreamRecord.hashRowIdToInt("AAAAAAAA/+++++++++"));
    assertEquals(2L, FormatDatastreamRecord.hashRowIdToInt("ABCDE1230+++++++++"));
    assertEquals(1152921504606846975L, FormatDatastreamRecord.hashRowIdToInt("AAAAAAAAZZZZZZZZZZ"));
  }

  @Test
  public void testHashRowId_invalid() {
    assertEquals(-1L, FormatDatastreamRecord.hashRowIdToInt(""));
    assertEquals(-1L, FormatDatastreamRecord.hashRowIdToInt("ABCD"));
  }

  @Test
  public void testLogicalType_micros() {
    String fieldNameNegativeNumber = "logicDate-0001-01-01";
    String fieldNamePositiveNumber = "logicDate-1981-10-21";

    Schema fieldSchema = Mockito.mock(Schema.class);
    GenericRecord element = Mockito.mock(GenericRecord.class);
    Mockito.when(fieldSchema.getLogicalType()).thenReturn(LogicalTypes.timestampMicros());
    Mockito.when(element.get(fieldNameNegativeNumber)).thenReturn(-62135596800000000L);
    Mockito.when(element.get(fieldNamePositiveNumber)).thenReturn(375191111000000L);
    ObjectNode jsonObject = new ObjectNode(new JsonNodeFactory(true));

    FormatDatastreamRecordToJson.UnifiedTypesFormatter.handleLogicalFieldType(
        fieldNameNegativeNumber, fieldSchema, element, jsonObject);
    assertTrue(jsonObject.get(fieldNameNegativeNumber).asText().equals("0001-01-01T00:00:00Z"));
    FormatDatastreamRecordToJson.UnifiedTypesFormatter.handleLogicalFieldType(
        fieldNamePositiveNumber, fieldSchema, element, jsonObject);
    assertTrue(jsonObject.get(fieldNamePositiveNumber).asText().equals("1981-11-21T11:45:11Z"));
  }

  @Test
  public void testDatetimeRecord() {
    Schema schema =
        SchemaBuilder.builder()
            .record("datetime")
            .fields()
            .requiredInt("date")
            .requiredLong("time")
            .endRecord();
    ObjectNode jsonObject = new ObjectNode(new JsonNodeFactory(true));

    // 2026-08-27 (20692 days since the epoch) 14:19:26.713 (51566713000 micros of day).
    GenericData.Record record = new GenericData.Record(schema);
    record.put("date", 20692);
    record.put("time", 51566713000L);
    UnifiedTypesFormatter.handleDatastreamRecordType("dt", schema, record, jsonObject);
    assertEquals("2026-08-27T14:19:26.713Z", jsonObject.get("dt").asText());

    // Range boundaries of SQL Server datetime2 must not overflow or shift.
    GenericData.Record minRecord = new GenericData.Record(schema);
    minRecord.put("date", (int) LocalDate.of(1, 1, 1).toEpochDay());
    minRecord.put("time", 0L);
    UnifiedTypesFormatter.handleDatastreamRecordType("min", schema, minRecord, jsonObject);
    assertEquals("0001-01-01T00:00:00Z", jsonObject.get("min").asText());

    GenericData.Record maxRecord = new GenericData.Record(schema);
    maxRecord.put("date", (int) LocalDate.of(9999, 12, 31).toEpochDay());
    maxRecord.put("time", 86399999999L);
    UnifiedTypesFormatter.handleDatastreamRecordType("max", schema, maxRecord, jsonObject);
    assertEquals("9999-12-31T23:59:59.999999Z", jsonObject.get("max").asText());
  }

  @Test
  public void testTimestampTzRecordFullRangeNoOverflow() {
    Schema schema =
        SchemaBuilder.builder()
            .record("timestampTz")
            .fields()
            .requiredLong("timestamp")
            .requiredInt("offset")
            .endRecord();
    ObjectNode jsonObject = new ObjectNode(new JsonNodeFactory(true));

    // Post-2262 (would overflow signed 64-bit nanos if scaled directly via micros * 1000).
    GenericData.Record maxRecord = new GenericData.Record(schema);
    maxRecord.put(
        "timestamp",
        Instant.parse("9999-12-31T23:59:59Z").getEpochSecond() * 1_000_000L + 999_999L);
    maxRecord.put("offset", 0);
    UnifiedTypesFormatter.handleDatastreamRecordType("max", schema, maxRecord, jsonObject);
    assertEquals("9999-12-31T23:59:59.999999Z", jsonObject.get("max").asText());

    // Pre-1677 boundary.
    GenericData.Record minRecord = new GenericData.Record(schema);
    minRecord.put("timestamp", Instant.parse("0001-01-01T00:00:00Z").getEpochSecond() * 1_000_000L);
    minRecord.put("offset", 0);
    UnifiedTypesFormatter.handleDatastreamRecordType("min", schema, minRecord, jsonObject);
    assertEquals("0001-01-01T00:00:00Z", jsonObject.get("min").asText());

    // Pre-1970 negative fractional microseconds.
    GenericData.Record preEpochRecord = new GenericData.Record(schema);
    preEpochRecord.put("timestamp", -1_000_000L + 123_456L);
    preEpochRecord.put("offset", 0);
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "pre_epoch", schema, preEpochRecord, jsonObject);
    assertEquals("1969-12-31T23:59:59.123456Z", jsonObject.get("pre_epoch").asText());

    // Non-zero offsets (+05:30, +14:00, -05:00, -12:00) convert local wall-clock + offset to the
    // true UTC instant without overflowing at range boundaries.
    GenericData.Record positiveOffset = new GenericData.Record(schema);
    positiveOffset.put(
        "timestamp",
        Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L + 123_456L);
    positiveOffset.put("offset", 19_800_000); // +05:30 in millis
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "pos_offset", schema, positiveOffset, jsonObject);
    assertEquals("2024-01-15T05:00:45.123456Z", jsonObject.get("pos_offset").asText());

    GenericData.Record negativeOffset = new GenericData.Record(schema);
    negativeOffset.put(
        "timestamp",
        Instant.parse("2011-08-15T23:03:20Z").getEpochSecond() * 1_000_000L + 501_234L);
    negativeOffset.put("offset", -43_200_000); // -12:00 in millis
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "neg_offset", schema, negativeOffset, jsonObject);
    assertEquals("2011-08-16T11:03:20.501234Z", jsonObject.get("neg_offset").asText());

    GenericData.Record maxWithPositiveOffset = new GenericData.Record(schema);
    maxWithPositiveOffset.put(
        "timestamp",
        Instant.parse("9999-12-31T23:59:59Z").getEpochSecond() * 1_000_000L + 999_999L);
    maxWithPositiveOffset.put("offset", 50_400_000); // +14:00 in millis
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "max_pos_offset", schema, maxWithPositiveOffset, jsonObject);
    assertEquals("9999-12-31T09:59:59.999999Z", jsonObject.get("max_pos_offset").asText());

    GenericData.Record minWithNegativeOffset = new GenericData.Record(schema);
    minWithNegativeOffset.put(
        "timestamp", Instant.parse("0001-01-01T00:00:00Z").getEpochSecond() * 1_000_000L);
    minWithNegativeOffset.put("offset", -18_000_000); // -05:00 in millis
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "min_neg_offset", schema, minWithNegativeOffset, jsonObject);
    assertEquals("0001-01-01T05:00:00Z", jsonObject.get("min_neg_offset").asText());

    // Pre-1970 negative fractional microseconds with a non-zero offset.
    GenericData.Record preEpochWithOffset = new GenericData.Record(schema);
    preEpochWithOffset.put("timestamp", -1_000_000L + 123_456L);
    preEpochWithOffset.put("offset", 19_800_000); // +05:30 in millis
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "pre_epoch_offset", schema, preEpochWithOffset, jsonObject);
    assertEquals("1969-12-31T18:29:59.123456Z", jsonObject.get("pre_epoch_offset").asText());

    // Nullable offset set to null falls back to 0 (UTC).
    Schema nullableOffsetSchema =
        SchemaBuilder.builder()
            .record("timestampTz")
            .fields()
            .requiredLong("timestamp")
            .optionalInt("offset")
            .endRecord();
    GenericData.Record nullOffsetRecord = new GenericData.Record(nullableOffsetSchema);
    nullOffsetRecord.put(
        "timestamp", Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L);
    nullOffsetRecord.put("offset", null);
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "null_offset", nullableOffsetSchema, nullOffsetRecord, jsonObject);
    assertEquals("2024-01-15T10:30:45Z", jsonObject.get("null_offset").asText());

    // Long-typed offset is accepted via Number inference without ClassCastException.
    Schema longOffsetSchema =
        SchemaBuilder.builder()
            .record("timestampTz")
            .fields()
            .requiredLong("timestamp")
            .requiredLong("offset")
            .endRecord();
    GenericData.Record longOffsetRecord = new GenericData.Record(longOffsetSchema);
    longOffsetRecord.put(
        "timestamp", Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L);
    longOffsetRecord.put("offset", 19_800_000L); // +05:30 as Long
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "long_offset", longOffsetSchema, longOffsetRecord, jsonObject);
    assertEquals("2024-01-15T05:00:45Z", jsonObject.get("long_offset").asText());
  }

  @Test
  public void testIntervalNano() throws JsonProcessingException {

    ObjectNode objectNode = new ObjectNode(new JsonNodeFactory(true));

    /* Basic Test. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "basic",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(1000L, 1000L, 3890L, 25L, 331L, 12L, 9L),
        objectNode);

    /* Test with any field set as null gets treated as 0. */

    UnifiedTypesFormatter.handleDatastreamRecordType(
        "null_minute",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(1000L, 1000L, 3890L, 25L, null, 12L, 9L),
        objectNode);

    /* Basic test for negative field. */

    UnifiedTypesFormatter.handleDatastreamRecordType(
        "neg_field_basic",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(1000L, -1000L, 3890L, 25L, 31L, 12L, 9L),
        objectNode);

    /* Test that negative nanos subtract from the fractional seconds, for example 12 Seconds -1 Nanos becomes 11.999999991s. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "neg_fractional_seconds",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(1000L, 31L, 3890L, 25L, 31L, 12L, -9L),
        objectNode);

    /* Test 0 interval. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "zero_interval",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 0L, 0L),
        objectNode);

    /* Test almost zero interval with only nanos set. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "one_nano_interval",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 0L, 1L),
        objectNode);
    /* Test with large values. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "large_values",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(
            2147483647L, 11L, 2147483647L, 2147483647L, 2147483647L, 2147483647L, 999999999L),
        objectNode);

    /* Test with large negative values. */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "large_negative_values",
        generateIntervalNanosSchema(),
        generateIntervalNanosRecord(
            -2147483647L,
            -11L,
            -2147483647L,
            -2147483647L,
            -2147483647L,
            -2147483647L,
            -999999999L),
        objectNode);
    String expected =
        "{\"basic\":\"P1000Y1000M3890DT30H31M12.000000009S\","
            + "\"null_minute\":\"P1000Y1000M3890DT25H12.000000009S\","
            + "\"neg_field_basic\":\"P1000Y-1000M3890DT25H31M12.000000009S\","
            + "\"neg_fractional_seconds\":\"P1000Y31M3890DT25H31M11.999999991S\","
            + "\"zero_interval\":\"P0D\","
            + "\"one_nano_interval\":\"P0DT0.000000001S\","
            + "\"large_values\":\"P2147483647Y11M2147483647DT2183871564H21M7.999999999S\","
            + "\"large_negative_values\":\"P-2147483647Y-11M-2147483647DT-2183871564H-21M-7.999999999S\"}";
    assertEquals(expected, new ObjectMapper().writeValueAsString(objectNode));
  }

  @Test
  public void testInterval() throws JsonProcessingException {
    ObjectNode objectNode = new ObjectNode(new JsonNodeFactory(true));

    /* Basic Test: 1 month, 26 hours (1 day + 2 hours), 3000000 micros (3 seconds) */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "basic", generateIntervalSchema(), generateIntervalRecord(1, 26, 3000000L), objectNode);

    /* Zero interval */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "zero_interval", generateIntervalSchema(), generateIntervalRecord(0, 0, 0L), objectNode);

    /* Only months */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "only_months", generateIntervalSchema(), generateIntervalRecord(12, 0, 0L), objectNode);

    /* Only time (5 hours + 123456 micros = 5H0.123456S) */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "only_time", generateIntervalSchema(), generateIntervalRecord(0, 5, 123456L), objectNode);

    /* Negative interval (-1 month, -26 hours = -1 day - 2 hours, -3000000 micros = -3 seconds) */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "neg_basic",
        generateIntervalSchema(),
        generateIntervalRecord(-1, -26, -3000000L),
        objectNode);

    String expected =
        "{\"basic\":\"P1M1DT2H3S\","
            + "\"zero_interval\":\"PT0S\","
            + "\"only_months\":\"P1Y\","
            + "\"only_time\":\"PT5H0.123456S\","
            + "\"neg_basic\":\"P-1M-1DT-2H-3S\"}";
    assertEquals(expected, new ObjectMapper().writeValueAsString(objectNode));
  }

  @Test
  public void testTimeTz() throws JsonProcessingException {
    ObjectNode objectNode = new ObjectNode(new JsonNodeFactory(true));

    /* Basic Test: 23:59:59 + 10 hours offset */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "basic", generateTimeTzSchema(), generateTimeTzRecord(86399000000L, 36000000), objectNode);

    /* Negative offset: 12:30:00 - 5 hours offset */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "neg_offset",
        generateTimeTzSchema(),
        generateTimeTzRecord(45000000000L, -18000000),
        objectNode);

    /* Zero offset (UTC): 08:00:00Z */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "utc", generateTimeTzSchema(), generateTimeTzRecord(28800000000L, 0), objectNode);

    /* 24:00:00 special case */
    UnifiedTypesFormatter.handleDatastreamRecordType(
        "max_time",
        generateTimeTzSchema(),
        generateTimeTzRecord(86400000000L, 36000000),
        objectNode);

    String expected =
        "{\"basic\":\"23:59:59+10:00\","
            + "\"neg_offset\":\"12:30:00-05:00\","
            + "\"utc\":\"08:00:00Z\","
            + "\"max_time\":\"24:00:00+10:00\"}";
    assertEquals(expected, new ObjectMapper().writeValueAsString(objectNode));
  }

  @Test
  public void testGetPrimaryKeys_primaryKeysField() throws IOException {
    Schema arraySchema = Schema.createArray(Schema.create(Schema.Type.STRING));
    Schema sourceMetadataSchema =
        SchemaBuilder.record("source_metadata_pk")
            .fields()
            .name("schema")
            .type()
            .stringType()
            .noDefault()
            .name("database")
            .type()
            .stringType()
            .noDefault()
            .name("table")
            .type()
            .stringType()
            .noDefault()
            .name("change_type")
            .type()
            .stringType()
            .noDefault()
            .name("is_deleted")
            .type()
            .booleanType()
            .noDefault()
            .name("primary_keys")
            .type(arraySchema)
            .noDefault()
            .endRecord();
    GenericRecord sourceMetadata = new GenericData.Record(sourceMetadataSchema);
    sourceMetadata.put("schema", "mydb");
    sourceMetadata.put("database", "mydb");
    sourceMetadata.put("table", "users");
    sourceMetadata.put("change_type", "INSERT");
    sourceMetadata.put("is_deleted", false);
    sourceMetadata.put("primary_keys", new GenericData.Array<>(arraySchema, List.of("id")));

    GenericRecord record = buildOuterRecord(sourceMetadata, "mysql-cdc-binlog");
    String json = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    JsonNode output = new ObjectMapper().readTree(json);

    assertEquals("[\"id\"]", output.get("_metadata_primary_keys").toString());
  }

  @Test
  public void testGetPrimaryKeys_sqlServerReplicationIndexFallback() throws IOException {
    Schema arraySchema = Schema.createArray(Schema.create(Schema.Type.STRING));
    Schema sourceMetadataSchema =
        SchemaBuilder.record("source_metadata_ri")
            .fields()
            .name("schema")
            .type()
            .stringType()
            .noDefault()
            .name("table")
            .type()
            .stringType()
            .noDefault()
            .name("change_type")
            .type()
            .stringType()
            .noDefault()
            .name("is_deleted")
            .type()
            .booleanType()
            .noDefault()
            .name("replication_index")
            .type(arraySchema)
            .noDefault()
            .endRecord();
    GenericRecord sourceMetadata = new GenericData.Record(sourceMetadataSchema);
    sourceMetadata.put("schema", "dbo");
    sourceMetadata.put("table", "orders");
    sourceMetadata.put("change_type", "INSERT");
    sourceMetadata.put("is_deleted", false);
    sourceMetadata.put(
        "replication_index", new GenericData.Array<>(arraySchema, List.of("order_id")));

    GenericRecord record = buildOuterRecord(sourceMetadata, "sqlserver-cdc-logbased");
    String json = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    JsonNode output = new ObjectMapper().readTree(json);

    assertEquals("[\"order_id\"]", output.get("_metadata_primary_keys").toString());
  }

  @Test
  public void testGetPrimaryKeys_nullWhenNeitherFieldPresent() throws IOException {
    Schema sourceMetadataSchema =
        SchemaBuilder.record("source_metadata_none")
            .fields()
            .name("schema")
            .type()
            .stringType()
            .noDefault()
            .name("table")
            .type()
            .stringType()
            .noDefault()
            .name("change_type")
            .type()
            .stringType()
            .noDefault()
            .name("is_deleted")
            .type()
            .booleanType()
            .noDefault()
            .endRecord();
    GenericRecord sourceMetadata = new GenericData.Record(sourceMetadataSchema);
    sourceMetadata.put("schema", "HR");
    sourceMetadata.put("table", "employees");
    sourceMetadata.put("change_type", "INSERT");
    sourceMetadata.put("is_deleted", false);

    GenericRecord record = buildOuterRecord(sourceMetadata, "oracle-dump");
    String json = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    JsonNode output = new ObjectMapper().readTree(json);

    assertTrue(output.get("_metadata_primary_keys").isNull());
  }

  @Test
  public void testGetPrimaryKeys_prefersPrimaryKeysWhenBothPresent() throws IOException {
    Schema arraySchema = Schema.createArray(Schema.create(Schema.Type.STRING));
    Schema sourceMetadataSchema =
        SchemaBuilder.record("source_metadata_both")
            .fields()
            .name("schema")
            .type()
            .stringType()
            .noDefault()
            .name("database")
            .type()
            .stringType()
            .noDefault()
            .name("table")
            .type()
            .stringType()
            .noDefault()
            .name("change_type")
            .type()
            .stringType()
            .noDefault()
            .name("is_deleted")
            .type()
            .booleanType()
            .noDefault()
            .name("primary_keys")
            .type(arraySchema)
            .noDefault()
            .name("replication_index")
            .type(arraySchema)
            .noDefault()
            .endRecord();
    GenericRecord sourceMetadata = new GenericData.Record(sourceMetadataSchema);
    sourceMetadata.put("schema", "dbo");
    sourceMetadata.put("database", "dbo");
    sourceMetadata.put("table", "items");
    sourceMetadata.put("change_type", "UPDATE");
    sourceMetadata.put("is_deleted", false);
    sourceMetadata.put("primary_keys", new GenericData.Array<>(arraySchema, List.of("id")));
    sourceMetadata.put(
        "replication_index", new GenericData.Array<>(arraySchema, List.of("repl_col")));

    GenericRecord record = buildOuterRecord(sourceMetadata, "mysql-cdc-binlog");
    String json = FormatDatastreamRecordToJson.create().apply(record).getOriginalPayload();
    JsonNode output = new ObjectMapper().readTree(json);

    assertEquals("[\"id\"]", output.get("_metadata_primary_keys").toString());
  }

  private GenericRecord generateIntervalNanosRecord(
      Long years, Long months, Long days, Long hours, Long minutes, Long seconds, Long nanos) {

    GenericRecord genericRecord = new GenericData.Record(generateIntervalNanosSchema());
    genericRecord.put("years", years);
    genericRecord.put("months", months);
    genericRecord.put("days", days);
    genericRecord.put("hours", hours);
    genericRecord.put("minutes", minutes);
    genericRecord.put("seconds", seconds);
    genericRecord.put("nanos", nanos);
    return genericRecord;
  }

  private Schema generateIntervalNanosSchema() {

    return SchemaBuilder.builder()
        .record("intervalNano")
        .fields()
        .name("years")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("months")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("days")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("hours")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("minutes")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("seconds")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("nanos")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .endRecord();
  }

  /**
   * Builds a Datastream-like record with the given {@code sort_keys} (items: null, string, long,
   * double or boolean), or without a {@code sort_keys} field if {@code sortKeys} is null.
   */
  private GenericRecord buildRecordWithSortKeys(String readMethod, List<Object> sortKeys) {
    Schema stringArray = Schema.createArray(Schema.create(Schema.Type.STRING));
    Schema sourceMetadataSchema =
        SchemaBuilder.record("source_metadata_sk")
            .fields()
            .requiredString("database")
            .requiredString("table")
            .requiredString("change_type")
            .requiredBoolean("is_deleted")
            .name("primary_keys")
            .type(stringArray)
            .noDefault()
            .endRecord();
    GenericRecord sourceMetadata = new GenericData.Record(sourceMetadataSchema);
    sourceMetadata.put("database", "mydb");
    sourceMetadata.put("table", "users");
    sourceMetadata.put("change_type", "INSERT");
    sourceMetadata.put("is_deleted", false);
    sourceMetadata.put("primary_keys", new GenericData.Array<>(stringArray, List.of("id")));
    Schema payloadSchema = SchemaBuilder.record("payload_sk").fields().endRecord();
    Schema sortKeysSchema =
        Schema.createArray(
            Schema.createUnion(
                Schema.create(Schema.Type.NULL),
                Schema.create(Schema.Type.STRING),
                Schema.create(Schema.Type.LONG),
                Schema.create(Schema.Type.DOUBLE),
                Schema.create(Schema.Type.BOOLEAN)));

    SchemaBuilder.FieldAssembler<Schema> fields =
        SchemaBuilder.record("record_sk")
            .fields()
            .requiredString("stream_name")
            .requiredLong("read_timestamp")
            .requiredLong("source_timestamp")
            .requiredString("read_method")
            .name("source_metadata")
            .type(sourceMetadataSchema)
            .noDefault()
            .name("payload")
            .type(payloadSchema)
            .noDefault();
    if (sortKeys != null) {
      fields = fields.name("sort_keys").type(sortKeysSchema).noDefault();
    }
    GenericRecord record = new GenericData.Record(fields.endRecord());
    record.put("stream_name", "test-stream");
    record.put("read_timestamp", 1000000L);
    record.put("source_timestamp", 1000000L);
    record.put("read_method", readMethod);
    record.put("source_metadata", sourceMetadata);
    record.put("payload", new GenericData.Record(payloadSchema));
    if (sortKeys != null) {
      record.put("sort_keys", new GenericData.Array<>(sortKeysSchema, sortKeys));
    }
    return record;
  }

  private GenericRecord buildOuterRecord(GenericRecord sourceMetadata, String readMethod) {
    Schema payloadSchema = SchemaBuilder.record("payload").fields().endRecord();
    GenericRecord payload = new GenericData.Record(payloadSchema);

    Schema outerSchema =
        SchemaBuilder.record("test_record")
            .fields()
            .name("stream_name")
            .type()
            .stringType()
            .noDefault()
            .name("read_timestamp")
            .type()
            .longType()
            .noDefault()
            .name("source_timestamp")
            .type()
            .longType()
            .noDefault()
            .name("read_method")
            .type()
            .stringType()
            .noDefault()
            .name("source_metadata")
            .type(sourceMetadata.getSchema())
            .noDefault()
            .name("payload")
            .type(payloadSchema)
            .noDefault()
            .endRecord();

    GenericRecord record = new GenericData.Record(outerSchema);
    record.put("stream_name", "test-stream");
    record.put("read_timestamp", 1000000L);
    record.put("source_timestamp", 1000000L);
    record.put("read_method", readMethod);
    record.put("source_metadata", sourceMetadata);
    record.put("payload", payload);
    return record;
  }

  private GenericRecord generateIntervalRecord(Integer months, Integer hours, Long micros) {
    GenericRecord genericRecord = new GenericData.Record(generateIntervalSchema());
    genericRecord.put("months", months);
    genericRecord.put("hours", hours);
    genericRecord.put("micros", micros);
    return genericRecord;
  }

  private Schema generateIntervalSchema() {
    return SchemaBuilder.builder()
        .record("interval")
        .fields()
        .name("months")
        .type(SchemaBuilder.builder().intType())
        .withDefault(0)
        .name("hours")
        .type(SchemaBuilder.builder().intType())
        .withDefault(0)
        .name("micros")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .endRecord();
  }

  private GenericRecord generateTimeTzRecord(Long time, Integer offset) {
    GenericRecord genericRecord = new GenericData.Record(generateTimeTzSchema());
    genericRecord.put("time", time);
    genericRecord.put("offset", offset);
    return genericRecord;
  }

  private Schema generateTimeTzSchema() {
    return SchemaBuilder.builder()
        .record("timeTz")
        .fields()
        .name("time")
        .type(SchemaBuilder.builder().longType())
        .withDefault(0L)
        .name("offset")
        .type(SchemaBuilder.builder().intType())
        .withDefault(0)
        .endRecord();
  }
}
