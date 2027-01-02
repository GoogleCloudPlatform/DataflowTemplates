/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.spanner.migrations.avro;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.annotations.cassandra.CassandraAnnotations;
import com.google.cloud.teleport.v2.spanner.exceptions.InvalidTransformationException;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SessionBasedMapper;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.spanner.utils.ISpannerMigrationTransformer;
import com.google.cloud.teleport.v2.spanner.utils.MigrationTransformationRequest;
import com.google.cloud.teleport.v2.spanner.utils.MigrationTransformationResponse;
import com.google.common.collect.ImmutableList;
import com.google.common.io.Resources;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.commons.collections4.map.HashedMap;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class GenericRecordTypeConvertorTest {

  public Schema getLogicalTypesSchema() {
    // Create schema types with LogicalTypes
    Schema dateType = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema decimalType = LogicalTypes.decimal(4, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema timeMicrosType = LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
    Schema timeMillisType = LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
    Schema timestampMicrosType =
        LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
    Schema timestampMillisType =
        LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Schema jsonType =
        new LogicalType(GenericRecordTypeConvertor.CustomAvroTypes.JSON)
            .addToSchema(SchemaBuilder.builder().stringType());
    Schema numberType =
        new LogicalType(GenericRecordTypeConvertor.CustomAvroTypes.NUMBER)
            .addToSchema(SchemaBuilder.builder().stringType());
    Schema varcharType =
        new LogicalType(GenericRecordTypeConvertor.CustomAvroTypes.VARCHAR)
            .addToSchema(SchemaBuilder.builder().stringType());
    Schema timeIntervalType =
        new LogicalType(GenericRecordTypeConvertor.CustomAvroTypes.TIME_INTERVAL)
            .addToSchema(SchemaBuilder.builder().longType());
    Schema unsupportedType =
        new LogicalType(GenericRecordTypeConvertor.CustomAvroTypes.UNSUPPORTED)
            .addToSchema(SchemaBuilder.builder().nullType());

    // Build the schema using the created types
    return SchemaBuilder.record("logicalTypes")
        .namespace("com.test.schema")
        .fields()
        .name("date_col")
        .type(dateType)
        .noDefault()
        .name("decimal_col")
        .type(decimalType)
        .noDefault()
        .name("time_micros_col")
        .type(timeMicrosType)
        .noDefault()
        .name("time_micros_max_col")
        .type(timeMicrosType)
        .noDefault()
        .name("time_tz_col")
        .type(AvroTestingHelper.TIMETZ_SCHEMA)
        .noDefault()
        .name("time_tz_max_col")
        .type(AvroTestingHelper.TIMETZ_SCHEMA)
        .noDefault()
        .name("time_millis_col")
        .type(timeMillisType)
        .noDefault()
        .name("timestamp_micros_col")
        .type(timestampMicrosType)
        .noDefault()
        .name("timestamp_millis_col")
        .type(timestampMillisType)
        .noDefault()
        .name("json_col")
        .type(jsonType)
        .noDefault()
        .name("number_col")
        .type(numberType)
        .noDefault()
        .name("varchar_col")
        .type(varcharType)
        .noDefault()
        .name("time_interval_col")
        .type(timeIntervalType)
        .noDefault()
        .name("simple_array_col")
        .type(SchemaBuilder.builder().array().items(SchemaBuilder.builder().stringType()))
        .noDefault()
        .name("unsupported_col")
        .type(unsupportedType)
        .noDefault()
        .endRecord();
  }

  public Schema unionNullType(Schema schema) {
    return SchemaBuilder.builder().unionOf().nullType().and().type(schema).endUnion();
  }

  public Schema getAllSpannerTypesSchema() {
    Schema decimalType =
        unionNullType(LogicalTypes.decimal(5, 2).addToSchema(Schema.create(Schema.Type.BYTES)));
    Schema dateType =
        unionNullType(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)));
    Schema timestampType =
        unionNullType(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)));
    return SchemaBuilder.record("all_types")
        .namespace("com.test.schema")
        .fields()
        .name("bool_col")
        .type(unionNullType(Schema.create(Schema.Type.BOOLEAN)))
        .noDefault()
        .name("int_col")
        .type(unionNullType(Schema.create(Schema.Type.LONG)))
        .noDefault()
        .name("float_col")
        .type(unionNullType(Schema.create(Schema.Type.DOUBLE)))
        .noDefault()
        .name("string_col")
        .type(unionNullType(Schema.create(Schema.Type.STRING)))
        .noDefault()
        .name("numeric_col")
        .type(decimalType)
        .noDefault()
        .name("bytes_col")
        .type(unionNullType(Schema.create(Schema.Type.BYTES)))
        .noDefault()
        .name("timestamp_col")
        .type(timestampType)
        .noDefault()
        .name("date_col")
        .type(dateType)
        .noDefault()
        .name("simple_array_col")
        .type(unionNullType(SchemaBuilder.array().items(SchemaBuilder.builder().stringType())))
        .noDefault()
        .endRecord();
  }

  @Test
  public void testHandleLogicalFieldType() {
    Schema avroSchema = getLogicalTypesSchema();

    GenericRecord genericRecord = new GenericData.Record(avroSchema);
    genericRecord.put("date_col", 738991);
    genericRecord.put(
        "decimal_col", ByteBuffer.wrap(new BigDecimal("12.34").unscaledValue().toByteArray()));
    genericRecord.put("time_micros_col", 48035000000L);
    genericRecord.put("time_micros_max_col", 86400000000L);

    genericRecord.put("time_tz_col", AvroTestingHelper.createTimeTzRecord(86399000000L, 36000000));

    genericRecord.put(
        "time_tz_max_col", AvroTestingHelper.createTimeTzRecord(86400000000L, -19800000));

    genericRecord.put("time_millis_col", 48035000);
    genericRecord.put("timestamp_micros_col", 1602599400056483L);
    genericRecord.put("timestamp_millis_col", 1602599400056L);
    genericRecord.put("json_col", "{\"k1\":\"476F6F676C65\"}");
    genericRecord.put("number_col", "289452");
    genericRecord.put("varchar_col", "Hellogcds");
    genericRecord.put("time_interval_col", -3020398999999L);
    genericRecord.put("unsupported_col", null);

    String col = "date_col";
    String result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test date_col conversion: ", "3993-04-16", result);

    col = "decimal_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test decimal_col conversion: ", "12.34", result);

    col = "time_micros_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test time_micros_col conversion: ", "PT13H20M35S", result);

    col = "time_micros_max_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test time_micros_max_col conversion: ", "PT24H", result);

    col = "time_tz_col";
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            col,
            (org.apache.avro.generic.GenericRecord) genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema());
    assertEquals("Test time_tz_col conversion: ", "23:59:59+10:00", result);

    col = "time_tz_max_col";
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            col,
            (org.apache.avro.generic.GenericRecord) genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema());
    assertEquals("Test time_tz_max_col conversion: ", "24:00:00-05:30", result);

    col = "time_millis_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test time_millis_col conversion: ", "13:20:35", result);

    col = "timestamp_micros_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test timestamp_micros_col conversion: ", "2020-10-13T14:30:00.056483Z", result);

    col = "timestamp_millis_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test timestamp_millis_col conversion: ", "2020-10-13T14:30:00.056Z", result);

    col = "json_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test json_col conversion: ", "{\"k1\":\"476F6F676C65\"}", result);

    col = "json_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col, genericRecord.get(col), genericRecord.getSchema().getField(col).schema(), null);
    assertEquals("Test json_col conversion: ", "{\"k1\":\"476F6F676C65\"}", result);

    col = "json_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotation("cassandra_type='map<string,blob>'"));
    assertEquals("Test json_col conversion with map annotation: ", "{\"k1\":\"R29vZ2xl\"}", result);

    col = "number_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test number_col conversion: ", "289452", result);

    col = "varchar_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test varchar_col conversion: ", "Hellogcds", result);

    col = "time_interval_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test time_interval_col conversion: ", "-838:59:58.999999", result);

    col = "unsupported_col";
    result =
        GenericRecordTypeConvertor.handleLogicalFieldType(
            col,
            genericRecord.get(col),
            genericRecord.getSchema().getField(col).schema(),
            getTestCassandraAnnotationNone());
    assertEquals("Test unsupported_col conversion: ", null, result);
  }

  @Test
  public void testGetObjectMapValueForArrayFieldValue() {
    assertThat(
            GenericRecordTypeConvertor.getObjectMapValueForArrayFieldValue(
                null,
                SchemaBuilder.array().items(SchemaBuilder.builder().booleanType()),
                "testFiled",
                getTestCassandraAnnotationNone()))
        .isEqualTo(null);

    assertThat(
            GenericRecordTypeConvertor.getObjectMapValueForArrayFieldValue(
                new Boolean[] {true, false},
                SchemaBuilder.array().items(SchemaBuilder.builder().booleanType()),
                "testFiled",
                getTestCassandraAnnotationNone()))
        .isEqualTo(new Boolean[] {true, false});

    assertThat(
            GenericRecordTypeConvertor.getObjectMapValueForArrayFieldValue(
                new Long[] {1739976709018L},
                SchemaBuilder.array()
                    .items(
                        LogicalTypes.timestampMillis()
                            .addToSchema(Schema.create(Schema.Type.LONG))),
                "testFiled",
                getTestCassandraAnnotationNone()))
        .isEqualTo(new String[] {"2025-02-19T14:51:49.018Z"});

    assertThat(
            GenericRecordTypeConvertor.getObjectMapValueForArrayFieldValue(
                ImmutableList.of(1739976709018L),
                SchemaBuilder.array()
                    .items(
                        LogicalTypes.timestampMillis()
                            .addToSchema(Schema.create(Schema.Type.LONG))),
                "testFiled",
                getTestCassandraAnnotationNone()))
        .isEqualTo(new String[] {"2025-02-19T14:51:49.018Z"});
    assertThat(
            GenericRecordTypeConvertor.getObjectMapValueForArrayFieldValue(
                new GenericRecord[] {
                  AvroTestingHelper.createTimestampTzRecord(1602599400056483L, 3600000), null
                },
                SchemaBuilder.array().items(AvroTestingHelper.TIMESTAMPTZ_SCHEMA),
                "testFiled",
                getTestCassandraAnnotationNone()))
        .isEqualTo(new String[] {"2020-10-13T13:30:00.056483Z", null});
  }

  @Test
  public void testTimestampLogicalTypeLimits() {
    Map<Long, String> testCases = new HashMap<>();
    testCases.put(1602599400056483L, "2020-10-13T14:30:00.056483Z"); // Original case
    testCases.put(-62135596800000000L, "0001-01-01T00:00:00Z"); // Min timestamp
    testCases.put(253402300799999999L, "9999-12-31T23:59:59.999999Z"); // Max timestamp
    testCases.put(-30610224000000000L, "1000-01-01T00:00:00Z");
    testCases.put(253402214400000000L, "9999-12-31T00:00:00Z");
    testCases.put(70678915200000000L, "4209-09-23T00:00:00Z");
    testCases.put(96038611200000000L, "5013-05-06T00:00:00Z");
    testCases.put(-47749305600000000L, "0456-11-19T00:00:00Z");
    testCases.put(-62098444800000000L, "0002-03-07T00:00:00Z");
    testCases.put(56074229063257557L, "3746-12-03T06:44:23.257557Z");
    testCases.put(-57549851159000000L, "0146-04-26T18:14:01Z");
    testCases.put(-1_000_000L + 123_456L, "1969-12-31T23:59:59.123456Z");
    testCases.put(
        Instant.parse("0001-01-01T00:00:00Z").getEpochSecond() * 1_000_000L + 123_456L,
        "0001-01-01T00:00:00.123456Z");

    for (Map.Entry<Long, String> entry : testCases.entrySet()) {
      String result =
          GenericRecordTypeConvertor.handleLogicalFieldType(
              "timestamp_micros_col",
              entry.getKey(),
              LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)),
              getTestCassandraAnnotationNone());
      assertEquals("Test timestamp for epoch " + entry.getKey() + ": ", entry.getValue(), result);
    }
  }

  @Test
  public void testHandleLogicalFieldType_nullInput() {
    assertNull(
        GenericRecordTypeConvertor.handleLogicalFieldType(
            "col", null, SchemaBuilder.builder().stringType(), getTestCassandraAnnotationNone()));
  }

  @Test(expected = UnsupportedOperationException.class)
  public void testHandleLogicalFieldType_unsupportedLogicalType() {
    GenericRecordTypeConvertor.handleLogicalFieldType(
        "col", "test", SchemaBuilder.builder().stringType(), getTestCassandraAnnotationNone());
  }

  @Test
  public void testHandleRecordFieldType() {
    // Tests for timestampTz type (2020-10-13T14:30:00.056483+01:00 -> 13:30:00.056483Z).
    String result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "timestamp_with_time_zone_column",
            AvroTestingHelper.createTimestampTzRecord(1602599400056483L, 3600000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA);
    assertEquals("Test timestampTz conversion: ", "2020-10-13T13:30:00.056483Z", result);

    // Post-2262 and pre-1677 timestampTz values must not overflow signed 64-bit nanos.
    long maxMicros = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond() * 1_000_000L + 999_999L;
    assertEquals(
        "9999-12-31T23:59:59.999999Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "timestamp_with_time_zone_column",
            AvroTestingHelper.createTimestampTzRecord(maxMicros, 0),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    long minMicros = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond() * 1_000_000L;
    assertEquals(
        "0001-01-01T00:00:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "timestamp_with_time_zone_column",
            AvroTestingHelper.createTimestampTzRecord(minMicros, 0),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    long preEpochMicros = -1_000_000L + 123_456L; // 1969-12-31T23:59:59.123456Z
    assertEquals(
        "1969-12-31T23:59:59.123456Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "timestamp_with_time_zone_column",
            AvroTestingHelper.createTimestampTzRecord(preEpochMicros, 0),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    long pre1582Micros = Instant.parse("1582-10-04T00:00:00Z").getEpochSecond() * 1_000_000L;
    assertEquals(
        "1582-10-04T00:00:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "timestamp_with_time_zone_column",
            AvroTestingHelper.createTimestampTzRecord(pre1582Micros, 0),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Tests for datetime type.
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "date_time_column",
            AvroTestingHelper.createDatetimeRecord(20091, 31703699206L),
            AvroTestingHelper.DATETIME_SCHEMA);
    assertEquals("Test datetime conversion: ", "2025-01-03T08:48:23.699206Z", result);

    assertEquals(
        "1969-12-31T23:59:59.123456Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "date_time_column",
            AvroTestingHelper.createDatetimeRecord(
                (int) LocalDate.of(1969, 12, 31).toEpochDay(), 86_399_123_456L),
            AvroTestingHelper.DATETIME_SCHEMA));

    assertEquals(
        "0001-01-01T00:00:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "date_time_column",
            AvroTestingHelper.createDatetimeRecord((int) LocalDate.of(1, 1, 1).toEpochDay(), 0L),
            AvroTestingHelper.DATETIME_SCHEMA));

    assertEquals(
        "9999-12-31T23:59:59.999999Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "date_time_column",
            AvroTestingHelper.createDatetimeRecord(
                (int) LocalDate.of(9999, 12, 31).toEpochDay(), 86_399_999_999L),
            AvroTestingHelper.DATETIME_SCHEMA));

    // Tests for interval type.
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_column",
            AvroTestingHelper.createIntervalRecord(0, 12, 3590123456L),
            AvroTestingHelper.INTERVAL_SCHEMA);
    assertEquals("Test #1 interval conversion:", "PT12H59M50.123456S", result);

    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_column",
            AvroTestingHelper.createIntervalRecord(0, -12, -3590000000L),
            AvroTestingHelper.INTERVAL_SCHEMA);
    assertEquals("Test #2 interval conversion:", "PT-12H-59M-50S", result);

    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_column",
            AvroTestingHelper.createIntervalRecord(14, 36, 1500000000L),
            AvroTestingHelper.INTERVAL_SCHEMA);
    assertEquals("Test #3 interval conversion:", "P1Y2M1DT12H25M", result);

    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_column",
            AvroTestingHelper.createIntervalRecord(0, 0, 0L),
            AvroTestingHelper.INTERVAL_SCHEMA);
    assertEquals("Test #4 interval conversion:", "PT0S", result);

    // Test for unsupported type.
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            GenericRecordTypeConvertor.handleRecordFieldType(
                "unsupported_type_column",
                new GenericData.Record(AvroTestingHelper.UNSUPPORTED_SCHEMA),
                AvroTestingHelper.UNSUPPORTED_SCHEMA));
  }

  /**
   * Tests the handling of 1 primitive, 1 logical, 1 record and 1 array type in normal and
   * transformation path.
   */
  @Test
  public void testPrimitiveAndNonPrimitiveTypesHandling() throws InvalidTransformationException {
    final String tableName = "few_types";
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable(tableName)
            .column("booleanCol")
            .bool()
            .notNull()
            .endColumn()
            .column("intervalNanoCol")
            .string()
            .notNull()
            .endColumn()
            .column("timeStampCol")
            .timestamp()
            .endColumn()
            .column("booleanArrayCol")
            .type(Type.array(Type.bool()))
            .endColumn()
            .column("intervalNanoArrayCol")
            .type(Type.array(Type.string()))
            .notNull()
            .endColumn()
            .column("timeStampArrayCol")
            .type(Type.array(Type.timestamp()))
            .notNull()
            .endColumn()
            .endTable()
            .build();
    final ISchemaMapper schemaMapper = new IdentityMapper(ddl);
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(schemaMapper, "", null, null);
    /*
     * BooleanNull Column and BooelanNotNullColumn test avro schema which
     * is unioned with NUll and also columns that don't exist in Spanner DDL.
     */
    Schema payloadSchema =
        SchemaBuilder.record("payload")
            .fields()
            .name("booleanCol")
            .type(SchemaBuilder.builder().booleanType())
            .noDefault()
            .name("booleanNullCol")
            .type(SchemaBuilder.builder().unionOf().nullType().and().booleanType().endUnion())
            .noDefault()
            .name("booleanNotNullCol")
            .type(SchemaBuilder.builder().unionOf().nullType().and().booleanType().endUnion())
            .noDefault()
            .name("intervalNanoCol")
            .type(AvroTestingHelper.INTERVAL_NANOS_SCHEMA)
            .noDefault()
            .name("timeStampCol")
            .type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)))
            .noDefault()
            .name("booleanArrayCol")
            .type(SchemaBuilder.array().items(SchemaBuilder.builder().booleanType()))
            .noDefault()
            .name("intervalNanoArrayCol")
            .type(SchemaBuilder.array().items(AvroTestingHelper.INTERVAL_NANOS_SCHEMA))
            .noDefault()
            .name("timeStampArrayCol")
            .type(
                SchemaBuilder.array()
                    .items(
                        LogicalTypes.timestampMillis()
                            .addToSchema(Schema.create(Schema.Type.LONG))))
            .noDefault()
            .endRecord();

    GenericRecord payload =
        new GenericRecordBuilder(payloadSchema)
            .set("booleanCol", true)
            .set("booleanNullCol", null)
            .set("booleanNotNullCol", false)
            .set(
                "intervalNanoCol",
                AvroTestingHelper.createIntervalNanosRecord(
                    1000L, 1000L, 3890L, 25L, 331L, 12L, 9L))
            .set("timeStampCol", 1602599400056L)
            .set("booleanArrayCol", new Boolean[] {true, false})
            .set(
                "intervalNanoArrayCol",
                new GenericRecord[] {
                  AvroTestingHelper.createIntervalNanosRecord(
                      1000L, 1000L, 3890L, 25L, 331L, 12L, 9L),
                  AvroTestingHelper.createIntervalNanosRecord(
                      1000L, 1000L, 3890L, 25L, 331L, 12L, 9L),
                  AvroTestingHelper.createIntervalNanosRecord(
                      1000L, 1000L, 3890L, 25L, null, 12L, 9L),
                })
            .set(
                "timeStampArrayCol",
                Arrays.stream((new Long[] {1602599400056L, null})).collect(Collectors.toList()))
            .build();
    ArrayList<Timestamp> expectedTimeStampArray = new ArrayList<>();
    expectedTimeStampArray.add(Timestamp.parseTimestamp("2020-10-13T14:30:00.056000000Z"));
    expectedTimeStampArray.add(null);

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("booleanCol"),
                payloadSchema.getField("booleanCol").schema(),
                "booleanCol",
                Type.bool(),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.bool(true));
    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("booleanCol"), tableName, schemaMapper))
        .isEqualTo(true);

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("booleanNullCol"),
                payloadSchema.getField("booleanNullCol").schema(),
                "booleanNullCol",
                Type.bool(),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.bool(null));
    // Test Handling for DLQ path for Null.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("booleanNullCol"), tableName, schemaMapper))
        .isEqualTo(null);
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                null, payloadSchema.getField("booleanNullCol"), tableName, schemaMapper))
        .isEqualTo(null);
    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("booleanNotNullCol"),
                payloadSchema.getField("booleanNotNullCol").schema(),
                "booleanNotNullCol",
                Type.bool(),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.bool(false));
    // Test Handling for DLQ path for Null.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("booleanNotNullCol"), tableName, schemaMapper))
        .isEqualTo(false);

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("intervalNanoCol"),
                payloadSchema.getField("intervalNanoCol").schema(),
                "intervalNanoCol",
                Type.string(),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.string("P1083Y4M3890DT30H31M12.000000009S"));
    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("intervalNanoCol"), tableName, schemaMapper))
        .isEqualTo("P1083Y4M3890DT30H31M12.000000009S");

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("timeStampCol"),
                payloadSchema.getField("timeStampCol").schema(),
                "timeStampCol",
                Type.timestamp(),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2020-10-13T14:30:00.056000000Z")));
    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("timeStampCol"), tableName, schemaMapper))
        .isEqualTo("2020-10-13T14:30:00.056Z");

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("booleanArrayCol"),
                payloadSchema.getField("booleanArrayCol").schema(),
                "booleanArrayCol",
                Type.array(Type.bool()),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.boolArray(ImmutableList.of(true, false)));
    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("booleanArrayCol"), tableName, schemaMapper))
        .isEqualTo(ImmutableList.of(true, false).toArray());

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("intervalNanoArrayCol"),
                payloadSchema.getField("intervalNanoArrayCol").schema(),
                "intervalNanoCol",
                Type.array(Type.string()),
                getTestCassandraAnnotationNone()))
        .isEqualTo(
            Value.stringArray(
                ImmutableList.of(
                    "P1083Y4M3890DT30H31M12.000000009S",
                    "P1083Y4M3890DT30H31M12.000000009S",
                    "P1083Y4M3890DT25H12.000000009S")));
    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("intervalNanoArrayCol"), tableName, schemaMapper))
        .isEqualTo(
            ImmutableList.of(
                    "P1083Y4M3890DT30H31M12.000000009S",
                    "P1083Y4M3890DT30H31M12.000000009S",
                    "P1083Y4M3890DT25H12.000000009S")
                .toArray());

    assertThat(
            genericRecordTypeConvertor.getSpannerValue(
                payload.get("timeStampArrayCol"),
                payloadSchema.getField("timeStampArrayCol").schema(),
                "timeStampCol",
                Type.array(Type.timestamp()),
                getTestCassandraAnnotationNone()))
        .isEqualTo(Value.timestampArray(expectedTimeStampArray));

    // Test Handling for DLQ path.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("timeStampArrayCol"), tableName, schemaMapper))
        .isEqualTo(new String[] {"2020-10-13T14:30:00.056Z", null});

    /* Pass through for non-array types */
    assertThat(
            genericRecordTypeConvertor.handleArrayAvroTypes(
                42L,
                SchemaBuilder.builder().longType(),
                "primitive",
                getTestCassandraAnnotationNone()))
        .isEqualTo(42L);

    assertThat(genericRecordTypeConvertor.transformChangeEvent(payload, "few_types"))
        .isEqualTo(
            Map.of(
                "booleanCol",
                Value.bool(true),
                "intervalNanoCol",
                Value.string("P1083Y4M3890DT30H31M12.000000009S"),
                "timeStampCol",
                Value.timestamp(Timestamp.parseTimestamp("2020-10-13T14:30:00.056000000Z")),
                "booleanArrayCol",
                Value.boolArray(ImmutableList.of(true, false)),
                "intervalNanoArrayCol",
                Value.stringArray(
                    ImmutableList.of(
                        "P1083Y4M3890DT30H31M12.000000009S",
                        "P1083Y4M3890DT30H31M12.000000009S",
                        "P1083Y4M3890DT25H12.000000009S")),
                "timeStampArrayCol",
                Value.timestampArray(expectedTimeStampArray)));
  }

  @Test
  public void testDroppedColumnHandlingInCustomTransformation()
      throws InvalidTransformationException {
    final String tableName = "test_table";
    final ISchemaMapper schemaMapper = org.mockito.Mockito.mock(ISchemaMapper.class);

    org.mockito.Mockito.when(schemaMapper.getDialect())
        .thenReturn(com.google.cloud.spanner.Dialect.GOOGLE_STANDARD_SQL);
    org.mockito.Mockito.when(
            schemaMapper.getSpannerTableName(
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(tableName);
    org.mockito.Mockito.when(
            schemaMapper.getSpannerColumns(
                org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(ImmutableList.of("id"));

    org.mockito.Mockito.when(
            schemaMapper.getSpannerColumnName(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn("id");
    org.mockito.Mockito.when(
            schemaMapper.getSpannerColumnCassandraAnnotations(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(getTestCassandraAnnotationNone());
    org.mockito.Mockito.when(
            schemaMapper.getSpannerColumnType(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(Type.int64());

    org.mockito.Mockito.when(
            schemaMapper.getSpannerColumnName(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.eq("dropped_col")))
        .thenThrow(new java.util.NoSuchElementException("Dropped column"));

    ISpannerMigrationTransformer customTransformer =
        new ISpannerMigrationTransformer() {
          @Override
          public void init(String customParameters) {}

          @Override
          public MigrationTransformationResponse toSpannerRow(
              MigrationTransformationRequest request) {
            Map<String, Object> requestRow = request.getRequestRow();
            Map<String, Object> responseRow = new HashMap<>();
            if (requestRow.containsKey("dropped_col")) {
              responseRow.put("id", 100L);
            }
            return new MigrationTransformationResponse(responseRow, false);
          }

          @Override
          public MigrationTransformationResponse toSourceRow(
              MigrationTransformationRequest request) {
            return new MigrationTransformationResponse(new HashMap<>(), false);
          }

          @Override
          public MigrationTransformationResponse transformFailedSpannerMutation(
              MigrationTransformationRequest request) {
            return new MigrationTransformationResponse(new HashMap<>(), false);
          }
        };

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(schemaMapper, "", null, customTransformer);

    Schema payloadSchema =
        SchemaBuilder.record("payload")
            .fields()
            .name("id")
            .type(Schema.create(Schema.Type.LONG))
            .noDefault()
            .name("dropped_col")
            .type(Schema.create(Schema.Type.STRING))
            .noDefault()
            .endRecord();

    GenericRecord payload =
        new GenericRecordBuilder(payloadSchema)
            .set("id", 1L)
            .set("dropped_col", "some_value")
            .build();

    Map<String, Value> result = genericRecordTypeConvertor.transformChangeEvent(payload, tableName);

    assertThat(result.get("id")).isEqualTo(Value.int64(100L));
  }

  /*
   * Test conversion of Interval Nano to String for various cases.
   */
  @Test
  public void testIntervalNanos() {
    String result;

    /* Basic Test. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(1000L, 1000L, 3890L, 25L, 331L, 3672L, 9L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #1 interval nano conversion:", "P1083Y4M3890DT31H32M12.000000009S", result);

    /* Test with any field set as null gets treated as 0. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(1000L, 1000L, 3890L, 25L, null, 12L, 9L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #2 interval nano conversion with null minutes:",
        "P1083Y4M3890DT25H12.000000009S",
        result);

    /* Basic test for negative field. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(1000L, -1000L, 3890L, 25L, 31L, 12L, 9L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #3 interval nano conversion with negative months:",
        "P916Y8M3890DT25H31M12.000000009S",
        result);

    /* Test all negative */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(
                -1000L, -1000L, -3890L, -2L, -31L, -12L, -90L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #4 all fields are negative:", "P-1083Y-4M-3890DT-2H-31M-12.00000009S", result);

    /* Test that negative nanos subtract from the fractional seconds, for example 12 Seconds -1 Nanos becomes 11.999999991s. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(1000L, 31L, 3890L, 25L, 31L, 12L, -9L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #5 interval nano conversion with negative nanos:",
        "P1002Y7M3890DT25H31M11.999999991S",
        result);

    /* Test 0 interval. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #6 interval nano conversion with all zeros", "P0Y", result);

    /* Test almost zero interval with only nanos set. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 0L, 1L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #7 interval nano conversion with only nanos", "PT0.000000001S", result);
    /* Test with large values. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(
                2147483647L, 11L, 2147483647L, 2147483647L, 2147483647L, 2147483647L, 999999999L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #8 interval nano conversion with INT.MAX values",
        "P2147483647Y11M2147483647DT2183871564H21M7.999999999S",
        result);

    /* Test with large negative values. */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(
                -2147483647L,
                -11L,
                -2147483647L,
                -2147483647L,
                -2147483647L,
                -2147483647L,
                -999999999L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals(
        "Test #9 interval nano conversion with -INT.MAX values",
        "P-2147483647Y-11M-2147483647DT-2183871564H-21M-7.999999999S",
        result);

    /* Test with only year part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(1L, 0L, 0L, 0L, 0L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #10 interval nano conversion with only years", "P1Y", result);

    /* Test with only month part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, -1L, 0L, 0L, 0L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #11 interval nano conversion with only months", "P-1M", result);

    /* Test with only days part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 1L, 0L, 0L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #12 interval nano conversion with only days", "P1D", result);

    /* Test with only hours part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, -1L, 0L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #13 interval nano conversion with only hours", "PT-1H", result);

    /* Test with only minutes part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, 0L, 12L, 0L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #14 interval nano conversion with only minutes", "PT12M", result);

    /* Test with only seconds part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 1L, 0L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #15 interval nano conversion with only seconds", "PT1S", result);

    /* Test with only nanos part */
    result =
        GenericRecordTypeConvertor.handleRecordFieldType(
            "interval_nanos_column",
            AvroTestingHelper.createIntervalNanosRecord(0L, 0L, 0L, 0L, 0L, 0L, 100L),
            AvroTestingHelper.INTERVAL_NANOS_SCHEMA);
    assertEquals("Test #16 interval nano conversion with only nanos", "PT0.0000001S", result);
  }

  @Test
  public void testHandleRecordFieldType_nullInput() {
    assertNull(
        GenericRecordTypeConvertor.handleRecordFieldType(
            "col", null, SchemaBuilder.builder().stringType()));
  }

  static Ddl getIdentityDdl() {
    /* Creates DDL without any schema transformations.
     */
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("all_types")
            .column("bool_col")
            .bool()
            .notNull()
            .endColumn()
            .column("int_col")
            .int64()
            .notNull()
            .endColumn()
            .column("float_col")
            .float64()
            .endColumn()
            .column("string_col")
            .string()
            .size(10)
            .endColumn()
            .column("numeric_col")
            .numeric()
            .endColumn()
            .column("bytes_col")
            .bytes()
            .endColumn()
            .column("timestamp_col")
            .timestamp()
            .endColumn()
            .column("date_col")
            .date()
            .endColumn()
            .column("simple_array_col")
            .type(Type.array(Type.string()))
            .endColumn()
            .primaryKey()
            .asc("int_col")
            .end()
            .endTable()
            .build();
    return ddl;
  }

  @Test
  public void transformChangeEventTest_identityMapper() throws InvalidTransformationException {
    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("bool_col", true);
    genericRecord.put("int_col", 10);
    genericRecord.put("float_col", 10.34);
    genericRecord.put("string_col", "hello");
    genericRecord.put(
        "numeric_col", ByteBuffer.wrap(new BigDecimal("12.34").unscaledValue().toByteArray()));
    genericRecord.put("bytes_col", ByteBuffer.wrap(new byte[] {10, 20, 30}));
    genericRecord.put("timestamp_col", 1602599400056483L);
    genericRecord.put("date_col", 738991);
    genericRecord.put("simple_array_col", ImmutableList.of("G", "O", "O", "G").toArray());

    GenericRecord genericRecordAllNulls = new GenericData.Record(getAllSpannerTypesSchema());
    getAllSpannerTypesSchema().getFields().stream()
        .forEach(f -> genericRecordAllNulls.put(f.name(), null));

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(new IdentityMapper(getIdentityDdl()), "", null, null);
    Map<String, Value> actualWithoutCustomTransform =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");
    Map<String, Value> expected =
        Map.of(
            "bool_col",
            Value.bool(true),
            "int_col",
            Value.int64(10),
            "float_col",
            Value.float64(10.34),
            "string_col",
            Value.string("hello"),
            "numeric_col",
            Value.numeric(new BigDecimal("12.340000000")),
            "bytes_col",
            Value.bytes(ByteArray.copyFrom(new byte[] {10, 20, 30})),
            "timestamp_col",
            Value.timestamp(Timestamp.parseTimestamp("2020-10-13T14:30:00.056483Z")),
            "date_col",
            Value.date(com.google.cloud.Date.parseDate("3993-04-16")),
            "simple_array_col",
            Value.stringArray(ImmutableList.of("G", "O", "O", "G")));
    // Implementation Detail, the transform returns Spanner values, and Value.Null is not equal to
    // java null,
    // So simple transform for expected map to have null values does not work for us.
    Map<String, Value> expectedNulls =
        Map.of(
            "bool_col",
            Value.bool(null),
            "int_col",
            Value.int64(null),
            "float_col",
            Value.float64(null),
            "string_col",
            Value.string(null),
            "numeric_col",
            Value.numeric(null),
            "bytes_col",
            Value.bytes(null),
            "timestamp_col",
            Value.timestamp(null),
            "date_col",
            Value.date(null),
            "simple_array_col",
            Value.stringArray(null));
    Map<String, Value> actualWithCustomTransform =
        new GenericRecordTypeConvertor(
                new IdentityMapper(getIdentityDdl()),
                "",
                null,
                new TestCustomTransform(expected, false, false))
            .transformChangeEvent(genericRecord, "all_types");

    /* Checks that when there's no custom transform, output is as expected */
    assertEquals(expected, actualWithoutCustomTransform);

    /* Checks for the part of the code that supplies inputs to custom transforms */

    /* Check correct input map generated when using customTransform */
    assertEquals(expected, actualWithCustomTransform);

    /* Checks that if any fields is made null by the custom transform, we get output with values as Value.NULL */
    assertEquals(
        expectedNulls,
        new GenericRecordTypeConvertor(
                new IdentityMapper(getIdentityDdl()),
                "",
                null,
                new TestCustomTransform(expected, false, true))
            .transformChangeEvent(genericRecord, "all_types"));

    /* Checks that if event is filtered by the custom transform, output is null. */
    assertEquals(
        null,
        new GenericRecordTypeConvertor(
                new IdentityMapper(getIdentityDdl()),
                "",
                null,
                new TestCustomTransform(expected, true, false))
            .transformChangeEvent(genericRecord, "all_types"));

    /* Checks that if any field in generic record is null, we get custom transform input map entry with value as Value.NULL */
    assertEquals(
        expectedNulls,
        new GenericRecordTypeConvertor(
                new IdentityMapper(getIdentityDdl()),
                "",
                null,
                new TestCustomTransform(expected, false, false))
            .transformChangeEvent(genericRecordAllNulls, "all_types"));
  }

  @Test
  public void transformChangeEventTest_nullValues() throws InvalidTransformationException {
    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("bool_col", null);
    genericRecord.put("int_col", null);
    genericRecord.put("float_col", null);
    genericRecord.put("string_col", null);
    genericRecord.put("numeric_col", null);
    genericRecord.put("bytes_col", null);
    genericRecord.put("timestamp_col", null);
    genericRecord.put("date_col", null);
    genericRecord.put("simple_array_col", null);
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(new IdentityMapper(getIdentityDdl()), "", null, null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");
    Map<String, Value> expected =
        Map.of(
            "bool_col",
            Value.bool(null),
            "int_col",
            Value.int64(null),
            "float_col",
            Value.float64(null),
            "string_col",
            Value.string(null),
            "numeric_col",
            Value.numeric(null),
            "bytes_col",
            Value.bytes(null),
            "timestamp_col",
            Value.timestamp(null),
            "date_col",
            Value.date(null),
            "simple_array_col",
            Value.stringArray(null));
    assertEquals(expected, actual);
  }

  @Test
  public void transformChangeEventTest_illegalUnionType() {
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(new IdentityMapper(getIdentityDdl()), "", null, null);
    Schema schema =
        SchemaBuilder.builder()
            .unionOf()
            .nullType()
            .and()
            .type(Schema.create(Schema.Type.BOOLEAN))
            .and()
            .type(Schema.create(Schema.Type.STRING))
            .endUnion();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            genericRecordTypeConvertor.getSpannerValue(
                null, schema, "union_col", Type.string(), getTestCassandraAnnotationNone()));
  }

  @Test(expected = IllegalArgumentException.class)
  public void transformChangeEventTest_incorrectSpannerType()
      throws InvalidTransformationException {

    ISchemaMapper mockSchemaMapper = mock(ISchemaMapper.class);
    when(mockSchemaMapper.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("test");
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(List.of("bool_col"));
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenReturn("bool_col");
    when(mockSchemaMapper.getSpannerColumnType(anyString(), anyString(), anyString()))
        .thenReturn(Type.array(Type.struct(ImmutableList.of())));
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);

    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("bool_col", true);
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(mockSchemaMapper, "", null, null);

    genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");
  }

  @Test
  public void transformChangeEventTest_nullDialect() {
    ISchemaMapper mockSchemaMapper = mock(ISchemaMapper.class);
    when(mockSchemaMapper.getDialect()).thenReturn(null);
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("test");
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(List.of("bool_col"));
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenReturn("bool_col");
    when(mockSchemaMapper.getSpannerColumnType(anyString(), anyString(), anyString()))
        .thenReturn(Type.array(Type.bool()));
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);

    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("bool_col", true);
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(mockSchemaMapper, "", null, null);

    assertThrows(
        NullPointerException.class,
        () -> genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types"));
    // Verify that the mock method was called.
    Mockito.verify(mockSchemaMapper).getDialect();
  }

  @Test
  public void transformChangeEventTest_catchAllException() {
    ISchemaMapper mockSchemaMapper = mock(ISchemaMapper.class);
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("test");
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(List.of("bool_col"));
    when(mockSchemaMapper.getSyntheticPrimaryKeyColName(anyString(), anyString()))
        .thenThrow(new RuntimeException());

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(mockSchemaMapper, "", null, null);
    assertThrows(
        RuntimeException.class,
        () -> genericRecordTypeConvertor.transformChangeEvent(null, "all_types"));
    // Verify that the mock method was called.
    Mockito.verify(mockSchemaMapper).getSyntheticPrimaryKeyColName(anyString(), anyString());
  }

  @Test
  public void transformChangeEventTest_identityMapper_noShardIdPopulation()
      throws InvalidTransformationException {
    GenericRecord genericRecord =
        new GenericData.Record(
            SchemaBuilder.record("all_types")
                .namespace("com.test.schema")
                .fields()
                .name("int_col")
                .type(unionNullType(Schema.create(Schema.Type.LONG)))
                .noDefault()
                .endRecord());
    genericRecord.put("int_col", 5);

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(
            new IdentityMapper(
                Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
                    .createTable("all_types")
                    .column("int_col")
                    .int64()
                    .notNull()
                    .endColumn()
                    .primaryKey()
                    .asc("int_col")
                    .end()
                    .endTable()
                    .build()),
            "",
            "xyz",
            null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");
    Map<String, Value> expected = Map.of("int_col", Value.int64(5));
    // When using identity mapper, shard id should not get populated since shard id col won't exist.
    assertEquals(expected, actual);
  }

  @Test
  public void transformChangeEventTest_ShardIdPopulation() throws InvalidTransformationException {
    Ddl shardedDdl =
        Ddl.builder()
            .createTable("new_cart")
            .column("new_quantity")
            .int64()
            .notNull()
            .endColumn()
            .column("new_product_id")
            .string()
            .size(20)
            .endColumn()
            .column("new_user_id")
            .string()
            .size(20)
            .endColumn()
            .primaryKey()
            .asc("new_user_id")
            .asc("new_product_id")
            .end()
            .endTable()
            .createTable("new_people")
            .column("migration_shard_id")
            .string()
            .size(20)
            .endColumn()
            .column("new_name")
            .string()
            .size(20)
            .endColumn()
            .primaryKey()
            .asc("migration_shard_id")
            .asc("new_name")
            .end()
            .endTable()
            .build();

    String shardedSessionFilePath =
        Paths.get(Resources.getResource("session-file-sharded.json").getPath()).toString();

    ISchemaMapper shardedMapper = new SessionBasedMapper(shardedSessionFilePath, shardedDdl);
    GenericRecord genericRecord =
        new GenericData.Record(
            SchemaBuilder.record("people")
                .namespace("com.test.schema")
                .fields()
                .name("name")
                .type(unionNullType(Schema.create(Schema.Type.STRING)))
                .noDefault()
                .endRecord());
    genericRecord.put("name", "name1");

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(shardedMapper, "", "id1", null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "people");
    Map<String, Value> expected =
        Map.of("new_name", Value.string("name1"), "migration_shard_id", Value.string("id1"));
    assertEquals(expected, actual);

    // Null shard id case, shard id population should be skipped.
    genericRecordTypeConvertor = new GenericRecordTypeConvertor(shardedMapper, "", null, null);
    actual = genericRecordTypeConvertor.transformChangeEvent(genericRecord, "people");
    // Shard id should not be present.
    assertEquals(Map.of("new_name", Value.string("name1")), actual);
  }

  @Test
  public void transformChangeEventTest_IdentityMapper_ExtraSpannerColumns()
      throws InvalidTransformationException {
    GenericRecord genericRecord =
        new GenericData.Record(
            SchemaBuilder.record("simple_table")
                .namespace("com.test.schema")
                .fields()
                .name("col1")
                .type(unionNullType(Schema.create(Schema.Type.INT)))
                .noDefault()
                .endRecord());
    genericRecord.put("col1", 123);

    // Create an identityMapper using a ddl with 1 extra column.
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("simple_table")
            .column("col1")
            .int64()
            .endColumn()
            .column("extra_col")
            .string()
            .size(10)
            .endColumn()
            .primaryKey()
            .asc("col1")
            .end()
            .endTable()
            .build();

    ISchemaMapper identityMapper = new IdentityMapper(ddl);

    // Transform the generic record
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(identityMapper, "", null, null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "simple_table");

    // Assert that the extra column is not in the final result set
    assertEquals(1, actual.size());
    assertEquals(Value.int64(123), actual.get("col1"));
  }

  @Test
  public void transformChangeEventTest_SessionMapper_ExtraSpannerColumns()
      throws InvalidTransformationException {
    GenericRecord genericRecord =
        new GenericData.Record(
            SchemaBuilder.record("my_table")
                .namespace("com.test.schema")
                .fields()
                .name("id")
                .type(unionNullType(Schema.create(Schema.Type.INT)))
                .noDefault()
                .name("name")
                .type(unionNullType(Schema.create(Schema.Type.STRING)))
                .noDefault()
                .endRecord());
    genericRecord.put("id", 1);
    genericRecord.put("name", "name1");

    // Create an identityMapper using a ddl with 1 extra column.
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("my_table")
            .column("id")
            .int64()
            .endColumn()
            .column("name")
            .string()
            .size(10)
            .endColumn()
            .column("extra_col")
            .int64()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    String sessionFileWithExtraColumn =
        Paths.get(Resources.getResource("session-file-with-extra-spanner-column.json").getPath())
            .toString();
    ISchemaMapper mapper = new SessionBasedMapper(sessionFileWithExtraColumn, ddl);

    // Transform the generic record
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(mapper, "", null, null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "my_table");

    // Assert that the extra column is not in the final result set
    assertEquals(2, actual.size());
    assertEquals(Value.int64(1), actual.get("id"));
    assertEquals(Value.string("name1"), actual.get("name"));
  }

  @Test
  public void transformChangeEventTest_SynthPKPopulation() throws InvalidTransformationException {
    String sessionFilePath =
        Paths.get(Resources.getResource("session-file-with-dropped-column.json").getPath())
            .toString();
    Ddl ddl =
        Ddl.builder()
            .createTable("new_cart")
            .column("new_quantity")
            .int64()
            .notNull()
            .endColumn()
            .column("new_user_id")
            .string()
            .size(10)
            .endColumn()
            .primaryKey()
            .asc("new_user_id")
            .asc("new_quantity")
            .end()
            .endTable()
            .createTable("new_people")
            .column("synth_id")
            .int64()
            .notNull()
            .endColumn()
            .column("new_name")
            .string()
            .size(10)
            .endColumn()
            .primaryKey()
            .asc("synth_id")
            .end()
            .endTable()
            .build();

    ISchemaMapper sessionMapper = new SessionBasedMapper(sessionFilePath, ddl);

    GenericRecord genericRecord =
        new GenericData.Record(
            SchemaBuilder.record("people")
                .namespace("com.test.schema")
                .fields()
                .name("name")
                .type(unionNullType(Schema.create(Schema.Type.STRING)))
                .noDefault()
                .endRecord());
    genericRecord.put("name", "name1");

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(sessionMapper, "", null, null);
    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "people");

    // Check that the synthetic primary key column exists in the result set.
    assertTrue(actual.containsKey("synth_id"));
    assertEquals(Value.string("name1"), actual.get("new_name"));
  }

  @Test
  public void transformChangeEventTest_LongValueFromCustomTransform()
      throws InvalidTransformationException {
    /*
     * This test verifies that if a Custom Transformation returns a Long value for a column
     * mapped to BYTES in Spanner, it is treated as a LONG schema (not STRING),
     * and thus converted correctly (Long -> BigInteger -> ByteArray) instead of
     * being interpreted as a Hex String.
     */
    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("int_col", 123L);

    // Define a transformer that returns a Long value for 'bytes_col'
    ISpannerMigrationTransformer longTransformer =
        new ISpannerMigrationTransformer() {
          @Override
          public void init(String customParameters) {}

          @Override
          public MigrationTransformationResponse toSpannerRow(
              MigrationTransformationRequest request) {
            Map<String, Object> responseRow = new HashMap<>();
            // Return a Long value. In a real scenario, this comes from a BIT column read as Long.
            // 0x7FFFFFFFFFFFFFFF = 9223372036854775807L
            responseRow.put("bytes_col", 9223372036854775807L);
            return new MigrationTransformationResponse(responseRow, false);
          }

          @Override
          public MigrationTransformationResponse toSourceRow(
              MigrationTransformationRequest request) {
            return null;
          }

          @Override
          public MigrationTransformationResponse transformFailedSpannerMutation(
              MigrationTransformationRequest request) throws InvalidTransformationException {
            return new MigrationTransformationResponse(request.getRequestRow(), false);
          }
        };

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(
            new IdentityMapper(getIdentityDdl()), "", null, longTransformer);

    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");

    // Expected: The Long value 9223372036854775807L should be converted to BYTES.
    // 9223372036854775807L is 0x7FFFFFFFFFFFFFFF.
    // If it were treated as String, it would try to Hex decode "9223372036854775807", which is
    // invalid hex (odd length, non-hex chars if any).
    // Actually "9223372036854775807" contains only digits so it might be parseable as hex if length
    // was even,
    // but here we want to ensure it uses the numeric conversion.
    // 0x7FFFFFFFFFFFFFFF as bytes is [127, -1, -1, -1, -1, -1, -1, -1]
    byte[] expectedBytes =
        new byte[] {127, -1, -1, -1, -1, -1, -1, -1}; // Signed bytes for 0x7F FF...

    assertEquals(Value.bytes(ByteArray.copyFrom(expectedBytes)), actual.get("bytes_col"));
  }

  @Test
  public void transformChangeEventTest_NullResponseRowFromCustomTransform()
      throws InvalidTransformationException {
    /*
     * This test verifies that if a Custom Transformation returns a MigrationTransformationResponse
     * with a null responseRow (meaning no custom transformation is applied to this record),
     * the pipeline safely falls back to returning the original row instead of throwing a NullPointerException.
     */
    GenericRecord genericRecord = new GenericData.Record(getAllSpannerTypesSchema());
    genericRecord.put("int_col", 123L);
    genericRecord.put("string_col", "test_string");

    // Define a transformer that returns null for responseRow
    ISpannerMigrationTransformer nullResponseRowTransformer =
        new ISpannerMigrationTransformer() {
          @Override
          public void init(String customParameters) {}

          @Override
          public MigrationTransformationResponse toSpannerRow(
              MigrationTransformationRequest request) {
            return new MigrationTransformationResponse(null, false);
          }

          @Override
          public MigrationTransformationResponse toSourceRow(
              MigrationTransformationRequest request) {
            return null;
          }

          @Override
          public MigrationTransformationResponse transformFailedSpannerMutation(
              MigrationTransformationRequest request) throws InvalidTransformationException {
            return new MigrationTransformationResponse(request.getRequestRow(), false);
          }
        };

    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(
            new IdentityMapper(getIdentityDdl()), "", null, nullResponseRowTransformer);

    Map<String, Value> actual =
        genericRecordTypeConvertor.transformChangeEvent(genericRecord, "all_types");

    // Expected: The original row is returned untouched
    assertEquals(Value.int64(123L), actual.get("int_col"));
    assertEquals(Value.string("test_string"), actual.get("string_col"));
  }

  private class TestCustomTransform implements ISpannerMigrationTransformer {

    private Map<String, Value> expected;
    private Boolean isFiltered;
    private Boolean nullify;

    public TestCustomTransform(Map<String, Value> expected, boolean isFiltered, boolean nullify) {
      this.expected = expected;
      this.isFiltered = isFiltered;
      this.nullify = nullify;
    }

    @Override
    public void init(String customParameters) {}

    @Override
    public MigrationTransformationResponse toSpannerRow(MigrationTransformationRequest request)
        throws InvalidTransformationException {
      if (!nullify) {
        return new MigrationTransformationResponse(request.getRequestRow(), isFiltered);
      } else {
        Map<String, Object> allNulls = new HashedMap();
        for (String k : request.getRequestRow().keySet()) {
          allNulls.put(k, null);
        }
        return new MigrationTransformationResponse(allNulls, isFiltered);
      }
    }

    @Override
    public MigrationTransformationResponse toSourceRow(MigrationTransformationRequest request)
        throws InvalidTransformationException {
      return null;
    }

    @Override
    public MigrationTransformationResponse transformFailedSpannerMutation(
        MigrationTransformationRequest request) throws InvalidTransformationException {
      return new MigrationTransformationResponse(request.getRequestRow(), false);
    }
  }

  private CassandraAnnotations getTestCassandraAnnotation(String annotation) {
    return CassandraAnnotations.fromColumnOptions(ImmutableList.of(annotation), "testCol");
  }

  private CassandraAnnotations getTestCassandraAnnotationNone() {
    return getTestCassandraAnnotation("");
  }

  @Test
  public void testGeneratedColumnFiltering() throws InvalidTransformationException {
    final String tableName = "generated_col_table";
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable(tableName)
            .column("id")
            .int64()
            .notNull()
            .endColumn()
            .column("gen_col")
            .int64()
            .generatedAs("id * 2")
            .endColumn()
            .column("val_col")
            .string()
            .endColumn()
            .endTable()
            .build();
    final ISchemaMapper schemaMapper = new IdentityMapper(ddl);
    GenericRecordTypeConvertor genericRecordTypeConvertor =
        new GenericRecordTypeConvertor(schemaMapper, "", null, null);

    Schema payloadSchema =
        SchemaBuilder.record("payload")
            .fields()
            .name("id")
            .type(SchemaBuilder.builder().longType())
            .noDefault()
            .name("gen_col")
            .type(SchemaBuilder.builder().longType())
            .noDefault()
            .name("val_col")
            .type(SchemaBuilder.builder().stringType())
            .noDefault()
            .endRecord();

    GenericRecord payload =
        new GenericRecordBuilder(payloadSchema)
            .set("id", 100L)
            .set("gen_col", 200L) // Source has data for generated column
            .set("val_col", "test")
            .build();

    Map<String, Value> result = genericRecordTypeConvertor.transformChangeEvent(payload, tableName);

    // Verify that "gen_col" is NOT in the result map
    assertThat(result).containsEntry("id", Value.int64(100L));
    assertThat(result).containsEntry("val_col", Value.string("test"));
    assertThat(result).doesNotContainKey("gen_col");
  }

  private static GenericRecord buildTimestampNanoPayload(boolean includeArray) {
    Schema nullableTsNano =
        SchemaBuilder.unionOf()
            .nullType()
            .and()
            .type(AvroTestingHelper.TIMESTAMP_NANO_SCHEMA)
            .endUnion();
    SchemaBuilder.FieldAssembler<Schema> fields =
        SchemaBuilder.record("payload")
            .fields()
            .name("ts_mid")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_min")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_max")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_pre_epoch")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_zero_nanos")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_null")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_to_date")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_to_str_nanos")
            .type(nullableTsNano)
            .noDefault()
            .name("ts_to_str_zero")
            .type(nullableTsNano)
            .noDefault();
    if (includeArray) {
      Schema nullableTsNanoArray =
          SchemaBuilder.unionOf()
              .nullType()
              .and()
              .array()
              .items(AvroTestingHelper.TIMESTAMP_NANO_SCHEMA)
              .endUnion();
      fields = fields.name("ts_array").type(nullableTsNanoArray).noDefault();
    }
    Schema payloadSchema = fields.endRecord();

    GenericRecord tsMid =
        AvroTestingHelper.createTimestampNanoRecord(
            Instant.parse("2020-06-15T12:30:45Z").getEpochSecond(), 123456789);
    GenericRecord tsSevenDigits =
        AvroTestingHelper.createTimestampNanoRecord(
            Instant.parse("2020-06-15T12:30:45Z").getEpochSecond(), 123456700);
    GenericRecord tsMin =
        AvroTestingHelper.createTimestampNanoRecord(
            Instant.parse("0001-01-01T00:00:00Z").getEpochSecond(), 1);
    GenericRecord tsMax =
        AvroTestingHelper.createTimestampNanoRecord(
            Instant.parse("9999-12-31T23:59:59Z").getEpochSecond(), 999999999);
    GenericRecord tsPreEpoch = AvroTestingHelper.createTimestampNanoRecord(-1L, 123456789);
    GenericRecord tsZeroNanos =
        AvroTestingHelper.createTimestampNanoRecord(
            Instant.parse("2020-06-15T12:30:45Z").getEpochSecond(), 0);

    GenericRecordBuilder builder =
        new GenericRecordBuilder(payloadSchema)
            .set("ts_mid", tsMid)
            .set("ts_min", tsMin)
            .set("ts_max", tsMax)
            .set("ts_pre_epoch", tsPreEpoch)
            .set("ts_zero_nanos", tsZeroNanos)
            .set("ts_null", null)
            .set("ts_to_date", tsMid)
            .set("ts_to_str_nanos", tsSevenDigits)
            .set("ts_to_str_zero", tsZeroNanos);
    if (includeArray) {
      builder.set("ts_array", java.util.Arrays.asList(tsMin, tsMax));
    }
    return builder.build();
  }

  @Test
  public void testTimestampNanoGoogleSqlConversion() throws Exception {
    GenericRecord payload = buildTimestampNanoPayload(/* includeArray= */ true);
    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("events")
            .column("ts_mid")
            .timestamp()
            .endColumn()
            .column("ts_min")
            .timestamp()
            .endColumn()
            .column("ts_max")
            .timestamp()
            .endColumn()
            .column("ts_pre_epoch")
            .timestamp()
            .endColumn()
            .column("ts_zero_nanos")
            .timestamp()
            .endColumn()
            .column("ts_null")
            .timestamp()
            .endColumn()
            .column("ts_to_date")
            .date()
            .endColumn()
            .column("ts_to_str_nanos")
            .string()
            .max()
            .endColumn()
            .column("ts_to_str_zero")
            .string()
            .max()
            .endColumn()
            .column("ts_array")
            .type(Type.array(Type.timestamp()))
            .endColumn()
            .endTable()
            .build();

    GenericRecordTypeConvertor convertor =
        new GenericRecordTypeConvertor(new IdentityMapper(gsqlDdl), "", null, null);
    Map<String, Value> result = convertor.transformChangeEvent(payload, "events");

    assertThat(result.get("ts_mid"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2020-06-15T12:30:45.123456789Z")));
    assertThat(result.get("ts_min"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("0001-01-01T00:00:00.000000001Z")));
    assertThat(result.get("ts_max"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("9999-12-31T23:59:59.999999999Z")));
    assertThat(result.get("ts_pre_epoch"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("1969-12-31T23:59:59.123456789Z")));
    assertThat(result.get("ts_zero_nanos"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2020-06-15T12:30:45Z")));
    assertThat(result.get("ts_null")).isEqualTo(Value.timestamp(null));
    assertThat(result.get("ts_to_date")).isEqualTo(Value.date(Date.parseDate("2020-06-15")));
    assertThat(result.get("ts_to_str_nanos"))
        .isEqualTo(Value.string("2020-06-15T12:30:45.1234567Z"));
    assertThat(result.get("ts_to_str_zero")).isEqualTo(Value.string("2020-06-15T12:30:45Z"));
    assertThat(result.get("ts_array"))
        .isEqualTo(
            Value.timestampArray(
                java.util.Arrays.asList(
                    Timestamp.parseTimestamp("0001-01-01T00:00:00.000000001Z"),
                    Timestamp.parseTimestamp("9999-12-31T23:59:59.999999999Z"))));
  }

  @Test
  public void testTimestampNanoPostgresConversion() throws Exception {
    GenericRecord payload = buildTimestampNanoPayload(/* includeArray= */ false);
    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("events")
            .column("ts_mid")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_min")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_max")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_pre_epoch")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_zero_nanos")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_null")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_to_date")
            .type(Type.pgDate())
            .endColumn()
            .column("ts_to_str_nanos")
            .type(Type.pgVarchar())
            .max()
            .endColumn()
            .column("ts_to_str_zero")
            .type(Type.pgVarchar())
            .max()
            .endColumn()
            .endTable()
            .build();

    GenericRecordTypeConvertor convertor =
        new GenericRecordTypeConvertor(new IdentityMapper(pgDdl), "", null, null);
    Map<String, Value> result = convertor.transformChangeEvent(payload, "events");

    assertThat(result.get("ts_mid"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2020-06-15T12:30:45.123456789Z")));
    assertThat(result.get("ts_min"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("0001-01-01T00:00:00.000000001Z")));
    assertThat(result.get("ts_max"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("9999-12-31T23:59:59.999999999Z")));
    assertThat(result.get("ts_pre_epoch"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("1969-12-31T23:59:59.123456789Z")));
    assertThat(result.get("ts_null")).isEqualTo(Value.timestamp(null));
    assertThat(result.get("ts_to_date")).isEqualTo(Value.date(Date.parseDate("2020-06-15")));
    assertThat(result.get("ts_to_str_nanos"))
        .isEqualTo(Value.string("2020-06-15T12:30:45.1234567Z"));
    assertThat(result.get("ts_to_str_zero")).isEqualTo(Value.string("2020-06-15T12:30:45Z"));
  }

  @Test
  public void testTimestampNanoDlqAndCustomTransformation() throws Exception {
    GenericRecord payload = buildTimestampNanoPayload(/* includeArray= */ false);
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("events")
            .column("ts_mid")
            .timestamp()
            .endColumn()
            .column("ts_min")
            .timestamp()
            .endColumn()
            .column("ts_max")
            .timestamp()
            .endColumn()
            .column("ts_pre_epoch")
            .timestamp()
            .endColumn()
            .column("ts_zero_nanos")
            .timestamp()
            .endColumn()
            .column("ts_null")
            .timestamp()
            .endColumn()
            .column("ts_to_date")
            .date()
            .endColumn()
            .column("ts_to_str_nanos")
            .string()
            .max()
            .endColumn()
            .column("ts_to_str_zero")
            .string()
            .max()
            .endColumn()
            .endTable()
            .build();
    ISchemaMapper mapper = new IdentityMapper(ddl);

    // DLQ JSON serialization path
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payload.getSchema().getField("ts_mid"), "events", mapper))
        .isEqualTo("2020-06-15T12:30:45.123456789Z");
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payload.getSchema().getField("ts_pre_epoch"), "events", mapper))
        .isEqualTo("1969-12-31T23:59:59.123456789Z");
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payload.getSchema().getField("ts_null"), "events", mapper))
        .isNull();

    // Custom transformation input (genericRecordToMap)
    Map<String, Object> capturedRequestRow = new HashMap<>();
    ISpannerMigrationTransformer capturingTransformer =
        new ISpannerMigrationTransformer() {
          @Override
          public void init(String customParameters) {}

          @Override
          public MigrationTransformationResponse toSpannerRow(
              MigrationTransformationRequest request) {
            capturedRequestRow.putAll(request.getRequestRow());
            return new MigrationTransformationResponse(new HashMap<>(), false);
          }

          @Override
          public MigrationTransformationResponse toSourceRow(
              MigrationTransformationRequest request) {
            return new MigrationTransformationResponse(new HashMap<>(), false);
          }

          @Override
          public MigrationTransformationResponse transformFailedSpannerMutation(
              MigrationTransformationRequest request) {
            return new MigrationTransformationResponse(new HashMap<>(), false);
          }
        };
    GenericRecordTypeConvertor convertor =
        new GenericRecordTypeConvertor(mapper, "", null, capturingTransformer);
    convertor.transformChangeEvent(payload, "events");
    assertThat(capturedRequestRow.get("ts_mid")).isEqualTo("2020-06-15T12:30:45.123456789Z");
    assertThat(capturedRequestRow.get("ts_pre_epoch")).isEqualTo("1969-12-31T23:59:59.123456789Z");
    assertThat(capturedRequestRow.get("ts_null")).isNull();
  }

  @Test
  public void testHandleRecordFieldType_timestampTzOffsetsAndBoundaries() {
    // Positive half-hour offset (+05:30).
    long posMicros = Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L + 123_456L;
    assertEquals(
        "2024-01-15T05:00:45.123456Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "pos_offset",
            AvroTestingHelper.createTimestampTzRecord(posMicros, 19_800_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Negative offset (-12:00) crossing midnight into the next day.
    long negMicros = Instant.parse("2011-08-15T23:03:20Z").getEpochSecond() * 1_000_000L + 501_234L;
    assertEquals(
        "2011-08-16T11:03:20.501234Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "neg_offset",
            AvroTestingHelper.createTimestampTzRecord(negMicros, -43_200_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Negative offset (-05:00) crossing leap day boundary (2024-02-29 -> 2024-03-01).
    long leapMicros = Instant.parse("2024-02-29T23:00:00Z").getEpochSecond() * 1_000_000L;
    assertEquals(
        "2024-03-01T04:00:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "leap_offset",
            AvroTestingHelper.createTimestampTzRecord(leapMicros, -18_000_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Upper boundary with +14:00 offset without 64-bit nanosecond overflow.
    long maxMicros = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond() * 1_000_000L + 999_999L;
    assertEquals(
        "9999-12-31T09:59:59.999999Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "max_pos_offset",
            AvroTestingHelper.createTimestampTzRecord(maxMicros, 50_400_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Lower boundary with -05:00 offset without 64-bit nanosecond overflow.
    long minMicros = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond() * 1_000_000L;
    assertEquals(
        "0001-01-01T05:00:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "min_neg_offset",
            AvroTestingHelper.createTimestampTzRecord(minMicros, -18_000_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Pre-1970 negative fractional microseconds with a non-zero offset.
    long preEpochMicros = -1_000_000L + 123_456L; // 1969-12-31T23:59:59.123456
    assertEquals(
        "1969-12-31T18:29:59.123456Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "pre_epoch_offset",
            AvroTestingHelper.createTimestampTzRecord(preEpochMicros, 19_800_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Positive offset crossing 1970-01-01 epoch boundary backwards into 1969.
    assertEquals(
        "1969-12-31T18:30:00.123456Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "epoch_cross_offset",
            AvroTestingHelper.createTimestampTzRecord(123_456L, 19_800_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

    // Pre-1582 proleptic Gregorian timestamp with non-zero offset.
    long pre1582Micros = Instant.parse("1582-10-04T02:00:00Z").getEpochSecond() * 1_000_000L;
    assertEquals(
        "1582-10-03T20:30:00Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "pre_1582_offset",
            AvroTestingHelper.createTimestampTzRecord(pre1582Micros, 19_800_000),
            AvroTestingHelper.TIMESTAMPTZ_SCHEMA));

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
    assertEquals(
        "2024-01-15T10:30:45Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "null_offset", nullOffsetRecord, nullableOffsetSchema));

    // Long-typed offset is accepted via Number without ClassCastException.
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
    longOffsetRecord.put("offset", 19_800_000L);
    assertEquals(
        "2024-01-15T05:00:45Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "long_offset", longOffsetRecord, longOffsetSchema));

    // String-typed timestamp and offset values remain supported.
    Schema stringFieldSchema =
        SchemaBuilder.builder()
            .record("timestampTz")
            .fields()
            .requiredString("timestamp")
            .requiredString("offset")
            .endRecord();
    GenericData.Record stringFieldRecord = new GenericData.Record(stringFieldSchema);
    stringFieldRecord.put(
        "timestamp",
        Long.toString(Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L));
    stringFieldRecord.put("offset", "19800000");
    assertEquals(
        "2024-01-15T05:00:45Z",
        GenericRecordTypeConvertor.handleRecordFieldType(
            "string_fields", stringFieldRecord, stringFieldSchema));
  }

  @Test
  public void testTimestampTzEndToEndGoogleSqlAndPostgresConversion() throws Exception {
    Schema nullableTzSchema =
        Schema.createUnion(Schema.create(Schema.Type.NULL), AvroTestingHelper.TIMESTAMPTZ_SCHEMA);
    Schema payloadSchema =
        SchemaBuilder.record("events")
            .fields()
            .name("ts_pos")
            .type(nullableTzSchema)
            .withDefault(null)
            .name("ts_neg")
            .type(nullableTzSchema)
            .withDefault(null)
            .name("ts_str")
            .type(nullableTzSchema)
            .withDefault(null)
            .endRecord();

    long posMicros = Instant.parse("2024-01-15T10:30:45Z").getEpochSecond() * 1_000_000L + 123_456L;
    long negMicros = Instant.parse("2024-02-29T23:00:00Z").getEpochSecond() * 1_000_000L;
    GenericRecord payload =
        new GenericRecordBuilder(payloadSchema)
            .set("ts_pos", AvroTestingHelper.createTimestampTzRecord(posMicros, 19_800_000))
            .set("ts_neg", AvroTestingHelper.createTimestampTzRecord(negMicros, -18_000_000))
            .set("ts_str", AvroTestingHelper.createTimestampTzRecord(posMicros, 19_800_000))
            .build();

    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("events")
            .column("ts_pos")
            .timestamp()
            .endColumn()
            .column("ts_neg")
            .timestamp()
            .endColumn()
            .column("ts_str")
            .string()
            .max()
            .endColumn()
            .endTable()
            .build();
    ISchemaMapper gsqlMapper = new IdentityMapper(gsqlDdl);
    Map<String, Value> gsqlValues =
        new GenericRecordTypeConvertor(gsqlMapper, "", null, null)
            .transformChangeEvent(payload, "events");
    assertThat(gsqlValues.get("ts_pos"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-01-15T05:00:45.123456Z")));
    assertThat(gsqlValues.get("ts_neg"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-03-01T04:00:00Z")));
    assertThat(gsqlValues.get("ts_str")).isEqualTo(Value.string("2024-01-15T05:00:45.123456Z"));

    // DLQ JSON path emits the same UTC instant string.
    assertThat(
            GenericRecordTypeConvertor.getJsonNodeObjectFromGenericRecord(
                payload, payloadSchema.getField("ts_pos"), "events", gsqlMapper))
        .isEqualTo("2024-01-15T05:00:45.123456Z");

    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("events")
            .column("ts_pos")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_neg")
            .type(Type.pgTimestamptz())
            .endColumn()
            .column("ts_str")
            .type(Type.pgVarchar())
            .max()
            .endColumn()
            .endTable()
            .build();
    Map<String, Value> pgValues =
        new GenericRecordTypeConvertor(new IdentityMapper(pgDdl), "", null, null)
            .transformChangeEvent(payload, "events");
    assertThat(pgValues.get("ts_pos"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-01-15T05:00:45.123456Z")));
    assertThat(pgValues.get("ts_neg"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2024-03-01T04:00:00Z")));
    assertThat(pgValues.get("ts_str")).isEqualTo(Value.string("2024-01-15T05:00:45.123456Z"));
  }
}
