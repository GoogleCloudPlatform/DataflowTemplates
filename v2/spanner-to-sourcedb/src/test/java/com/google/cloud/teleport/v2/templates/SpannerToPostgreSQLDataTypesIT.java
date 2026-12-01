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
package com.google.cloud.teleport.v2.templates;

import static com.google.cloud.teleport.v2.templates.constants.Constants.SOURCE_POSTGRESQL;
import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatRecords;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.pubsub.v1.SubscriptionName;
import java.math.BigDecimal;
import java.sql.Time;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.conditions.ConditionCheck;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.apache.beam.it.jdbc.PostgresResourceManager;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration test for {@link SpannerToSourceDb} Flex template targeting PostgreSQL.
 *
 * <p>Exercises three phases against real Cloud Spanner and PostgreSQL instances: (1) INSERT across
 * scalar/structured/enum/non-finite data types, 11 non-bigint primary key types (including blank-
 * padded {@code character(10)}), and a stored generated-PK table; (2) UPDATE ({@code ON CONFLICT DO
 * UPDATE SET}) across all non-bigint PK tables and the generated-PK table (updating a column to
 * {@code NULL}); and (3) DELETE across all PK tables and the generated-PK table (matching {@code
 * NULL} via {@code IS NULL}).
 */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(SpannerToSourceDb.class)
@RunWith(JUnit4.class)
public class SpannerToPostgreSQLDataTypesIT extends SpannerToSourceDbITBase {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerToPostgreSQLDataTypesIT.class);
  private static final String SPANNER_DDL_RESOURCE =
      "SpannerToPostgreSQLDataTypesIT/spanner-schema.sql";
  private static final String POSTGRES_SCHEMA_FILE_RESOURCE =
      "SpannerToPostgreSQLDataTypesIT/postgresql-schema.sql";

  private static final String SAMPLE_UUID = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
  private static final String SAMPLE_TIMESTAMP = "2022-08-05T08:23:11Z";
  private static final String SAMPLE_DATE = "2012-09-17";
  private static final String SAMPLE_BASE64 = "eDU4MDA=";

  private static PipelineLauncher.LaunchInfo jobInfo;
  public static SpannerResourceManager spannerResourceManager;
  public static SpannerResourceManager spannerMetadataResourceManager;
  public static PostgresResourceManager jdbcResourceManager;
  public static GcsResourceManager gcsResourceManager;
  private static PubsubResourceManager pubsubResourceManager;

  @Before
  public void setUp() throws Exception {
    spannerResourceManager =
        createSpannerDatabase(SpannerToPostgreSQLDataTypesIT.SPANNER_DDL_RESOURCE);
    spannerMetadataResourceManager = createSpannerMetadataDatabase();

    jdbcResourceManager = PostgresResourceManager.builder("rr-pg-" + testName).build();
    loadSQLFileResource(jdbcResourceManager, POSTGRES_SCHEMA_FILE_RESOURCE);

    gcsResourceManager = setUpSpannerITGcsResourceManager();
    createAndUploadShardConfigToGcs(gcsResourceManager, jdbcResourceManager);

    pubsubResourceManager = setUpPubSubResourceManager();
    SubscriptionName subscriptionName =
        createPubsubResources(
            getClass().getSimpleName(),
            pubsubResourceManager,
            getGcsPath("dlq", gcsResourceManager)
                .replace("gs://" + gcsResourceManager.getBucket(), ""),
            gcsResourceManager);

    Map<String, String> jobParameters = new HashMap<>();
    jobInfo =
        launchDataflowJob(
            gcsResourceManager,
            spannerResourceManager,
            spannerMetadataResourceManager,
            subscriptionName.toString(),
            null,
            null,
            null,
            null,
            null,
            SOURCE_POSTGRESQL,
            jobParameters);
  }

  @After
  public void cleanUp() {
    ResourceManagerUtils.cleanResources(
        spannerResourceManager,
        jdbcResourceManager,
        spannerMetadataResourceManager,
        gcsResourceManager,
        pubsubResourceManager);
  }

  /** Verifies end-to-end INSERT, UPDATE, and DELETE replication into PostgreSQL. */
  @Test
  public void spannerToPostgreSQLDataTypes() {
    assertThatPipeline(jobInfo).isRunning();

    // Phase 1: INSERT across all data types, non-bigint PK tables, and generated-PK table.
    Map<String, List<Value>> spannerTableData = getSpannerTableData();
    writeRowsInSpanner(spannerTableData);
    writePkCrudRowsInSpanner("initial");
    writeGeneratedPkRowInSpanner("initial");

    Map<String, Integer> expectedInitialCounts = new LinkedHashMap<>();
    spannerTableData.forEach((table, vals) -> expectedInitialCounts.put(table, vals.size()));
    expectedInitialCounts.putAll(getPkCrudExpectedRowCounts());
    expectedInitialCounts.put("gen_pk_table", 1);

    PipelineOperator.Result insertResult =
        pipelineOperator()
            .waitForCondition(
                createConfig(jobInfo, Duration.ofMinutes(10)),
                buildRowCountCondition(expectedInitialCounts, /* exact= */ false));
    assertThatResult(insertResult).meetsConditions();
    assertRowInPostgreSQL();
    assertPkCrudRowsInPostgreSQL("initial");
    assertGeneratedPkRow("initial");

    // Phase 2: UPDATE existing rows on all non-bigint PK tables and generated-PK table
    // (ON CONFLICT DO UPDATE SET), setting gen_pk_table.last_name to NULL for Phase 3 IS NULL.
    writePkCrudRowsInSpanner("updated");
    writeGeneratedPkRowInSpanner(null);
    PipelineOperator.Result updateResult =
        pipelineOperator()
            .waitForCondition(
                createConfig(jobInfo, Duration.ofMinutes(10)),
                buildPkCrudValCondition("updated").and(buildGeneratedPkLastNameNullCondition()));
    assertThatResult(updateResult).meetsConditions();
    assertPkCrudRowsInPostgreSQL("updated");
    assertGeneratedPkRow(null);

    // Phase 3: DELETE rows across all non-bigint PK tables and the generated-PK table (with NULL
    // column matched via IS NULL).
    deletePkCrudAndGeneratedPkRowsInSpanner();
    Map<String, Integer> expectedZeroCounts = new LinkedHashMap<>();
    for (String pkTable : getPkCrudTableNames()) {
      expectedZeroCounts.put(pkTable, 0);
    }
    expectedZeroCounts.put("gen_pk_table", 0);

    PipelineOperator.Result deleteResult =
        pipelineOperator()
            .waitForCondition(
                createConfig(jobInfo, Duration.ofMinutes(10)),
                buildRowCountCondition(expectedZeroCounts, /* exact= */ true));
    assertThatResult(deleteResult).meetsConditions();
    for (String table : expectedZeroCounts.keySet()) {
      assertThat(jdbcResourceManager.getRowCount(table)).isEqualTo(0L);
    }
  }

  private void writeRowsInSpanner(Map<String, List<Value>> spannerTableData) {
    for (Map.Entry<String, List<Value>> tableDataEntry : spannerTableData.entrySet()) {
      String tableName = tableDataEntry.getKey();
      String columnName = tableName.replace("_table", "_col");
      List<Value> vals = tableDataEntry.getValue();
      List<Mutation> mutations = new ArrayList<>(vals.size());
      for (int i = 0; i < vals.size(); i++) {
        Mutation m =
            Mutation.newInsertOrUpdateBuilder(tableName)
                .set("id")
                .to(i + 1)
                .set(columnName)
                .to(vals.get(i))
                .build();
        mutations.add(m);
      }
      spannerResourceManager.write(mutations);
    }
  }

  private void writePkCrudRowsInSpanner(String val) {
    List<Mutation> mutations =
        List.of(
            // Spanner PK uses FLOAT64 (not FLOAT32) because ChangeEventSpannerConvertor's
            // changeEventToPrimaryKey does not handle FLOAT32; PostgreSQL column is real (float4).
            Mutation.newInsertOrUpdateBuilder("pk_real_table")
                .set("id")
                .to(1.1d)
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_float64_table")
                .set("id")
                .to(2.25d)
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_numeric_table")
                .set("id")
                .to(new BigDecimal("123.45"))
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_uuid_table")
                .set("id")
                .to(Value.uuid(UUID.fromString(SAMPLE_UUID)))
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_date_table")
                .set("id")
                .to(Date.parseDate(SAMPLE_DATE))
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_timestamptz_table")
                .set("id")
                .to(Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP))
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_bytea_table")
                .set("id")
                .to(ByteArray.fromBase64(SAMPLE_BASE64))
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_bool_table")
                .set("id")
                .to(true)
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_int_table")
                .set("id")
                .to(42L)
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_text_table")
                .set("id")
                .to("it's a \"pk\"")
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_char_table")
                .set("id")
                .to("0123456789")
                .set("val")
                .to(val)
                .build(),
            // Shorter than character(10) (blank-padded by PostgreSQL) and explicit trailing space
            // (using distinct prefixes so the two keys do not collide under bpchar equality).
            Mutation.newInsertOrUpdateBuilder("pk_char_table")
                .set("id")
                .to("abc")
                .set("val")
                .to(val)
                .build(),
            Mutation.newInsertOrUpdateBuilder("pk_char_table")
                .set("id")
                .to("def ")
                .set("val")
                .to(val)
                .build());
    spannerResourceManager.write(mutations);
  }

  private void writeGeneratedPkRowInSpanner(String lastName) {
    spannerResourceManager.write(
        Mutation.newInsertOrUpdateBuilder("gen_pk_table")
            .set("first_name")
            .to("Ada")
            .set("last_name")
            .to(lastName)
            .build());
  }

  private void deletePkCrudAndGeneratedPkRowsInSpanner() {
    List<Mutation> deletes =
        List.of(
            Mutation.delete("pk_real_table", Key.of(1.1d)),
            Mutation.delete("pk_float64_table", Key.of(2.25d)),
            Mutation.delete("pk_numeric_table", Key.of(new BigDecimal("123.45"))),
            Mutation.delete("pk_uuid_table", Key.of(UUID.fromString(SAMPLE_UUID))),
            Mutation.delete("pk_date_table", Key.of(Date.parseDate(SAMPLE_DATE))),
            Mutation.delete(
                "pk_timestamptz_table", Key.of(Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP))),
            Mutation.delete("pk_bytea_table", Key.of(ByteArray.fromBase64(SAMPLE_BASE64))),
            Mutation.delete("pk_bool_table", Key.of(true)),
            Mutation.delete("pk_int_table", Key.of(42L)),
            Mutation.delete("pk_text_table", Key.of("it's a \"pk\"")),
            Mutation.delete("pk_char_table", Key.of("0123456789")),
            Mutation.delete("pk_char_table", Key.of("abc")),
            Mutation.delete("pk_char_table", Key.of("def ")),
            Mutation.delete("gen_pk_table", Key.of("Ada_gen")));
    spannerResourceManager.write(deletes);
  }

  private static Map<String, Integer> getPkCrudExpectedRowCounts() {
    Map<String, Integer> counts = new LinkedHashMap<>();
    for (String table : getPkCrudTableNames()) {
      counts.put(table, "pk_char_table".equals(table) ? 3 : 1);
    }
    return counts;
  }

  private static List<String> getPkCrudTableNames() {
    return List.of(
        "pk_real_table",
        "pk_float64_table",
        "pk_numeric_table",
        "pk_uuid_table",
        "pk_date_table",
        "pk_timestamptz_table",
        "pk_bytea_table",
        "pk_bool_table",
        "pk_int_table",
        "pk_text_table",
        "pk_char_table");
  }

  private ConditionCheck buildRowCountCondition(
      Map<String, Integer> expectedCounts, boolean exact) {
    ConditionCheck combinedCondition = null;
    for (Map.Entry<String, Integer> entry : expectedCounts.entrySet()) {
      String tableName = entry.getKey();
      int numRows = entry.getValue();
      ConditionCheck c =
          new ConditionCheck() {
            @Override
            protected @UnknownKeyFor @NonNull @Initialized String getDescription() {
              return "Checking num rows " + (exact ? "== " : ">= ") + numRows + " in " + tableName;
            }

            @Override
            protected @UnknownKeyFor @NonNull @Initialized CheckResult check() {
              long count = jdbcResourceManager.getRowCount(tableName);
              return new CheckResult(exact ? count == numRows : count >= numRows);
            }
          };
      combinedCondition = (combinedCondition == null) ? c : combinedCondition.and(c);
    }
    return combinedCondition;
  }

  private ConditionCheck buildGeneratedPkLastNameNullCondition() {
    return new ConditionCheck() {
      @Override
      protected @UnknownKeyFor @NonNull @Initialized String getDescription() {
        return "Checking gen_pk_table last_name updated to NULL";
      }

      @Override
      protected @UnknownKeyFor @NonNull @Initialized CheckResult check() {
        List<Map<String, Object>> rows = jdbcResourceManager.readTable("gen_pk_table");
        return new CheckResult(rows.size() == 1 && rows.get(0).get("last_name") == null);
      }
    };
  }

  private ConditionCheck buildPkCrudValCondition(String expectedVal) {
    ConditionCheck combinedCondition = null;
    for (Map.Entry<String, Integer> entry : getPkCrudExpectedRowCounts().entrySet()) {
      String tableName = entry.getKey();
      int expectedCount = entry.getValue();
      ConditionCheck c =
          new ConditionCheck() {
            @Override
            protected @UnknownKeyFor @NonNull @Initialized String getDescription() {
              return "Checking updated val=" + expectedVal + " in table " + tableName;
            }

            @Override
            protected @UnknownKeyFor @NonNull @Initialized CheckResult check() {
              List<Map<String, Object>> rows = jdbcResourceManager.readTable(tableName);
              return new CheckResult(
                  rows.size() == expectedCount
                      && rows.stream().allMatch(r -> expectedVal.equals(r.get("val"))));
            }
          };
      combinedCondition = (combinedCondition == null) ? c : combinedCondition.and(c);
    }
    return combinedCondition;
  }

  private void assertRowInPostgreSQL() {
    Map<String, List<Map<String, Object>>> expectedData = getExpectedData();
    for (Map.Entry<String, List<Map<String, Object>>> expectedTableData : expectedData.entrySet()) {
      String tableName = expectedTableData.getKey();
      List<Map<String, Object>> rawRows = jdbcResourceManager.readTable(tableName);
      List<Map<String, Object>> rows = cleanValues(rawRows);
      List<Map<String, Object>> expectedRows = cleanValues(expectedTableData.getValue());

      assertThat(rows).hasSize(expectedRows.size());
      assertThatRecords(rows).hasRecordsUnorderedCaseInsensitiveColumns(expectedRows);
    }
  }

  private void assertPkCrudRowsInPostgreSQL(String expectedVal) {
    Map<String, List<Map<String, Object>>> expectedData = getExpectedPkCrudData(expectedVal);
    for (Map.Entry<String, List<Map<String, Object>>> entry : expectedData.entrySet()) {
      String tableName = entry.getKey();
      List<Map<String, Object>> rows = cleanValues(jdbcResourceManager.readTable(tableName));
      List<Map<String, Object>> expectedRows = cleanValues(entry.getValue());
      assertThat(rows).hasSize(expectedRows.size());
      assertThatRecords(rows).hasRecordsUnorderedCaseInsensitiveColumns(expectedRows);
    }
  }

  private void assertGeneratedPkRow(String expectedLastName) {
    List<Map<String, Object>> rows = cleanValues(jdbcResourceManager.readTable("gen_pk_table"));
    assertThat(rows).hasSize(1);
    Map<String, Object> expectedRow = new HashMap<>();
    expectedRow.put("first_name", "Ada");
    expectedRow.put("last_name", expectedLastName == null ? "NULL" : expectedLastName);
    expectedRow.put("full_name", "Ada_gen");
    assertThatRecords(rows).hasRecordsUnorderedCaseInsensitiveColumns(List.of(expectedRow));
  }

  private List<Map<String, Object>> cleanValues(List<Map<String, Object>> rows) {
    for (Map<String, Object> row : rows) {
      for (Map.Entry<String, Object> entry : row.entrySet()) {
        Object val = entry.getValue();
        if (val == null) {
          entry.setValue("NULL");
        } else if (val instanceof byte[]) {
          entry.setValue(Base64.getEncoder().encodeToString((byte[]) val));
        } else if (val instanceof java.sql.Timestamp
            || val instanceof Time
            || val instanceof UUID) {
          entry.setValue(val.toString());
        } else if (val instanceof Float && !Float.isFinite((Float) val)) {
          entry.setValue(val.toString());
        } else if (val instanceof Double && !Double.isFinite((Double) val)) {
          entry.setValue(val.toString());
        }
      }
    }
    return rows;
  }

  private Map<String, List<Value>> getSpannerTableData() {
    Map<String, List<Value>> spannerRowData = new HashMap<>();
    spannerRowData.put(
        "bool_table", List.of(Value.bool(false), Value.bool(true), Value.bool(null)));
    spannerRowData.put(
        "int64_table",
        List.of(
            Value.int64(30), Value.int64(2147483647), Value.int64(-2147483648), Value.int64(null)));
    spannerRowData.put(
        "float64_table",
        List.of(
            Value.float64(52.67),
            Value.float64(1.7E308),
            Value.float64(-1.7E308),
            Value.float64(Double.NaN),
            Value.float64(Double.POSITIVE_INFINITY),
            Value.float64(Double.NEGATIVE_INFINITY),
            Value.float64(null)));
    spannerRowData.put(
        "real_table",
        List.of(
            Value.float32(1.1f),
            Value.float32(Float.NaN),
            Value.float32(Float.POSITIVE_INFINITY),
            Value.float32(Float.NEGATIVE_INFINITY),
            Value.float32(null)));
    spannerRowData.put(
        "string_table",
        List.of(Value.string("abc"), Value.string("x".repeat(100)), Value.string(null)));
    spannerRowData.put(
        "bytes_table", List.of(Value.bytesFromBase64(SAMPLE_BASE64), Value.bytesFromBase64(null)));
    spannerRowData.put(
        "bytes_to_text_table", List.of(Value.bytesFromBase64("YWJj"), Value.bytesFromBase64(null)));
    spannerRowData.put(
        "date_table", List.of(Value.date(Date.parseDate(SAMPLE_DATE)), Value.date(null)));
    spannerRowData.put("time_table", List.of(Value.string("10:10:10"), Value.string(null)));
    spannerRowData.put(
        "numeric_table", List.of(Value.numeric(new BigDecimal("68.75")), Value.numeric(null)));
    spannerRowData.put(
        "timestamp_table",
        List.of(
            Value.timestamp(Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP)),
            Value.timestamp(null)));
    spannerRowData.put(
        "timestamp_ntz_table",
        List.of(
            Value.timestamp(Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP)),
            Value.timestamp(null)));
    spannerRowData.put(
        "json_table",
        List.of(
            Value.json("{\"key\": \"value1\"}"),
            Value.json("{\"key\": \"value2\"}"),
            Value.json(null)));
    spannerRowData.put(
        "uuid_table", List.of(Value.uuid(UUID.fromString(SAMPLE_UUID)), Value.uuid(null)));
    spannerRowData.put(
        "enum_table", List.of(Value.string("happy"), Value.string("sad"), Value.string(null)));
    return spannerRowData;
  }

  private Map<String, List<Map<String, Object>>> getExpectedData() {
    Map<String, List<Map<String, Object>>> expectedData = new HashMap<>();
    expectedData.put("bool_table", createRows("bool_table", false, true, null));
    expectedData.put(
        "int64_table", createRows("int64_table", 30L, 2147483647L, -2147483648L, null));
    expectedData.put(
        "float64_table",
        createRows(
            "float64_table", 52.67, 1.7E308, -1.7E308, "NaN", "Infinity", "-Infinity", null));
    expectedData.put(
        "real_table", createRows("real_table", 1.1f, "NaN", "Infinity", "-Infinity", null));
    expectedData.put("string_table", createRows("string_table", "abc", "x".repeat(100), null));
    expectedData.put(
        "bytes_table", createRows("bytes_table", Base64.getDecoder().decode(SAMPLE_BASE64), null));
    expectedData.put("bytes_to_text_table", createRows("bytes_to_text_table", "\\x616263", null));
    expectedData.put(
        "date_table", createRows("date_table", java.sql.Date.valueOf(SAMPLE_DATE), null));
    expectedData.put("time_table", createRows("time_table", "10:10:10", null));
    expectedData.put("numeric_table", createRows("numeric_table", new BigDecimal("68.75"), null));
    java.sql.Timestamp ts =
        new java.sql.Timestamp(
            Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP).toSqlTimestamp().getTime());
    // Dataflow worker JVMs run in UTC, so pgjdbc sets session TimeZone=UTC; timestamp without
    // time zone stores that UTC wall-clock and reads back in the test JVM's default timezone.
    java.sql.Timestamp tsNtz = java.sql.Timestamp.valueOf("2022-08-05 08:23:11");
    expectedData.put("timestamp_table", createRows("timestamp_table", ts, null));
    expectedData.put("timestamp_ntz_table", createRows("timestamp_ntz_table", tsNtz, null));
    expectedData.put(
        "json_table",
        createRows("json_table", "{\"key\": \"value1\"}", "{\"key\": \"value2\"}", null));
    expectedData.put("uuid_table", createRows("uuid_table", SAMPLE_UUID, null));
    expectedData.put("enum_table", createRows("enum_table", "happy", "sad", null));
    return expectedData;
  }

  private Map<String, List<Map<String, Object>>> getExpectedPkCrudData(String expectedVal) {
    java.sql.Timestamp ts =
        new java.sql.Timestamp(
            Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP).toSqlTimestamp().getTime());
    Map<String, List<Map<String, Object>>> expected = new LinkedHashMap<>();
    expected.put("pk_real_table", createPkRows(expectedVal, 1.1f));
    expected.put("pk_float64_table", createPkRows(expectedVal, 2.25d));
    expected.put("pk_numeric_table", createPkRows(expectedVal, new BigDecimal("123.45")));
    expected.put("pk_uuid_table", createPkRows(expectedVal, SAMPLE_UUID));
    expected.put("pk_date_table", createPkRows(expectedVal, java.sql.Date.valueOf(SAMPLE_DATE)));
    expected.put("pk_timestamptz_table", createPkRows(expectedVal, ts));
    expected.put(
        "pk_bytea_table", createPkRows(expectedVal, Base64.getDecoder().decode(SAMPLE_BASE64)));
    expected.put("pk_bool_table", createPkRows(expectedVal, true));
    expected.put("pk_int_table", createPkRows(expectedVal, 42));
    expected.put("pk_text_table", createPkRows(expectedVal, "it's a \"pk\""));
    // PostgreSQL character(10) blank-pads shorter values to 10 characters on read.
    expected.put(
        "pk_char_table", createPkRows(expectedVal, "0123456789", "abc       ", "def       "));
    return expected;
  }

  private List<Map<String, Object>> createPkRows(String expectedVal, Object... ids) {
    List<Map<String, Object>> rows = new ArrayList<>(ids.length);
    for (Object id : ids) {
      Map<String, Object> row = new HashMap<>(2, 1.0f);
      row.put("id", id);
      row.put("val", expectedVal);
      rows.add(row);
    }
    return rows;
  }

  private List<Map<String, Object>> createRows(String tableName, Object... values) {
    List<Object> vals = java.util.Arrays.asList(values);
    List<Map<String, Object>> rows = new ArrayList<>(vals.size());
    String columnName = tableName.replace("_table", "_col");
    for (int i = 0; i < vals.size(); i++) {
      Map<String, Object> row = new HashMap<>(2, 1.0f);
      row.put("id", (long) (i + 1));
      row.put(columnName, vals.get(i));
      rows.add(row);
    }
    return rows;
  }
}
