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
import static com.google.common.truth.Truth.assertWithMessage;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.pubsub.v1.SubscriptionName;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.conditions.ConditionCheck;
import org.apache.beam.it.gcp.artifacts.Artifact;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.apache.beam.it.jdbc.PostgresResourceManager;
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
 * <p>Runs with {@code maxShardConnections=1} and {@code prepareThreshold=1} so every parameterized
 * statement is prepared as a named server-side statement on a single pooled {@code pgjdbc}
 * connection. Exercises four phases against real Cloud Spanner and PostgreSQL instances within one
 * shared wait budget, then checks that the dead-letter queue is empty:
 *
 * <ol>
 *   <li>INSERT across 26 {@code bigint}-PK data-type and cross-type mapping tables (scalar types,
 *       {@code json}, {@code jsonb}, {@code text[]}, {@code mood_enum}, non-finite floats, {@code
 *       -0.0}, NUL-byte stripping, and SQL-metacharacter payloads), 17 non-{@code bigint}
 *       PostgreSQL primary key tables (including blank-padded {@code character(10)} and {@code
 *       BYTES}-to-{@code text}), an all-PK table (pre-seeded to trigger {@code ON CONFLICT DO
 *       NOTHING}), a composite-PK table, two stored generated-PK tables, and a mixed-case
 *       reserved-keyword table ({@code "Order"} / {@code "select"}).
 *   <li>UPDATE ({@code ON CONFLICT DO UPDATE SET}) setting row 1 of all 26 {@code bigint}-PK tables
 *       to {@code NULL}, updating all 17 non-{@code bigint} PK tables, one row of the composite-PK
 *       and composite generated-PK tables, two rows of {@code gen_pk_table} (setting {@code
 *       updated_at} to {@code NULL}), and {@code "Order"}.
 *   <li>UPDATE restoring row 1 of all 26 {@code bigint}-PK tables from {@code NULL} back to a
 *       non-{@code NULL} value (including {@code NaN} on {@code float64_table} and {@code
 *       real_table}) to verify typed-{@code NULL} parameter OID reuse and non-{@code text} upserts.
 *   <li>DELETE removing row 1 from all 26 {@code bigint}-PK tables, all rows from the 17 non-{@code
 *       bigint} PK tables and {@code "Order"}, and targeted rows from the all-PK, composite-PK, and
 *       generated-PK tables (including {@code IS NULL} matching on {@code text} and {@code
 *       timestamptz}, all-non-{@code NULL}, and all-{@code NULL} non-PK deletes) while verifying
 *       surviving sentinel rows remain intact.
 * </ol>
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

  // Force named server-side prepared statements from the first execution on the single pooled
  // connection so OID reuse across non-NULL and NULL bindings is exercised deterministically.
  private static final String PG_CONNECTION_PROPERTIES = "prepareThreshold=1";
  private static final String MAX_SHARD_CONNECTIONS = "1";

  private static final Duration TOTAL_WAIT_BUDGET = Duration.ofMinutes(20);
  private static final Duration INITIAL_WAIT_TIMEOUT = Duration.ofMinutes(10);
  private static final Duration POST_WARMUP_WAIT_TIMEOUT = Duration.ofMinutes(5);

  private static final String VALUE_INITIAL = "initial";
  private static final String VALUE_UPDATED = "updated";
  private static final int CHAR_COLUMN_LENGTH = 10;

  private static final String ALL_PK_TABLE = "all_pk_table";
  private static final String ALL_PK_EXISTING_ID2 = "existing";
  private static final String ALL_PK_NEW_ID2 = "new";

  private static final String COMPOSITE_PK_TABLE = "composite_pk_table";
  private static final String GENERATED_PK_TABLE = "gen_pk_table";
  private static final String GENERATED_COMPOSITE_PK_TABLE = "gen_composite_pk_table";
  private static final String QUOTED_TABLE = "Order";
  private static final String QUOTED_COLUMN = "select";

  private static final String GEN_FIRST_NAME_ADA = "Ada";
  private static final String GEN_LAST_NAME_KEEP = "keep";
  private static final String GEN_KEY_ADA_NULL = "Ada_null";
  private static final String GEN_KEY_ADA_KEEP = "Ada_keep";
  private static final String GEN_FIRST_NAME_ALAN = "Alan";
  private static final String GEN_LAST_NAME_TURING = "Turing";
  private static final String GEN_KEY_ALAN = "Alan_Turing";
  private static final String GEN_KEY_ALL_NULL = "empty_null";
  private static final String GEN_COMPOSITE_CODE = "a";
  private static final String GEN_COMPOSITE_CODE_KEY = GEN_COMPOSITE_CODE + "_gen";

  private static final UUID SAMPLE_UUID = UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
  private static final UUID SECOND_UUID = UUID.fromString("b1ffcd00-0d1c-4fa9-8c7e-7cc0ce491b22");

  private static final DateTimeFormatter TIMESTAMP_NTZ_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);
  private static final String SAMPLE_TIMESTAMP_TEXT = "2022-08-05T08:23:11Z";
  private static final String UPDATED_TIMESTAMP_TEXT = "2024-03-10T14:05:09Z";
  private static final Timestamp SAMPLE_SPANNER_TIMESTAMP =
      Timestamp.parseTimestampDuration(SAMPLE_TIMESTAMP_TEXT);
  private static final Timestamp UPDATED_SPANNER_TIMESTAMP =
      Timestamp.parseTimestampDuration(UPDATED_TIMESTAMP_TEXT);
  private static final Instant SAMPLE_INSTANT = Instant.parse(SAMPLE_TIMESTAMP_TEXT);
  private static final Instant UPDATED_INSTANT = Instant.parse(UPDATED_TIMESTAMP_TEXT);
  // pgjdbc sends the Dataflow worker JVM's default timezone (UTC) in its startup packet, overriding
  // both the server default and options=-c TimeZone=UTC. Reading via to_char avoids test-JVM
  // timezone and DST shifts; pinning the worker session timezone requires connectionInitSql in
  // PostgreSQLSpToSrcSourceConnector.
  private static final String SAMPLE_TIMESTAMP_NTZ = TIMESTAMP_NTZ_FORMATTER.format(SAMPLE_INSTANT);
  private static final String UPDATED_TIMESTAMP_NTZ =
      TIMESTAMP_NTZ_FORMATTER.format(UPDATED_INSTANT);

  private static final String SAMPLE_DATE_TEXT = "2012-09-17";
  private static final String UPDATED_DATE_TEXT = "2024-02-29";
  private static final String SAMPLE_TIME = "10:10:10";
  private static final String UPDATED_TIME = "23:59:59";
  private static final String SAMPLE_TIMETZ = "10:10:10+05:30";
  private static final String UPDATED_TIMETZ = "18:45:00-03:30";

  // Base64 of ASCII "x5800" and "abc", respectively.
  private static final String SAMPLE_BASE64 = "eDU4MDA=";
  private static final String SAMPLE_BASE64_HEX = toPostgresHex(SAMPLE_BASE64);
  private static final String SAMPLE_BYTES_TEXT_BASE64 = "YWJj";
  private static final String SAMPLE_BYTES_TEXT_HEX = toPostgresHex(SAMPLE_BYTES_TEXT_BASE64);

  private static final String ENUM_HAPPY = "happy";
  private static final String ENUM_SAD = "sad";
  private static final String SAMPLE_JSONB_PK = "{\"k\": \"v\"}";
  private static final Pattern DLQ_JSON_PATTERN = Pattern.compile(".*\\.json$");

  private static final List<DataTypeTable> DATA_TYPE_TABLES = buildDataTypeTables();
  private static final List<PkCase> PK_CASES = buildPkCases();
  private static final Map<String, String> PK_ID_SELECT_EXPRS =
      Map.of(
          "pk_time_table", textCast("id"),
          "pk_timestamp_ntz_table", timestampNtzExpr("id"),
          "pk_jsonb_table", textCast("id"),
          "pk_enum_table", textCast("id"));

  private PipelineLauncher.LaunchInfo jobInfo;
  private SpannerResourceManager spannerResourceManager;
  private SpannerResourceManager spannerMetadataResourceManager;
  private PostgresResourceManager jdbcResourceManager;
  private GcsResourceManager gcsResourceManager;
  private PubsubResourceManager pubsubResourceManager;

  @Before
  public void setUp() throws Exception {
    // Assign before executing DDL so cleanUp() still deletes the database if DDL fails.
    spannerResourceManager = setUpSpannerResourceManager();
    createSpannerDDL(spannerResourceManager, SPANNER_DDL_RESOURCE);
    spannerMetadataResourceManager = createSpannerMetadataDatabase();

    jdbcResourceManager = PostgresResourceManager.builder("rr-pg-" + testName).build();
    loadSQLFileResource(jdbcResourceManager, POSTGRES_SCHEMA_FILE_RESOURCE);
    seedConflictingAllPkRowInPostgreSQL();

    gcsResourceManager = setUpSpannerITGcsResourceManager();
    createAndUploadShardConfigToGcs(
        gcsResourceManager, jdbcResourceManager, PG_CONNECTION_PROPERTIES);

    pubsubResourceManager = setUpPubSubResourceManager();
    SubscriptionName subscriptionName =
        createPubsubResources(
            getClass().getSimpleName(),
            pubsubResourceManager,
            getGcsPath("dlq", gcsResourceManager)
                .replace("gs://" + gcsResourceManager.getBucket(), ""),
            gcsResourceManager);

    jobInfo =
        launchDataflowJob(
            gcsResourceManager,
            spannerResourceManager,
            spannerMetadataResourceManager,
            subscriptionName.toString(),
            /* identifierSuffix= */ null,
            /* shardingCustomJarPath= */ null,
            /* shardingCustomClassName= */ null,
            /* sourceDbTimezoneOffset= */ null,
            /* customTransformation= */ null,
            SOURCE_POSTGRESQL,
            Map.of("maxShardConnections", MAX_SHARD_CONNECTIONS));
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

  /**
   * Verifies end-to-end INSERT, UPDATE (including non-NULL to NULL and back), DELETE, and empty DLQ
   * replication into PostgreSQL.
   */
  @Test
  public void spannerToPostgreSQLDataTypes() throws SQLException {
    Instant deadline = Instant.now().plus(TOTAL_WAIT_BUDGET);
    List<String> failures = new ArrayList<>();

    PhaseOutcome insertOutcome = verifyInsertPhase(deadline, failures);
    if (insertOutcome.canContinue()) {
      PhaseOutcome updateOutcome =
          verifyUpdatePhase(insertOutcome.readyTables(), deadline, failures);
      if (updateOutcome.canContinue()) {
        PhaseOutcome restoreOutcome =
            verifyNullRestorePhase(updateOutcome.readyTables(), deadline, failures);
        if (restoreOutcome.canContinue()) {
          verifyDeletePhase(restoreOutcome.readyTables(), deadline, failures);
        }
      }
    }

    collectDlqFailures(failures);
    assertWithMessage("PostgreSQL replication failures:\n%s", String.join("\n", failures))
        .that(failures)
        .isEmpty();
  }

  private void seedConflictingAllPkRowInPostgreSQL() throws SQLException {
    // Pre-seed one row so Spanner's INSERT of the same key hits ON CONFLICT DO NOTHING.
    String sql =
        "INSERT INTO " + quotePgIdentifier(ALL_PK_TABLE) + " (\"id1\", \"id2\") VALUES (?, ?)";
    try (Connection conn = openPostgresConnection();
        PreparedStatement stmt = conn.prepareStatement(sql)) {
      stmt.setLong(1, 1L);
      stmt.setString(2, ALL_PK_EXISTING_ID2);
      stmt.executeUpdate();
    }
  }

  private PhaseOutcome verifyInsertPhase(Instant deadline, List<String> failures)
      throws SQLException {
    writeInitialDataTypeRowsInSpanner();
    upsertPkCrudRowsInSpanner(buildPkCrudExpectedRowCounts().keySet(), VALUE_INITIAL);
    writeInitialStructuralRowsInSpanner();

    Map<String, Integer> expectedCounts = buildInitialExpectedRowCounts();
    PipelineOperator.Result result =
        waitWithinBudget(
            "Phase 1 (INSERT)",
            deadline,
            INITIAL_WAIT_TIMEOUT,
            buildAtLeastRowCountCondition(expectedCounts),
            failures);
    if (result == null) {
      return new PhaseOutcome(Set.of(), /* pipelineAlive= */ false);
    }

    List<TableExpectation> expectations = buildInitialExpectations();
    Set<String> passedTables = verifyTables("Phase 1 (INSERT)", expectations, failures);
    return new PhaseOutcome(passedTables, isPipelineAlive(result));
  }

  private PhaseOutcome verifyUpdatePhase(
      Set<String> readyTables, Instant deadline, List<String> failures) throws SQLException {
    List<Mutation> mutations = new ArrayList<>();
    List<PredicateCheck> checks = new ArrayList<>();
    List<TableExpectation> expectations = new ArrayList<>();
    Set<String> untouchedReady = new LinkedHashSet<>();

    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      if (!readyTables.contains(spec.table())) {
        continue;
      }
      mutations.add(
          Mutation.newInsertOrUpdateBuilder(spec.table())
              .set("id")
              .to(1L)
              .set(spec.column())
              .to(spec.nullValue())
              .build());
      checks.add(
          new PredicateCheck(
              spec.table(),
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(spec.table())
                  + " WHERE \"id\" = 1 AND "
                  + quotePgIdentifier(spec.column())
                  + " IS NULL",
              List.of(),
              1));
      expectations.add(spec.expectationWithRow1(/* row1Expected= */ null));
    }

    Map<String, Integer> pkCounts = buildPkCrudExpectedRowCounts();
    Set<String> readyPkTables = new LinkedHashSet<>();
    for (Map.Entry<String, Integer> entry : pkCounts.entrySet()) {
      String table = entry.getKey();
      if (!readyTables.contains(table)) {
        continue;
      }
      readyPkTables.add(table);
      // Wait for at least expectedCount updated rows so duplicate inserts from a broken ON CONFLICT
      // exit polling early and fail immediately in verifyTables instead of timing out.
      checks.add(
          new PredicateCheck(
              table,
              "SELECT COUNT(*) FROM " + quotePgIdentifier(table) + " WHERE \"val\" = ?",
              List.of(VALUE_UPDATED),
              entry.getValue()));
      expectations.add(buildPkTableExpectation(table, VALUE_UPDATED));
    }

    if (readyTables.contains(ALL_PK_TABLE)) {
      untouchedReady.add(ALL_PK_TABLE);
    }

    if (readyTables.contains(COMPOSITE_PK_TABLE)) {
      mutations.add(buildCompositePkMutation(1L, SAMPLE_UUID, VALUE_UPDATED));
      checks.add(
          new PredicateCheck(
              COMPOSITE_PK_TABLE,
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(COMPOSITE_PK_TABLE)
                  + " WHERE \"k1\" = 1 AND \"val\" = ?",
              List.of(VALUE_UPDATED),
              1));
      expectations.add(
          new TableExpectation(
              COMPOSITE_PK_TABLE,
              "SELECT \"k1\", \"k2\", \"val\" FROM " + quotePgIdentifier(COMPOSITE_PK_TABLE),
              List.of(
                  Map.of("k1", 1, "k2", SAMPLE_UUID, "val", VALUE_UPDATED),
                  Map.of("k1", 1, "k2", SECOND_UUID, "val", VALUE_INITIAL))));
    }

    if (readyTables.contains(GENERATED_PK_TABLE)) {
      // Keep first_name, val, and updated_at identical on Ada_null and Ada_keep so last_name IS
      // NULL is the sole predicate separating them when Ada_null is deleted in Phase 4.
      mutations.add(
          buildGeneratedPkMutation(
              GEN_FIRST_NAME_ADA, /* lastName= */ null, VALUE_UPDATED, /* updatedAt= */ null));
      mutations.add(
          buildGeneratedPkMutation(
              GEN_FIRST_NAME_ADA, GEN_LAST_NAME_KEEP, VALUE_UPDATED, /* updatedAt= */ null));
      checks.add(
          new PredicateCheck(
              GENERATED_PK_TABLE,
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(GENERATED_PK_TABLE)
                  + " WHERE \"first_name\" = ? AND \"val\" = ? AND \"updated_at\" IS NULL"
                  + " AND \"full_name\" IN (?, ?)",
              List.of(GEN_FIRST_NAME_ADA, VALUE_UPDATED, GEN_KEY_ADA_NULL, GEN_KEY_ADA_KEEP),
              2));
      expectations.add(buildGeneratedPkExpectation(buildUpdatedGeneratedPkRows()));
    }

    if (readyTables.contains(GENERATED_COMPOSITE_PK_TABLE)) {
      mutations.add(buildGeneratedCompositePkMutation(1L, GEN_COMPOSITE_CODE, VALUE_UPDATED));
      checks.add(
          new PredicateCheck(
              GENERATED_COMPOSITE_PK_TABLE,
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(GENERATED_COMPOSITE_PK_TABLE)
                  + " WHERE \"tenant_id\" = 1 AND \"val\" = ?",
              List.of(VALUE_UPDATED),
              1));
      expectations.add(
          buildGeneratedCompositePkExpectation(
              List.of(
                  buildGeneratedCompositePkRow(1L, VALUE_UPDATED),
                  buildGeneratedCompositePkRow(2L, VALUE_INITIAL))));
    }

    if (readyTables.contains(QUOTED_TABLE)) {
      mutations.add(buildQuotedTableMutation(1L, VALUE_UPDATED));
      checks.add(
          new PredicateCheck(
              QUOTED_TABLE,
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(QUOTED_TABLE)
                  + " WHERE \"id\" = 1 AND "
                  + quotePgIdentifier(QUOTED_COLUMN)
                  + " = ?",
              List.of(VALUE_UPDATED),
              1));
      expectations.add(buildQuotedTableExpectation(VALUE_UPDATED));
    }

    if (checks.isEmpty()) {
      return new PhaseOutcome(untouchedReady, /* pipelineAlive= */ true);
    }

    if (!mutations.isEmpty()) {
      spannerResourceManager.write(mutations);
    }
    if (!readyPkTables.isEmpty()) {
      upsertPkCrudRowsInSpanner(readyPkTables, VALUE_UPDATED);
    }

    PipelineOperator.Result result =
        waitWithinBudget(
            "Phase 2 (UPDATE)",
            deadline,
            POST_WARMUP_WAIT_TIMEOUT,
            buildPredicateCondition(
                "Checking Phase 2 updates across " + checks.size() + " tables", checks),
            failures);
    if (result == null) {
      return new PhaseOutcome(Set.of(), /* pipelineAlive= */ false);
    }

    Set<String> passed = verifyTables("Phase 2 (UPDATE)", expectations, failures);
    passed.addAll(untouchedReady);
    return new PhaseOutcome(passed, isPipelineAlive(result));
  }

  private PhaseOutcome verifyNullRestorePhase(
      Set<String> readyTables, Instant deadline, List<String> failures) throws SQLException {
    List<Mutation> mutations = new ArrayList<>();
    List<PredicateCheck> checks = new ArrayList<>();
    List<TableExpectation> expectations = new ArrayList<>();
    Set<String> dataTypeTableNames = new LinkedHashSet<>();

    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      dataTypeTableNames.add(spec.table());
      if (!readyTables.contains(spec.table())) {
        continue;
      }
      mutations.add(
          Mutation.newInsertOrUpdateBuilder(spec.table())
              .set("id")
              .to(1L)
              .set(spec.column())
              .to(spec.restoredRow().spannerValue())
              .build());
      // Phase 2 verified row 1 is NULL, so IS NOT NULL signals that the restore arrived.
      checks.add(
          new PredicateCheck(
              spec.table(),
              "SELECT COUNT(*) FROM "
                  + quotePgIdentifier(spec.table())
                  + " WHERE \"id\" = 1 AND "
                  + quotePgIdentifier(spec.column())
                  + " IS NOT NULL",
              List.of(),
              1));
      expectations.add(spec.expectationWithRow1(spec.restoredRow().expectedPgValue()));
    }

    Set<String> untouchedReady = new LinkedHashSet<>(readyTables);
    untouchedReady.removeAll(dataTypeTableNames);

    if (checks.isEmpty()) {
      return new PhaseOutcome(untouchedReady, /* pipelineAlive= */ true);
    }

    spannerResourceManager.write(mutations);
    PipelineOperator.Result result =
        waitWithinBudget(
            "Phase 3 (NULL -> non-NULL UPDATE)",
            deadline,
            POST_WARMUP_WAIT_TIMEOUT,
            buildPredicateCondition(
                "Checking Phase 3 non-NULL restores across " + checks.size() + " tables", checks),
            failures);
    if (result == null) {
      return new PhaseOutcome(Set.of(), /* pipelineAlive= */ false);
    }

    Set<String> passed = verifyTables("Phase 3 (NULL -> non-NULL UPDATE)", expectations, failures);
    passed.addAll(untouchedReady);
    return new PhaseOutcome(passed, isPipelineAlive(result));
  }

  private void verifyDeletePhase(Set<String> readyTables, Instant deadline, List<String> failures)
      throws SQLException {
    List<Mutation> deletes = new ArrayList<>();
    Map<String, Integer> expectedRemainingCounts = new LinkedHashMap<>();
    List<TableExpectation> survivingExpectations = new ArrayList<>();
    List<String> expectedEmptyTables = new ArrayList<>();

    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      if (!readyTables.contains(spec.table())) {
        continue;
      }
      deletes.add(Mutation.delete(spec.table(), Key.of(1L)));
      expectedRemainingCounts.put(spec.table(), spec.rows().size() - 1);
      survivingExpectations.add(spec.expectationWithoutRow1());
    }

    for (PkCase pkCase : PK_CASES) {
      if (readyTables.contains(pkCase.table())) {
        deletes.add(Mutation.delete(pkCase.table(), pkCase.spannerKey()));
      }
    }
    for (String pkTable : buildPkCrudExpectedRowCounts().keySet()) {
      if (readyTables.contains(pkTable)) {
        expectedRemainingCounts.put(pkTable, 0);
        expectedEmptyTables.add(pkTable);
      }
    }

    if (readyTables.contains(ALL_PK_TABLE)) {
      deletes.add(Mutation.delete(ALL_PK_TABLE, Key.of(1L, ALL_PK_EXISTING_ID2)));
      expectedRemainingCounts.put(ALL_PK_TABLE, 1);
      survivingExpectations.add(
          new TableExpectation(
              ALL_PK_TABLE,
              "SELECT \"id1\", \"id2\" FROM " + quotePgIdentifier(ALL_PK_TABLE),
              List.of(Map.of("id1", 2L, "id2", ALL_PK_NEW_ID2))));
    }

    if (readyTables.contains(COMPOSITE_PK_TABLE)) {
      deletes.add(Mutation.delete(COMPOSITE_PK_TABLE, Key.of(1L, SAMPLE_UUID)));
      expectedRemainingCounts.put(COMPOSITE_PK_TABLE, 1);
      survivingExpectations.add(
          new TableExpectation(
              COMPOSITE_PK_TABLE,
              "SELECT \"k1\", \"k2\", \"val\" FROM " + quotePgIdentifier(COMPOSITE_PK_TABLE),
              List.of(Map.of("k1", 1, "k2", SECOND_UUID, "val", VALUE_INITIAL))));
    }

    if (readyTables.contains(GENERATED_PK_TABLE)) {
      deletes.add(Mutation.delete(GENERATED_PK_TABLE, Key.of(GEN_KEY_ADA_NULL)));
      deletes.add(Mutation.delete(GENERATED_PK_TABLE, Key.of(GEN_KEY_ALAN)));
      deletes.add(Mutation.delete(GENERATED_PK_TABLE, Key.of(GEN_KEY_ALL_NULL)));
      expectedRemainingCounts.put(GENERATED_PK_TABLE, 1);
      survivingExpectations.add(
          buildGeneratedPkExpectation(
              List.of(
                  buildGeneratedPkRow(
                      GEN_FIRST_NAME_ADA,
                      GEN_LAST_NAME_KEEP,
                      VALUE_UPDATED,
                      /* updatedAt= */ null,
                      GEN_KEY_ADA_KEEP))));
    }

    if (readyTables.contains(GENERATED_COMPOSITE_PK_TABLE)) {
      deletes.add(
          Mutation.delete(GENERATED_COMPOSITE_PK_TABLE, Key.of(1L, GEN_COMPOSITE_CODE_KEY)));
      expectedRemainingCounts.put(GENERATED_COMPOSITE_PK_TABLE, 1);
      survivingExpectations.add(
          buildGeneratedCompositePkExpectation(
              List.of(buildGeneratedCompositePkRow(2L, VALUE_INITIAL))));
    }

    if (readyTables.contains(QUOTED_TABLE)) {
      deletes.add(Mutation.delete(QUOTED_TABLE, Key.of(1L)));
      expectedRemainingCounts.put(QUOTED_TABLE, 0);
      expectedEmptyTables.add(QUOTED_TABLE);
    }

    if (expectedRemainingCounts.isEmpty()) {
      return;
    }

    spannerResourceManager.write(deletes);
    PipelineOperator.Result result =
        waitWithinBudget(
            "Phase 4 (DELETE)",
            deadline,
            POST_WARMUP_WAIT_TIMEOUT,
            buildAtMostRowCountCondition(expectedRemainingCounts),
            failures);
    if (result == null) {
      return;
    }

    verifyTables("Phase 4 (DELETE)", survivingExpectations, failures);
    // When CONDITION_MET holds, COUNT(*) <= 0 already proved every expected-empty table is at 0;
    // only re-query them after a non-matching wait result to list which tables still hold rows.
    if (result != PipelineOperator.Result.CONDITION_MET && !expectedEmptyTables.isEmpty()) {
      try (Connection conn = openPostgresConnection()) {
        Map<String, Long> actualCounts = queryRowCounts(conn, expectedEmptyTables);
        for (String table : expectedEmptyTables) {
          long actual = actualCounts.getOrDefault(table, -1L);
          if (actual != 0L) {
            failures.add(
                String.format(
                    "Phase 4 (DELETE) table %s: expected 0 remaining rows, actual %d",
                    table, actual));
          }
        }
      }
    }
  }

  private void writeInitialDataTypeRowsInSpanner() {
    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      List<Mutation> mutations = new ArrayList<>(spec.rows().size());
      for (int i = 0; i < spec.rows().size(); i++) {
        mutations.add(
            Mutation.newInsertOrUpdateBuilder(spec.table())
                .set("id")
                .to(i + 1L)
                .set(spec.column())
                .to(spec.rows().get(i).spannerValue())
                .build());
      }
      spannerResourceManager.write(mutations);
    }
  }

  private void upsertPkCrudRowsInSpanner(Set<String> tables, String value) {
    List<Mutation> mutations = new ArrayList<>();
    for (PkCase pkCase : PK_CASES) {
      if (tables.contains(pkCase.table())) {
        mutations.add(
            Mutation.newInsertOrUpdateBuilder(pkCase.table())
                .set("id")
                .to(pkCase.spannerId())
                .set("val")
                .to(value)
                .build());
      }
    }
    spannerResourceManager.write(mutations);
  }

  private void writeInitialStructuralRowsInSpanner() {
    List<Mutation> mutations =
        List.of(
            Mutation.newInsertOrUpdateBuilder(ALL_PK_TABLE)
                .set("id1")
                .to(1L)
                .set("id2")
                .to(ALL_PK_EXISTING_ID2)
                .build(),
            Mutation.newInsertOrUpdateBuilder(ALL_PK_TABLE)
                .set("id1")
                .to(2L)
                .set("id2")
                .to(ALL_PK_NEW_ID2)
                .build(),
            buildCompositePkMutation(1L, SAMPLE_UUID, VALUE_INITIAL),
            buildCompositePkMutation(1L, SECOND_UUID, VALUE_INITIAL),
            buildGeneratedPkMutation(
                GEN_FIRST_NAME_ADA, /* lastName= */ null, VALUE_INITIAL, SAMPLE_SPANNER_TIMESTAMP),
            buildGeneratedPkMutation(
                GEN_FIRST_NAME_ADA, GEN_LAST_NAME_KEEP, VALUE_INITIAL, SAMPLE_SPANNER_TIMESTAMP),
            buildGeneratedPkMutation(
                GEN_FIRST_NAME_ALAN, GEN_LAST_NAME_TURING, VALUE_INITIAL, SAMPLE_SPANNER_TIMESTAMP),
            buildGeneratedPkMutation(
                /* firstName= */ null,
                /* lastName= */ null,
                /* value= */ null,
                /* updatedAt= */ null),
            buildGeneratedCompositePkMutation(1L, GEN_COMPOSITE_CODE, VALUE_INITIAL),
            buildGeneratedCompositePkMutation(2L, GEN_COMPOSITE_CODE, VALUE_INITIAL),
            buildQuotedTableMutation(1L, VALUE_INITIAL));
    spannerResourceManager.write(mutations);
  }

  @Nullable
  private PipelineOperator.Result waitWithinBudget(
      String phase,
      Instant deadline,
      Duration maxPhaseTimeout,
      ConditionCheck condition,
      List<String> failures) {
    Duration remaining = Duration.between(Instant.now(), deadline);
    if (remaining.isZero() || remaining.isNegative()) {
      failures.add(
          String.format("Skipped %s: total wait budget of %s exhausted", phase, TOTAL_WAIT_BUDGET));
      return null;
    }
    Duration timeout = remaining.compareTo(maxPhaseTimeout) < 0 ? remaining : maxPhaseTimeout;
    if (timeout.compareTo(Duration.ofSeconds(1)) < 0) {
      timeout = Duration.ofSeconds(1);
    }
    PipelineOperator.Result result =
        pipelineOperator().waitForCondition(createConfig(jobInfo, timeout), condition);
    LOG.info("{} wait finished with result {}", phase, result);
    if (result != PipelineOperator.Result.CONDITION_MET) {
      failures.add(String.format("%s wait did not meet conditions: %s", phase, result));
    }
    return result;
  }

  private ConditionCheck buildAtLeastRowCountCondition(Map<String, Integer> expectedCounts) {
    return buildRowCountCondition(expectedCounts, RowCountComparison.AT_LEAST);
  }

  private ConditionCheck buildAtMostRowCountCondition(Map<String, Integer> expectedCounts) {
    return buildRowCountCondition(expectedCounts, RowCountComparison.AT_MOST);
  }

  private ConditionCheck buildRowCountCondition(
      Map<String, Integer> expectedCounts, RowCountComparison comparison) {
    Preconditions.checkArgument(!expectedCounts.isEmpty(), "expectedCounts must not be empty");
    List<String> tables = new ArrayList<>(expectedCounts.keySet());
    return new ConditionCheck() {
      @Override
      protected String getDescription() {
        return String.format(
            "Checking row counts (%s expected) across %d tables",
            comparison.symbol, expectedCounts.size());
      }

      @Override
      protected CheckResult check() {
        try (Connection conn = openPostgresConnection()) {
          Map<String, Long> actualCounts = queryRowCounts(conn, tables);
          List<String> unmet = new ArrayList<>();
          for (Map.Entry<String, Integer> entry : expectedCounts.entrySet()) {
            long actual = actualCounts.getOrDefault(entry.getKey(), -1L);
            int expected = entry.getValue();
            if (!comparison.matches(actual, expected)) {
              unmet.add(
                  String.format(
                      "%s (expected %s %d, actual %d)",
                      entry.getKey(), comparison.symbol, expected, actual));
            }
          }
          return new CheckResult(
              unmet.isEmpty(),
              unmet.isEmpty() ? "all matched" : "pending: " + String.join(", ", unmet));
        } catch (SQLException e) {
          return new CheckResult(false, "row-count query failed: " + e.getMessage());
        }
      }
    };
  }

  private ConditionCheck buildPredicateCondition(String description, List<PredicateCheck> checks) {
    Preconditions.checkArgument(!checks.isEmpty(), "checks must not be empty");
    return new ConditionCheck() {
      @Override
      protected String getDescription() {
        return description;
      }

      @Override
      protected CheckResult check() {
        // Reuse one try-with-resources connection instead of jdbcResourceManager.readTable, which
        // leaves its JDBC Connection unclosed in beam-it-jdbc.
        try (Connection conn = openPostgresConnection()) {
          List<String> unmet = new ArrayList<>();
          for (PredicateCheck predicate : checks) {
            long actual = queryCount(conn, predicate.sql(), predicate.params());
            if (actual < predicate.minCount()) {
              unmet.add(
                  String.format(
                      "%s (expected >= %d, actual %d)",
                      predicate.table(), predicate.minCount(), actual));
            }
          }
          return new CheckResult(
              unmet.isEmpty(),
              unmet.isEmpty() ? "all matched" : "pending: " + String.join(", ", unmet));
        } catch (SQLException e) {
          return new CheckResult(false, "predicate query failed: " + e.getMessage());
        }
      }
    };
  }

  private Set<String> verifyTables(
      String phase, List<TableExpectation> expectations, List<String> failures)
      throws SQLException {
    Set<String> passed = new LinkedHashSet<>();
    try (Connection conn = openPostgresConnection()) {
      for (TableExpectation expectation : expectations) {
        List<Map<String, Object>> actualRows = readRows(conn, expectation.selectSql());
        List<Map<String, Object>> expectedRows = normalizeRows(expectation.expectedRows());
        try {
          assertWithMessage("%s table %s", phase, expectation.table())
              .that(actualRows)
              .containsExactlyElementsIn(expectedRows);
          passed.add(expectation.table());
        } catch (AssertionError e) {
          failures.add(e.getMessage());
        }
      }
    }
    return passed;
  }

  private void collectDlqFailures(List<String> failures) {
    // DLQWriteTransform buffers errors in 1-minute processing-time windows and writes up to 20
    // shards per firing, so check both subpaths for non-empty JSON artifacts.
    for (String prefix : List.of("dlq/severe/", "dlq/retry/")) {
      List<Artifact> artifacts = gcsResourceManager.listArtifacts(prefix, DLQ_JSON_PATTERN);
      List<String> nonEmpty = new ArrayList<>();
      for (Artifact artifact : artifacts) {
        int size = artifact.contents().length;
        if (size > 0) {
          nonEmpty.add(String.format("%s (%d bytes)", artifact.name(), size));
        }
      }
      if (!nonEmpty.isEmpty()) {
        failures.add(
            String.format(
                "Expected empty DLQ under %s, found %d non-empty file(s): %s",
                prefix, nonEmpty.size(), String.join(", ", nonEmpty)));
      }
    }
  }

  private Connection openPostgresConnection() throws SQLException {
    return DriverManager.getConnection(
        jdbcResourceManager.getUri(),
        jdbcResourceManager.getUsername(),
        jdbcResourceManager.getPassword());
  }

  private static boolean isPipelineAlive(PipelineOperator.Result result) {
    return result == PipelineOperator.Result.CONDITION_MET
        || result == PipelineOperator.Result.TIMEOUT;
  }

  private static Map<String, Long> queryRowCounts(Connection conn, List<String> tables)
      throws SQLException {
    String sql =
        tables.stream()
            .map(
                table ->
                    "SELECT '"
                        + table.replace("'", "''")
                        + "' AS table_name, COUNT(*) AS row_count FROM "
                        + quotePgIdentifier(table))
            .collect(Collectors.joining(" UNION ALL "));
    Map<String, Long> counts = new LinkedHashMap<>(tables.size());
    try (Statement stmt = conn.createStatement();
        ResultSet rs = stmt.executeQuery(sql)) {
      while (rs.next()) {
        counts.put(rs.getString(1), rs.getLong(2));
      }
    }
    return counts;
  }

  private static long queryCount(Connection conn, String sql, List<Object> params)
      throws SQLException {
    try (PreparedStatement stmt = conn.prepareStatement(sql)) {
      for (int i = 0; i < params.size(); i++) {
        stmt.setObject(i + 1, params.get(i));
      }
      try (ResultSet rs = stmt.executeQuery()) {
        Preconditions.checkState(rs.next(), "COUNT(*) query returned no rows: %s", sql);
        return rs.getLong(1);
      }
    }
  }

  private static List<Map<String, Object>> readRows(Connection conn, String selectSql)
      throws SQLException {
    List<Map<String, Object>> rows = new ArrayList<>();
    try (Statement stmt = conn.createStatement();
        ResultSet rs = stmt.executeQuery(selectSql)) {
      ResultSetMetaData meta = rs.getMetaData();
      int columnCount = meta.getColumnCount();
      while (rs.next()) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 1; i <= columnCount; i++) {
          row.put(meta.getColumnLabel(i), normalizeValue(rs.getObject(i)));
        }
        rows.add(row);
      }
    }
    return rows;
  }

  private static List<Map<String, Object>> normalizeRows(List<Map<String, Object>> rows) {
    List<Map<String, Object>> normalized = new ArrayList<>(rows.size());
    for (Map<String, Object> row : rows) {
      Map<String, Object> copy = new LinkedHashMap<>();
      for (Map.Entry<String, Object> entry : row.entrySet()) {
        copy.put(entry.getKey(), normalizeValue(entry.getValue()));
      }
      normalized.add(copy);
    }
    return normalized;
  }

  /**
   * Normalizes JDBC values that lack value-based or timezone-independent equality while preserving
   * {@code null} (distinct from literal {@code "NULL"}), {@code Float}/{@code Double} types, {@code
   * NaN}, and the sign bit of {@code -0.0d} (via {@link Double#equals}).
   */
  @Nullable
  private static Object normalizeValue(@Nullable Object value) {
    if (value instanceof byte[] bytes) {
      return Base64.getEncoder().encodeToString(bytes);
    }
    if (value instanceof java.sql.Timestamp timestamp) {
      return timestamp.toInstant();
    }
    if (value instanceof java.sql.Date date) {
      return date.toLocalDate();
    }
    return value;
  }

  private static Mutation buildCompositePkMutation(long k1, UUID k2, String value) {
    return Mutation.newInsertOrUpdateBuilder(COMPOSITE_PK_TABLE)
        .set("k1")
        .to(k1)
        .set("k2")
        .to(Value.uuid(k2))
        .set("val")
        .to(value)
        .build();
  }

  private static Mutation buildGeneratedPkMutation(
      @Nullable String firstName,
      @Nullable String lastName,
      @Nullable String value,
      @Nullable Timestamp updatedAt) {
    return Mutation.newInsertOrUpdateBuilder(GENERATED_PK_TABLE)
        .set("first_name")
        .to(firstName)
        .set("last_name")
        .to(lastName)
        .set("val")
        .to(value)
        .set("updated_at")
        .to(updatedAt)
        .build();
  }

  private static Mutation buildGeneratedCompositePkMutation(
      long tenantId, String code, String value) {
    return Mutation.newInsertOrUpdateBuilder(GENERATED_COMPOSITE_PK_TABLE)
        .set("tenant_id")
        .to(tenantId)
        .set("code")
        .to(code)
        .set("val")
        .to(value)
        .build();
  }

  private static Mutation buildQuotedTableMutation(long id, String value) {
    return Mutation.newInsertOrUpdateBuilder(QUOTED_TABLE)
        .set("id")
        .to(id)
        .set(QUOTED_COLUMN)
        .to(value)
        .build();
  }

  private static Map<String, Integer> buildInitialExpectedRowCounts() {
    Map<String, Integer> counts = new LinkedHashMap<>();
    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      counts.put(spec.table(), spec.rows().size());
    }
    counts.putAll(buildPkCrudExpectedRowCounts());
    counts.put(ALL_PK_TABLE, 2);
    counts.put(COMPOSITE_PK_TABLE, 2);
    counts.put(GENERATED_PK_TABLE, 4);
    counts.put(GENERATED_COMPOSITE_PK_TABLE, 2);
    counts.put(QUOTED_TABLE, 1);
    return counts;
  }

  private static Map<String, Integer> buildPkCrudExpectedRowCounts() {
    return PK_CASES.stream()
        .collect(
            Collectors.groupingBy(
                PkCase::table, LinkedHashMap::new, Collectors.summingInt(pkCase -> 1)));
  }

  private static List<TableExpectation> buildInitialExpectations() {
    List<TableExpectation> expectations = new ArrayList<>();
    for (DataTypeTable spec : DATA_TYPE_TABLES) {
      expectations.add(spec.initialExpectation());
    }
    for (String pkTable : buildPkCrudExpectedRowCounts().keySet()) {
      expectations.add(buildPkTableExpectation(pkTable, VALUE_INITIAL));
    }
    expectations.add(
        new TableExpectation(
            ALL_PK_TABLE,
            "SELECT \"id1\", \"id2\" FROM " + quotePgIdentifier(ALL_PK_TABLE),
            List.of(
                Map.of("id1", 1L, "id2", ALL_PK_EXISTING_ID2),
                Map.of("id1", 2L, "id2", ALL_PK_NEW_ID2))));
    expectations.add(
        new TableExpectation(
            COMPOSITE_PK_TABLE,
            "SELECT \"k1\", \"k2\", \"val\" FROM " + quotePgIdentifier(COMPOSITE_PK_TABLE),
            List.of(
                Map.of("k1", 1, "k2", SAMPLE_UUID, "val", VALUE_INITIAL),
                Map.of("k1", 1, "k2", SECOND_UUID, "val", VALUE_INITIAL))));
    expectations.add(buildGeneratedPkExpectation(buildInitialGeneratedPkRows()));
    expectations.add(
        buildGeneratedCompositePkExpectation(
            List.of(
                buildGeneratedCompositePkRow(1L, VALUE_INITIAL),
                buildGeneratedCompositePkRow(2L, VALUE_INITIAL))));
    expectations.add(buildQuotedTableExpectation(VALUE_INITIAL));
    return expectations;
  }

  private static TableExpectation buildPkTableExpectation(String table, String expectedValue) {
    String idExpr = PK_ID_SELECT_EXPRS.getOrDefault(table, "\"id\"");
    String selectSql = "SELECT " + idExpr + " AS \"id\", \"val\" FROM " + quotePgIdentifier(table);
    List<Map<String, Object>> rows = new ArrayList<>();
    for (PkCase pkCase : PK_CASES) {
      if (pkCase.table().equals(table)) {
        rows.add(Map.of("id", pkCase.expectedPgId(), "val", expectedValue));
      }
    }
    return new TableExpectation(table, selectSql, rows);
  }

  private static TableExpectation buildGeneratedPkExpectation(List<Map<String, Object>> rows) {
    return new TableExpectation(
        GENERATED_PK_TABLE,
        "SELECT \"first_name\", \"last_name\", \"val\", \"updated_at\", \"full_name\" FROM "
            + quotePgIdentifier(GENERATED_PK_TABLE),
        rows);
  }

  private static List<Map<String, Object>> buildInitialGeneratedPkRows() {
    return List.of(
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ADA,
            /* lastName= */ null,
            VALUE_INITIAL,
            SAMPLE_INSTANT,
            GEN_KEY_ADA_NULL),
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ADA,
            GEN_LAST_NAME_KEEP,
            VALUE_INITIAL,
            SAMPLE_INSTANT,
            GEN_KEY_ADA_KEEP),
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ALAN, GEN_LAST_NAME_TURING, VALUE_INITIAL, SAMPLE_INSTANT, GEN_KEY_ALAN),
        buildGeneratedPkRow(
            /* firstName= */ null,
            /* lastName= */ null,
            /* value= */ null,
            /* updatedAt= */ null,
            GEN_KEY_ALL_NULL));
  }

  private static List<Map<String, Object>> buildUpdatedGeneratedPkRows() {
    return List.of(
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ADA,
            /* lastName= */ null,
            VALUE_UPDATED,
            /* updatedAt= */ null,
            GEN_KEY_ADA_NULL),
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ADA,
            GEN_LAST_NAME_KEEP,
            VALUE_UPDATED,
            /* updatedAt= */ null,
            GEN_KEY_ADA_KEEP),
        buildGeneratedPkRow(
            GEN_FIRST_NAME_ALAN, GEN_LAST_NAME_TURING, VALUE_INITIAL, SAMPLE_INSTANT, GEN_KEY_ALAN),
        buildGeneratedPkRow(
            /* firstName= */ null,
            /* lastName= */ null,
            /* value= */ null,
            /* updatedAt= */ null,
            GEN_KEY_ALL_NULL));
  }

  private static Map<String, Object> buildGeneratedPkRow(
      @Nullable String firstName,
      @Nullable String lastName,
      @Nullable String value,
      @Nullable Instant updatedAt,
      String fullName) {
    Map<String, Object> row = new LinkedHashMap<>();
    row.put("first_name", firstName);
    row.put("last_name", lastName);
    row.put("val", value);
    row.put("updated_at", updatedAt);
    row.put("full_name", fullName);
    return row;
  }

  private static TableExpectation buildGeneratedCompositePkExpectation(
      List<Map<String, Object>> rows) {
    return new TableExpectation(
        GENERATED_COMPOSITE_PK_TABLE,
        "SELECT \"tenant_id\", \"code\", \"val\", \"code_key\" FROM "
            + quotePgIdentifier(GENERATED_COMPOSITE_PK_TABLE),
        rows);
  }

  private static Map<String, Object> buildGeneratedCompositePkRow(long tenantId, String value) {
    return Map.of(
        "tenant_id", tenantId,
        "code", GEN_COMPOSITE_CODE,
        "val", value,
        "code_key", GEN_COMPOSITE_CODE_KEY);
  }

  private static TableExpectation buildQuotedTableExpectation(String expectedValue) {
    return new TableExpectation(
        QUOTED_TABLE,
        "SELECT \"id\", "
            + quotePgIdentifier(QUOTED_COLUMN)
            + " FROM "
            + quotePgIdentifier(QUOTED_TABLE),
        List.of(Map.of("id", 1L, QUOTED_COLUMN, expectedValue)));
  }

  private static List<DataTypeTable> buildDataTypeTables() {
    return List.of(
        DataTypeTable.of(
            "bool_table",
            List.of(
                new DataTypeRow(Value.bool(false), false),
                new DataTypeRow(Value.bool(true), true),
                new DataTypeRow(Value.bool(null), null)),
            Value.bool(null),
            new DataTypeRow(Value.bool(true), true)),
        // pgjdbc returns Integer from ResultSet.getObject for both smallint and integer.
        DataTypeTable.of(
            "smallint_table",
            List.of(
                new DataTypeRow(Value.int64(7L), 7),
                new DataTypeRow(Value.int64((long) Short.MAX_VALUE), (int) Short.MAX_VALUE),
                new DataTypeRow(Value.int64((long) Short.MIN_VALUE), (int) Short.MIN_VALUE),
                new DataTypeRow(Value.int64(null), null)),
            Value.int64(null),
            new DataTypeRow(Value.int64(-7L), -7)),
        DataTypeTable.of(
            "integer_table",
            List.of(
                new DataTypeRow(Value.int64(42L), 42),
                new DataTypeRow(Value.int64((long) Integer.MAX_VALUE), Integer.MAX_VALUE),
                new DataTypeRow(Value.int64((long) Integer.MIN_VALUE), Integer.MIN_VALUE),
                new DataTypeRow(Value.int64(null), null)),
            Value.int64(null),
            new DataTypeRow(Value.int64(-42L), -42)),
        DataTypeTable.of(
            "int64_table",
            List.of(
                new DataTypeRow(Value.int64(30L), 30L),
                new DataTypeRow(Value.int64((long) Integer.MAX_VALUE), (long) Integer.MAX_VALUE),
                new DataTypeRow(Value.int64((long) Integer.MIN_VALUE), (long) Integer.MIN_VALUE),
                new DataTypeRow(Value.int64(Long.MAX_VALUE), Long.MAX_VALUE),
                new DataTypeRow(Value.int64(Long.MIN_VALUE), Long.MIN_VALUE),
                new DataTypeRow(Value.int64(null), null)),
            Value.int64(null),
            new DataTypeRow(Value.int64(99L), 99L)),
        DataTypeTable.of(
            "float64_table",
            List.of(
                new DataTypeRow(Value.float64(52.67d), 52.67d),
                new DataTypeRow(Value.float64(1.7E308d), 1.7E308d),
                new DataTypeRow(Value.float64(-1.7E308d), -1.7E308d),
                new DataTypeRow(Value.float64(-0.0d), -0.0d),
                new DataTypeRow(Value.float64(Double.NaN), Double.NaN),
                new DataTypeRow(Value.float64(Double.POSITIVE_INFINITY), Double.POSITIVE_INFINITY),
                new DataTypeRow(Value.float64(Double.NEGATIVE_INFINITY), Double.NEGATIVE_INFINITY),
                new DataTypeRow(Value.float64(null), null)),
            Value.float64(null),
            new DataTypeRow(Value.float64(Double.NaN), Double.NaN)),
        DataTypeTable.of(
            "real_table",
            List.of(
                new DataTypeRow(Value.float32(1.1f), 1.1f),
                new DataTypeRow(Value.float32(Float.NaN), Float.NaN),
                new DataTypeRow(Value.float32(Float.POSITIVE_INFINITY), Float.POSITIVE_INFINITY),
                new DataTypeRow(Value.float32(Float.NEGATIVE_INFINITY), Float.NEGATIVE_INFINITY),
                new DataTypeRow(Value.float32(null), null)),
            Value.float32(null),
            new DataTypeRow(Value.float32(Float.NaN), Float.NaN)),
        DataTypeTable.of(
            "numeric_table",
            List.of(
                new DataTypeRow(Value.numeric(new BigDecimal("68.75")), new BigDecimal("68.75")),
                new DataTypeRow(Value.numeric(new BigDecimal("-68.75")), new BigDecimal("-68.75")),
                new DataTypeRow(
                    Value.numeric(new BigDecimal("-12345678901234567890123456789.123456789")),
                    new BigDecimal("-12345678901234567890123456789.123456789")),
                new DataTypeRow(Value.numeric(null), null)),
            Value.numeric(null),
            new DataTypeRow(Value.numeric(new BigDecimal("99.25")), new BigDecimal("99.25"))),
        DataTypeTable.of(
            "string_table",
            List.of(
                new DataTypeRow(Value.string("abc"), "abc"),
                new DataTypeRow(Value.string("x".repeat(100)), "x".repeat(100)),
                new DataTypeRow(Value.string("a\u0000b"), "ab"),
                new DataTypeRow(Value.string("NULL"), "NULL"),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("restored"), "restored")),
        DataTypeTable.of(
            "varchar_table",
            List.of(
                new DataTypeRow(Value.string("hello"), "hello"),
                new DataTypeRow(Value.string("v".repeat(50)), "v".repeat(50)),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("world"), "world")),
        DataTypeTable.of(
            "char_table",
            List.of(
                new DataTypeRow(
                    Value.string("abc"), Strings.padEnd("abc", CHAR_COLUMN_LENGTH, ' ')),
                new DataTypeRow(Value.string("0123456789"), "0123456789"),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("xyz"), Strings.padEnd("xyz", CHAR_COLUMN_LENGTH, ' '))),
        DataTypeTable.withSelectExpr(
            "name_table",
            textCast("name_col"),
            List.of(
                new DataTypeRow(Value.string("pg_ident"), "pg_ident"),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("pg_ident_2"), "pg_ident_2")),
        DataTypeTable.of(
            "bytes_table",
            List.of(
                new DataTypeRow(Value.bytesFromBase64(SAMPLE_BASE64), SAMPLE_BASE64),
                new DataTypeRow(Value.bytesFromBase64(""), ""),
                new DataTypeRow(Value.bytesFromBase64(null), null)),
            Value.bytesFromBase64(null),
            new DataTypeRow(
                Value.bytesFromBase64(SAMPLE_BYTES_TEXT_BASE64), SAMPLE_BYTES_TEXT_BASE64)),
        DataTypeTable.of(
            "date_table",
            List.of(
                new DataTypeRow(
                    Value.date(Date.parseDate(SAMPLE_DATE_TEXT)),
                    LocalDate.parse(SAMPLE_DATE_TEXT)),
                new DataTypeRow(Value.date(null), null)),
            Value.date(null),
            new DataTypeRow(
                Value.date(Date.parseDate(UPDATED_DATE_TEXT)), LocalDate.parse(UPDATED_DATE_TEXT))),
        DataTypeTable.withSelectExpr(
            "time_table",
            textCast("time_col"),
            List.of(
                new DataTypeRow(Value.string(SAMPLE_TIME), SAMPLE_TIME),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string(UPDATED_TIME), UPDATED_TIME)),
        DataTypeTable.withSelectExpr(
            "timetz_table",
            textCast("timetz_col"),
            List.of(
                new DataTypeRow(Value.string(SAMPLE_TIMETZ), SAMPLE_TIMETZ),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string(UPDATED_TIMETZ), UPDATED_TIMETZ)),
        DataTypeTable.of(
            "timestamp_table",
            List.of(
                new DataTypeRow(Value.timestamp(SAMPLE_SPANNER_TIMESTAMP), SAMPLE_INSTANT),
                new DataTypeRow(Value.timestamp(null), null)),
            Value.timestamp(null),
            new DataTypeRow(Value.timestamp(UPDATED_SPANNER_TIMESTAMP), UPDATED_INSTANT)),
        DataTypeTable.withSelectExpr(
            "timestamp_ntz_table",
            timestampNtzExpr("timestamp_ntz_col"),
            List.of(
                new DataTypeRow(Value.timestamp(SAMPLE_SPANNER_TIMESTAMP), SAMPLE_TIMESTAMP_NTZ),
                new DataTypeRow(Value.timestamp(null), null)),
            Value.timestamp(null),
            new DataTypeRow(Value.timestamp(UPDATED_SPANNER_TIMESTAMP), UPDATED_TIMESTAMP_NTZ)),
        DataTypeTable.withSelectExpr(
            "json_table",
            textCast("json_col"),
            List.of(
                new DataTypeRow(Value.json("{\"key\": \"value1\"}"), "{\"key\": \"value1\"}"),
                new DataTypeRow(Value.json("{\"key\": \"value2\"}"), "{\"key\": \"value2\"}"),
                new DataTypeRow(
                    Value.json("{\"k\": \"'; DROP TABLE json_table; --\"}"),
                    "{\"k\": \"'; DROP TABLE json_table; --\"}"),
                new DataTypeRow(Value.json(null), null)),
            Value.json(null),
            new DataTypeRow(Value.json("{\"key\": \"updated\"}"), "{\"key\": \"updated\"}")),
        DataTypeTable.withSelectExpr(
            "plain_json_table",
            textCast("plain_json_col"),
            List.of(
                new DataTypeRow(Value.json("{\"key\":\"value1\"}"), "{\"key\":\"value1\"}"),
                new DataTypeRow(Value.json(null), null)),
            Value.json(null),
            new DataTypeRow(Value.json("{\"key\":\"updated\"}"), "{\"key\":\"updated\"}")),
        DataTypeTable.of(
            "uuid_table",
            List.of(
                new DataTypeRow(Value.uuid(SAMPLE_UUID), SAMPLE_UUID),
                new DataTypeRow(Value.uuid(null), null)),
            Value.uuid(null),
            new DataTypeRow(Value.uuid(SECOND_UUID), SECOND_UUID)),
        DataTypeTable.withSelectExpr(
            "enum_table",
            textCast("enum_col"),
            List.of(
                new DataTypeRow(Value.string(ENUM_HAPPY), ENUM_HAPPY),
                new DataTypeRow(Value.string(ENUM_SAD), ENUM_SAD),
                // Verifies NUL-byte stripping on a Types.OTHER (USER-DEFINED) column.
                new DataTypeRow(Value.string("hap\u0000py"), ENUM_HAPPY),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string(ENUM_SAD), ENUM_SAD)),
        DataTypeTable.of(
            "bytes_to_text_table",
            List.of(
                new DataTypeRow(
                    Value.bytesFromBase64(SAMPLE_BYTES_TEXT_BASE64), SAMPLE_BYTES_TEXT_HEX),
                new DataTypeRow(Value.bytesFromBase64(""), "\\x"),
                new DataTypeRow(Value.bytesFromBase64(null), null)),
            Value.bytesFromBase64(null),
            new DataTypeRow(Value.bytesFromBase64(SAMPLE_BASE64), SAMPLE_BASE64_HEX)),
        DataTypeTable.of(
            "string_to_bool_table",
            List.of(
                new DataTypeRow(Value.string("true"), true),
                new DataTypeRow(Value.string("false"), false),
                new DataTypeRow(Value.string("t"), true),
                new DataTypeRow(Value.string("f"), false),
                new DataTypeRow(Value.string("1"), true),
                new DataTypeRow(Value.string("0"), false),
                new DataTypeRow(Value.string("yes"), true),
                new DataTypeRow(Value.string("no"), false),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("no"), false)),
        // Read as text so PostgreSQL numeric NaN/Infinity/-Infinity do not fail BigDecimal parsing.
        DataTypeTable.withSelectExpr(
            "string_to_numeric_table",
            textCast("string_to_numeric_col"),
            List.of(
                new DataTypeRow(Value.string("42"), "42"),
                new DataTypeRow(Value.string("-12.34"), "-12.34"),
                new DataTypeRow(Value.string("1.234567890123456789E+10"), "12345678901.23456789"),
                new DataTypeRow(Value.string("NaN"), "NaN"),
                new DataTypeRow(Value.string("Infinity"), "Infinity"),
                new DataTypeRow(Value.string("-Infinity"), "-Infinity"),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("-99.5"), "-99.5")),
        DataTypeTable.of(
            "string_to_uuid_table",
            List.of(
                new DataTypeRow(Value.string(SAMPLE_UUID.toString()), SAMPLE_UUID),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string(SECOND_UUID.toString()), SECOND_UUID)),
        DataTypeTable.withSelectExpr(
            "string_to_array_table",
            textCast("string_to_array_col"),
            List.of(
                new DataTypeRow(Value.string("{a,b,c}"), "{a,b,c}"),
                new DataTypeRow(Value.string(null), null)),
            Value.string(null),
            new DataTypeRow(Value.string("{x,y}"), "{x,y}")));
  }

  private static List<PkCase> buildPkCases() {
    return List.of(
        new PkCase("pk_bool_table", Value.bool(true), Key.of(true), true),
        // pgjdbc returns Integer for both smallint and integer.
        new PkCase("pk_smallint_table", Value.int64(7L), Key.of(7L), 7),
        new PkCase("pk_int_table", Value.int64(42L), Key.of(42L), 42),
        // Cloud Spanner forbids NaN in FLOAT64 key columns and treats -0.0 as equal to 0.0 in keys;
        // both are covered in float64_table instead.
        new PkCase("pk_double_precision_table", Value.float64(2.25d), Key.of(2.25d), 2.25d),
        new PkCase(
            "pk_double_precision_table",
            Value.float64(Double.POSITIVE_INFINITY),
            Key.of(Double.POSITIVE_INFINITY),
            Double.POSITIVE_INFINITY),
        new PkCase(
            "pk_double_precision_table",
            Value.float64(Double.NEGATIVE_INFINITY),
            Key.of(Double.NEGATIVE_INFINITY),
            Double.NEGATIVE_INFINITY),
        // Spanner PK uses FLOAT64 (not FLOAT32) because GoogleSQL Spanner disallows FLOAT32 key
        // columns (and ChangeEventSpannerConvertor.changeEventToPrimaryKey lacks FLOAT32 support,
        // b/179070999); PostgreSQL column is real.
        new PkCase("pk_real_table", Value.float64(1.1d), Key.of(1.1d), 1.1f),
        new PkCase(
            "pk_real_table",
            Value.float64(Double.POSITIVE_INFINITY),
            Key.of(Double.POSITIVE_INFINITY),
            Float.POSITIVE_INFINITY),
        new PkCase(
            "pk_real_table",
            Value.float64(Double.NEGATIVE_INFINITY),
            Key.of(Double.NEGATIVE_INFINITY),
            Float.NEGATIVE_INFINITY),
        new PkCase(
            "pk_numeric_table",
            Value.numeric(new BigDecimal("123.45")),
            Key.of(new BigDecimal("123.45")),
            new BigDecimal("123.45")),
        new PkCase(
            "pk_text_table",
            Value.string("it's a \"pk\""),
            Key.of("it's a \"pk\""),
            "it's a \"pk\""),
        new PkCase("pk_char_table", Value.string("0123456789"), Key.of("0123456789"), "0123456789"),
        // Shorter than character(10) (blank-padded by PostgreSQL) and explicit trailing space,
        // using distinct prefixes so the two keys do not collide under bpchar equality.
        new PkCase(
            "pk_char_table",
            Value.string("abc"),
            Key.of("abc"),
            Strings.padEnd("abc", CHAR_COLUMN_LENGTH, ' ')),
        new PkCase(
            "pk_char_table",
            Value.string("def "),
            Key.of("def "),
            Strings.padEnd("def ", CHAR_COLUMN_LENGTH, ' ')),
        // Keep BYTES-PK tables to one non-"NULL" key until SourceWriterFn decodes Change Stream
        // BYTES shadow-table keys as Base64 instead of unvalidated hex via
        // ChangeEventTypeConvertor.
        new PkCase(
            "pk_bytea_table",
            Value.bytesFromBase64(SAMPLE_BASE64),
            Key.of(ByteArray.fromBase64(SAMPLE_BASE64)),
            SAMPLE_BASE64),
        new PkCase(
            "pk_bytes_to_text_table",
            Value.bytesFromBase64(SAMPLE_BYTES_TEXT_BASE64),
            Key.of(ByteArray.fromBase64(SAMPLE_BYTES_TEXT_BASE64)),
            SAMPLE_BYTES_TEXT_HEX),
        new PkCase(
            "pk_date_table",
            Value.date(Date.parseDate(SAMPLE_DATE_TEXT)),
            Key.of(Date.parseDate(SAMPLE_DATE_TEXT)),
            LocalDate.parse(SAMPLE_DATE_TEXT)),
        new PkCase("pk_time_table", Value.string(SAMPLE_TIME), Key.of(SAMPLE_TIME), SAMPLE_TIME),
        new PkCase(
            "pk_timestamptz_table",
            Value.timestamp(SAMPLE_SPANNER_TIMESTAMP),
            Key.of(SAMPLE_SPANNER_TIMESTAMP),
            SAMPLE_INSTANT),
        new PkCase(
            "pk_timestamp_ntz_table",
            Value.timestamp(SAMPLE_SPANNER_TIMESTAMP),
            Key.of(SAMPLE_SPANNER_TIMESTAMP),
            SAMPLE_TIMESTAMP_NTZ),
        new PkCase(
            "pk_jsonb_table",
            Value.string(SAMPLE_JSONB_PK),
            Key.of(SAMPLE_JSONB_PK),
            SAMPLE_JSONB_PK),
        new PkCase("pk_uuid_table", Value.uuid(SAMPLE_UUID), Key.of(SAMPLE_UUID), SAMPLE_UUID),
        new PkCase("pk_enum_table", Value.string(ENUM_HAPPY), Key.of(ENUM_HAPPY), ENUM_HAPPY));
  }

  private static String toPostgresHex(String base64) {
    return "\\x" + HexFormat.of().formatHex(Base64.getDecoder().decode(base64));
  }

  private static String quotePgIdentifier(String identifier) {
    return "\"" + identifier.replace("\"", "\"\"") + "\"";
  }

  private static String textCast(String column) {
    return quotePgIdentifier(column) + "::text";
  }

  private static String timestampNtzExpr(String column) {
    return "to_char(" + quotePgIdentifier(column) + ", 'YYYY-MM-DD HH24:MI:SS')";
  }

  private enum RowCountComparison {
    AT_LEAST(">=") {
      @Override
      boolean matches(long actual, long expected) {
        return actual >= expected;
      }
    },
    AT_MOST("<=") {
      @Override
      boolean matches(long actual, long expected) {
        return actual >= 0 && actual <= expected;
      }
    };

    private final String symbol;

    RowCountComparison(String symbol) {
      this.symbol = symbol;
    }

    abstract boolean matches(long actual, long expected);
  }

  private record PhaseOutcome(Set<String> readyTables, boolean pipelineAlive) {
    boolean canContinue() {
      return pipelineAlive && !readyTables.isEmpty();
    }
  }

  private record DataTypeRow(Value spannerValue, @Nullable Object expectedPgValue) {}

  private record DataTypeTable(
      String table,
      String column,
      String selectExpr,
      List<DataTypeRow> rows,
      Value nullValue,
      DataTypeRow restoredRow) {

    static DataTypeTable of(
        String table, List<DataTypeRow> rows, Value nullValue, DataTypeRow restoredRow) {
      String column = columnFor(table);
      return new DataTypeTable(
          table, column, quotePgIdentifier(column), rows, nullValue, restoredRow);
    }

    static DataTypeTable withSelectExpr(
        String table,
        String selectExpr,
        List<DataTypeRow> rows,
        Value nullValue,
        DataTypeRow restoredRow) {
      return new DataTypeTable(table, columnFor(table), selectExpr, rows, nullValue, restoredRow);
    }

    TableExpectation initialExpectation() {
      return buildExpectation(/* includeRow1= */ true, rows.get(0).expectedPgValue());
    }

    TableExpectation expectationWithRow1(@Nullable Object row1Expected) {
      return buildExpectation(/* includeRow1= */ true, row1Expected);
    }

    TableExpectation expectationWithoutRow1() {
      return buildExpectation(/* includeRow1= */ false, /* row1Expected= */ null);
    }

    private TableExpectation buildExpectation(boolean includeRow1, @Nullable Object row1Expected) {
      List<Map<String, Object>> expected = new ArrayList<>();
      for (int i = includeRow1 ? 0 : 1; i < rows.size(); i++) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", i + 1L);
        row.put(column, i == 0 ? row1Expected : rows.get(i).expectedPgValue());
        expected.add(row);
      }
      String selectSql =
          "SELECT \"id\", "
              + selectExpr
              + " AS "
              + quotePgIdentifier(column)
              + " FROM "
              + quotePgIdentifier(table);
      return new TableExpectation(table, selectSql, expected);
    }

    private static String columnFor(String table) {
      return table.replace("_table", "_col");
    }
  }

  private record PkCase(String table, Value spannerId, Key spannerKey, Object expectedPgId) {}

  private record PredicateCheck(String table, String sql, List<Object> params, long minCount) {}

  private record TableExpectation(
      String table, String selectSql, List<Map<String, Object>> expectedRows) {}
}
