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
package com.google.cloud.teleport.v2.templates.oracle;

import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Struct;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.cloud.teleport.v2.templates.DataStreamToSpanner;
import com.google.cloud.teleport.v2.templates.DataStreamToSpannerITBase;
import com.google.common.collect.ImmutableList;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.conditions.ChainedConditionCheck;
import org.apache.beam.it.conditions.ConditionCheck;
import org.apache.beam.it.gcp.datastream.DatastreamResourceManager;
import org.apache.beam.it.gcp.datastream.OracleSource;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.spanner.conditions.SpannerRowsCheck;
import org.apache.beam.it.gcp.spanner.matchers.SpannerAsserts;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(DataStreamToSpanner.class)
@RunWith(JUnit4.class)
public class OracleDataStreamToSpannerEventsIT extends DataStreamToSpannerITBase {

  private static final Logger LOG =
      LoggerFactory.getLogger(OracleDataStreamToSpannerEventsIT.class);

  private static final String TABLE1 = "Users";
  private static final String TABLE2 = "Movie";
  private static final String TABLE_SAME_TXN = "SameTxnEvents";
  private static final String LARGE_CLOB_PAYLOAD = "A".repeat(4000) + "B".repeat(2000);

  private static final String SPANNER_DDL_RESOURCE =
      "oracle/OracleDataStreamToSpannerEventsIT/oracle-google_standard_sql-spanner-schema.sql";

  private static HashSet<OracleDataStreamToSpannerEventsIT> testInstances = new HashSet<>();
  private static PipelineLauncher.LaunchInfo jobInfo;

  public static PubsubResourceManager pubsubResourceManager;
  public static SpannerResourceManager spannerResourceManager;
  public static GcsResourceManager gcsResourceManager;
  public static DatastreamResourceManager datastreamResourceManager;
  private static String oracleUser;

  @Before
  public void setUp() throws Exception {
    skipBaseCleanup = true;
    synchronized (OracleDataStreamToSpannerEventsIT.class) {
      testInstances.add(this);
      if (jobInfo == null) {
        try {
          setUpSharedResources();
        } catch (Exception e) {
          LOG.error("Setup failed, cleaning up the resources created so far.", e);
          try {
            cleanUpSharedResources(List.of(this));
          } catch (RuntimeException cleanupError) {
            e.addSuppressed(cleanupError);
          }
          throw e;
        }
      }
    }
  }

  /** Creates the shared resources and launches the Dataflow job (sets {@link #jobInfo}). */
  private void setUpSharedResources() throws Exception {
    datastreamResourceManager =
        DatastreamResourceManager.builder(testName, PROJECT, REGION)
            .setCredentialsProvider(credentialsProvider)
            .setPrivateConnectivity("datastream-connect-2")
            .build();

    spannerResourceManager = setUpSpannerResourceManager();
    pubsubResourceManager = setUpPubSubResourceManager();
    gcsResourceManager = setUpSpannerITGcsResourceManager();
    createSpannerDDL(spannerResourceManager, SPANNER_DDL_RESOURCE);

    oracleUser = SharedOracleLiveITContainer.setupOracleIsolatedUser();

    SharedOracleLiveITContainer.executeSqlScript(
        oracleUser, "oracle/OracleDataStreamToSpannerEventsIT/oracle-schema.sql");

    OracleSource jdbcSource =
        SharedOracleLiveITContainer.oracleSourceBuilder(oracleUser)
            .setAllowedTables(
                Map.of(
                    oracleUser.toUpperCase(),
                    List.of("Movie", "Users", "Authors", "Articles", "Books", "SameTxnEvents")))
            .build();

    jobInfo =
        launchDataflowJob(
            getClass().getSimpleName(),
            null,
            null,
            "OracleDataStreamToSpannerEventsIT",
            spannerResourceManager,
            pubsubResourceManager,
            new HashMap<>() {
              {
                put("inputFileFormat", "avro");
                put("workerMachineType", "n1-standard-4");
                put("datastreamSourceType", "oracle");
              }
            },
            null,
            null,
            gcsResourceManager,
            datastreamResourceManager,
            null,
            jdbcSource);
  }

  @AfterClass
  public static void cleanUp() {
    try {
      cleanUpSharedResources(testInstances);
    } finally {
      testInstances.clear();
    }
  }

  /**
   * Cleans up the Dataflow jobs of the given test instances, the shared resource managers and the
   * isolated Oracle user, then resets them so that a later setup (after a failed one) starts clean.
   */
  private static void cleanUpSharedResources(
      Collection<OracleDataStreamToSpannerEventsIT> instances) {
    try {
      SharedOracleLiveITContainer.cleanUpTestResources(
          instances,
          Arrays.asList(oracleUser),
          spannerResourceManager,
          pubsubResourceManager,
          gcsResourceManager,
          datastreamResourceManager);
    } finally {
      spannerResourceManager = null;
      pubsubResourceManager = null;
      gcsResourceManager = null;
      datastreamResourceManager = null;
      oracleUser = null;
      jobInfo = null;
    }
  }

  @Test
  public void migrationTestWithUpdatesAndDeletes() {
    ChainedConditionCheck conditionCheck =
        ChainedConditionCheck.builder(
                List.of(
                    writeUsersInitialData(),
                    SpannerRowsCheck.builder(spannerResourceManager, TABLE1)
                        .setMinRows(3)
                        .setMaxRows(3)
                        .build(),
                    writeUsersNextData(),
                    checkUsersTableContents()))
            .build();

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForCondition(createConfig(jobInfo, Duration.ofMinutes(15)), conditionCheck);

    assertThatResult(result).meetsConditions();

    try {
      Thread.sleep(CUTOVER_MILLIS);
    } catch (InterruptedException e) {
    }
    assertUsersTableContents();
  }

  @Test
  public void migrationTestWithInsertsOnly() {
    ChainedConditionCheck conditionCheck =
        ChainedConditionCheck.builder(
                List.of(
                    writeMovieInitialData(),
                    SpannerRowsCheck.builder(spannerResourceManager, TABLE2)
                        .setMinRows(2)
                        .setMaxRows(2)
                        .build()))
            .build();

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForCondition(createConfig(jobInfo, Duration.ofMinutes(15)), conditionCheck);

    assertThatResult(result).meetsConditions();
    assertMovieTableContents();
  }

  @Test
  public void interleavedAndFKAndIndexTest() {
    ChainedConditionCheck conditionCheck =
        ChainedConditionCheck.builder(
                List.of(
                    writeArticlesInitialData(),
                    SpannerRowsCheck.builder(spannerResourceManager, "Articles")
                        .setMinRows(4)
                        .setMaxRows(4)
                        .build(),
                    SpannerRowsCheck.builder(spannerResourceManager, "Books")
                        .setMinRows(4)
                        .setMaxRows(4)
                        .build(),
                    SpannerRowsCheck.builder(spannerResourceManager, "Authors")
                        .setMinRows(4)
                        .setMaxRows(4)
                        .build()))
            .build();

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForCondition(createConfig(jobInfo, Duration.ofMinutes(15)), conditionCheck);

    assertThatResult(result).meetsConditions();

    assertAuthorsTable();
    assertBooksTable();
    assertArticlesTable();
  }

  /**
   * Regression test for intra-transaction same-PK mutations and out-of-line CLOB inserts, which
   * share the same Oracle (timestamp, scn) and rely on Datastream sort_keys to avoid being skipped.
   */
  @Test
  public void migrationTestWithSameTransactionEvents() {
    ChainedConditionCheck conditionCheck =
        ChainedConditionCheck.builder(
                List.of(
                    writeSameTxnPhase1(),
                    checkSameTxnPhase1Contents(),
                    writeSameTxnPhase2(),
                    checkSameTxnFinalContents()))
            .build();

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForCondition(createConfig(jobInfo, Duration.ofMinutes(15)), conditionCheck);

    assertThatResult(result).meetsConditions();

    try {
      Thread.sleep(CUTOVER_MILLIS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    assertSameTxnFinalContents();
  }

  private ConditionCheck writeUsersInitialData() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write initial Users data";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Users\"(\"id\",\"name\",\"age\",\"subscribed\",\"plan\",\"startDate\")"
                    + " VALUES (1, 'Tester Kumar', 30, 0, 'A', TO_DATE('2023-01-01', 'YYYY-MM-DD'));"
                    + " INSERT INTO \"Users\"(\"id\",\"name\",\"age\",\"subscribed\",\"plan\","
                    + "\"startDate\") VALUES (2, 'Tester Yadav', 33, 1, 'B',"
                    + " TO_DATE('2023-03-04', 'YYYY-MM-DD'));"
                    + " INSERT INTO \"Users\"(\"id\",\"name\",\"age\",\"subscribed\",\"plan\","
                    + "\"startDate\") VALUES (3, 'Tester Gupta', 36, 0, 'C',"
                    + " TO_DATE('2023-06-07', 'YYYY-MM-DD'))");
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent initial Users data");
      }
    };
  }

  /** Deletes user 2, updates user 3 and inserts user 4. */
  private ConditionCheck writeUsersNextData() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write next Users data";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "DELETE FROM \"Users\" WHERE \"id\" = 2;"
                    + " UPDATE \"Users\" SET \"age\" = 50, \"plan\" = 'Z' WHERE \"id\" = 3;"
                    + " INSERT INTO \"Users\"(\"id\",\"name\",\"age\",\"subscribed\",\"plan\","
                    + "\"startDate\") VALUES (4, 'Tester', 38, 1, 'D',"
                    + " TO_DATE('2023-09-10', 'YYYY-MM-DD'))");
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent next Users data");
      }
    };
  }

  /**
   * Waits for the Users table to reach its final contents, i.e. for the delete and the update to
   * have been applied too (the row count alone does not change with them).
   */
  private ConditionCheck checkUsersTableContents() {
    return new ConditionCheck() {
      @Override
      protected String getDescription() {
        return "Check Users table contents";
      }

      @Override
      protected CheckResult check() {
        try {
          assertUsersTableContents();
          return new CheckResult(true, "Users table contains the expected rows");
        } catch (AssertionError e) {
          return new CheckResult(false, "Users table does not contain the expected rows yet");
        }
      }
    };
  }

  private ConditionCheck writeMovieInitialData() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write Movie data";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Movie\"(\"id\",\"name\",\"startTime\",\"actor\") VALUES (1, 'movie1',"
                    + " TO_TIMESTAMP('2023-01-01 12:12:12', 'YYYY-MM-DD HH24:MI:SS'), 12345.09876)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Movie\"(\"id\",\"name\",\"startTime\",\"actor\") VALUES (2, 'movie2',"
                    + " TO_TIMESTAMP('2023-11-25 17:10:12', 'YYYY-MM-DD HH24:MI:SS'), 931.5123)");
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent Movie data");
      }
    };
  }

  private ConditionCheck writeArticlesInitialData() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write Articles data";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSql(
                oracleUser, "INSERT INTO \"Authors\"(\"author_id\",\"name\") VALUES (1, 'a1')");
            SharedOracleLiveITContainer.executeSql(
                oracleUser, "INSERT INTO \"Authors\"(\"author_id\",\"name\") VALUES (2, 'a2')");
            SharedOracleLiveITContainer.executeSql(
                oracleUser, "INSERT INTO \"Authors\"(\"author_id\",\"name\") VALUES (3, 'a3')");
            SharedOracleLiveITContainer.executeSql(
                oracleUser, "INSERT INTO \"Authors\"(\"author_id\",\"name\") VALUES (4, 'a4')");

            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Articles\"(\"id\",\"name\",\"published_date\",\"author_id\") VALUES"
                    + " (1, 'Article001', TO_DATE('2024-01-01', 'YYYY-MM-DD'), 1)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Articles\"(\"id\",\"name\",\"published_date\",\"author_id\") VALUES"
                    + " (2, 'Article002', TO_DATE('2024-01-01', 'YYYY-MM-DD'), 1)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Articles\"(\"id\",\"name\",\"published_date\",\"author_id\") VALUES"
                    + " (3, 'Article004', TO_DATE('2024-01-01', 'YYYY-MM-DD'), 4)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Articles\"(\"id\",\"name\",\"published_date\",\"author_id\") VALUES"
                    + " (4, 'Article005', TO_DATE('2024-01-01', 'YYYY-MM-DD'), 3)");

            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Books\"(\"id\",\"title\",\"author_id\") VALUES (1, 'Book005', 3)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Books\"(\"id\",\"title\",\"author_id\") VALUES (2, 'Book002', 3)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Books\"(\"id\",\"title\",\"author_id\") VALUES (3, 'Book004', 4)");
            SharedOracleLiveITContainer.executeSql(
                oracleUser,
                "INSERT INTO \"Books\"(\"id\",\"title\",\"author_id\") VALUES (4, 'Book005', 2)");
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent Articles data");
      }
    };
  }

  private void assertUsersTableContents() {
    List<Map<String, Object>> events = new ArrayList<>();
    events.add(
        Map.of(
            "id",
            1,
            "name",
            "Tester Kumar",
            "age",
            30,
            "subscribed",
            false,
            "plan",
            "A",
            "startDate",
            Timestamp.parseTimestamp("2023-01-01T00:00:00Z")));
    events.add(
        Map.of(
            "id",
            3,
            "name",
            "Tester Gupta",
            "age",
            50,
            "subscribed",
            false,
            "plan",
            "Z",
            "startDate",
            Timestamp.parseTimestamp("2023-06-07T00:00:00Z")));
    events.add(
        Map.of(
            "id",
            4,
            "name",
            "Tester",
            "age",
            38,
            "subscribed",
            true,
            "plan",
            "D",
            "startDate",
            Timestamp.parseTimestamp("2023-09-10T00:00:00Z")));
    SpannerAsserts.assertThatStructs(spannerResourceManager.runQuery("select * from Users"))
        .hasRecordsUnorderedCaseInsensitiveColumns(events);
    // The row of the deleted user 2 must be gone too.
    Assert.assertEquals(events.size(), (long) spannerResourceManager.getRowCount(TABLE1));
  }

  private void assertMovieTableContents() {
    List<Map<String, Object>> events = new ArrayList<>();
    events.add(
        Map.of(
            "id",
            1,
            "name",
            "movie1",
            "startTime",
            Timestamp.parseTimestamp("2023-01-01T12:12:12Z")));
    events.add(
        Map.of(
            "id",
            2,
            "name",
            "movie2",
            "startTime",
            Timestamp.parseTimestamp("2023-11-25T17:10:12Z")));
    SpannerAsserts.assertThatStructs(
            spannerResourceManager.runQuery(
                "select id, name, startTime from Movie where id in (1, 2)"))
        .hasRecordsUnorderedCaseInsensitiveColumns(events);

    ImmutableList<Struct> numericVals =
        spannerResourceManager.runQuery("select actor from Movie order by id");
    Assert.assertEquals(12345.09876, numericVals.get(0).getBigDecimal(0).doubleValue(), 0.00000001);
    Assert.assertEquals(931.5123, numericVals.get(1).getBigDecimal(0).doubleValue(), 0.00000001);
  }

  private void assertAuthorsTable() {
    List<Map<String, Object>> events = new ArrayList<>();
    events.add(Map.of("author_id", 1, "name", "a1"));
    events.add(Map.of("author_id", 2, "name", "a2"));
    events.add(Map.of("author_id", 3, "name", "a3"));
    events.add(Map.of("author_id", 4, "name", "a4"));
    SpannerAsserts.assertThatStructs(spannerResourceManager.runQuery("select * from Authors"))
        .hasRecordsUnorderedCaseInsensitiveColumns(events);
  }

  private void assertBooksTable() {
    List<Map<String, Object>> events = new ArrayList<>();
    events.add(Map.of("id", 1, "title", "Book005", "author_id", 3));
    events.add(Map.of("id", 2, "title", "Book002", "author_id", 3));
    events.add(Map.of("id", 3, "title", "Book004", "author_id", 4));
    events.add(Map.of("id", 4, "title", "Book005", "author_id", 2));
    SpannerAsserts.assertThatStructs(
            spannerResourceManager.runQuery("select * from Books@{FORCE_INDEX=author_id_6}"))
        .hasRecordsUnorderedCaseInsensitiveColumns(events);
  }

  private void assertArticlesTable() {
    List<Map<String, Object>> events = new ArrayList<>();
    events.add(
        Map.of(
            "id",
            1,
            "name",
            "Article001",
            "published_date",
            Timestamp.parseTimestamp("2024-01-01T00:00:00Z"),
            "author_id",
            1));
    events.add(
        Map.of(
            "id",
            2,
            "name",
            "Article002",
            "published_date",
            Timestamp.parseTimestamp("2024-01-01T00:00:00Z"),
            "author_id",
            1));
    events.add(
        Map.of(
            "id",
            3,
            "name",
            "Article004",
            "published_date",
            Timestamp.parseTimestamp("2024-01-01T00:00:00Z"),
            "author_id",
            4));
    events.add(
        Map.of(
            "id",
            4,
            "name",
            "Article005",
            "published_date",
            Timestamp.parseTimestamp("2024-01-01T00:00:00Z"),
            "author_id",
            3));
    SpannerAsserts.assertThatStructs(
            spannerResourceManager.runQuery("select * from Articles@{FORCE_INDEX=author_id}"))
        .hasRecordsUnorderedCaseInsensitiveColumns(events);
  }

  private ConditionCheck writeSameTxnPhase1() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write SameTxnEvents phase 1 (same-txn INSERT+UPDATE+DELETE and out-of-line CLOB)";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSqlInSingleTransaction(
                oracleUser,
                List.of(
                    // Same-PK INSERT -> UPDATE -> UPDATE in one transaction.
                    "INSERT INTO \"SameTxnEvents\"(\"id\",\"val\",\"payload\")"
                        + " VALUES (1, 'v1', NULL)",
                    "UPDATE \"SameTxnEvents\" SET \"val\" = 'v2' WHERE \"id\" = 1",
                    "UPDATE \"SameTxnEvents\" SET \"val\" = 'v3' WHERE \"id\" = 1",
                    // Same-PK INSERT -> UPDATE -> DELETE in one transaction.
                    "INSERT INTO \"SameTxnEvents\"(\"id\",\"val\",\"payload\")"
                        + " VALUES (2, 'temp1', NULL)",
                    "UPDATE \"SameTxnEvents\" SET \"val\" = 'temp2' WHERE \"id\" = 2",
                    "DELETE FROM \"SameTxnEvents\" WHERE \"id\" = 2",
                    // Single INSERT with >4KB out-of-line CLOB (emits INSERT + UPDATE-INSERT at
                    // identical (timestamp, scn)).
                    "INSERT INTO \"SameTxnEvents\"(\"id\",\"val\",\"payload\") VALUES (3,"
                        + " 'out_of_line_clob', TO_CLOB(RPAD('A', 4000, 'A')) ||"
                        + " TO_CLOB(RPAD('B', 2000, 'B')))",
                    // Pre-existing row for phase 2 same-txn UPDATE -> DELETE.
                    "INSERT INTO \"SameTxnEvents\"(\"id\",\"val\",\"payload\")"
                        + " VALUES (4, 'existing_v1', NULL)"));
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent SameTxnEvents phase 1");
      }
    };
  }

  private ConditionCheck checkSameTxnPhase1Contents() {
    return new ConditionCheck() {
      @Override
      protected String getDescription() {
        return "Check SameTxnEvents phase 1 contents";
      }

      @Override
      protected CheckResult check() {
        try {
          List<Map<String, Object>> expected =
              List.of(
                  Map.of("id", 1, "val", "v3"),
                  Map.of("id", 3, "val", "out_of_line_clob"),
                  Map.of("id", 4, "val", "existing_v1"));
          SpannerAsserts.assertThatStructs(
                  spannerResourceManager.runQuery("select id, val from SameTxnEvents"))
              .hasRecordsUnorderedCaseInsensitiveColumns(expected);
          Assert.assertEquals(
              expected.size(), (long) spannerResourceManager.getRowCount(TABLE_SAME_TXN));
          ImmutableList<Struct> clobRows =
              spannerResourceManager.runQuery("select payload from SameTxnEvents where id = 3");
          Assert.assertEquals(1, clobRows.size());
          Assert.assertFalse(clobRows.get(0).isNull(0));
          Assert.assertEquals(LARGE_CLOB_PAYLOAD, clobRows.get(0).getString(0));
          return new CheckResult(true, "SameTxnEvents phase 1 matches expected rows");
        } catch (AssertionError e) {
          return new CheckResult(false, "SameTxnEvents phase 1 does not match yet");
        }
      }
    };
  }

  private ConditionCheck writeSameTxnPhase2() {
    return new ConditionCheck() {
      boolean executed = false;

      @Override
      protected String getDescription() {
        return "Write SameTxnEvents phase 2 (same-txn UPDATE+DELETE and DELETE+INSERT)";
      }

      @Override
      protected CheckResult check() {
        if (!executed) {
          try {
            SharedOracleLiveITContainer.executeSqlInSingleTransaction(
                oracleUser,
                List.of(
                    // Same-PK UPDATE -> DELETE of pre-existing row in one transaction.
                    "UPDATE \"SameTxnEvents\" SET \"val\" = 'existing_v2' WHERE \"id\" = 4",
                    "DELETE FROM \"SameTxnEvents\" WHERE \"id\" = 4",
                    // Same-PK DELETE -> INSERT re-create in one transaction.
                    "DELETE FROM \"SameTxnEvents\" WHERE \"id\" = 1",
                    "INSERT INTO \"SameTxnEvents\"(\"id\",\"val\",\"payload\")"
                        + " VALUES (1, 'recreated_v4', NULL)"));
            SharedOracleLiveITContainer.flushRedoLogs();
            executed = true;
          } catch (Exception e) {
            return new CheckResult(false, e.getMessage());
          }
        }
        return new CheckResult(true, "Sent SameTxnEvents phase 2");
      }
    };
  }

  private ConditionCheck checkSameTxnFinalContents() {
    return new ConditionCheck() {
      @Override
      protected String getDescription() {
        return "Check SameTxnEvents final contents";
      }

      @Override
      protected CheckResult check() {
        try {
          assertSameTxnFinalContents();
          return new CheckResult(true, "SameTxnEvents contains the expected final rows");
        } catch (AssertionError e) {
          return new CheckResult(false, "SameTxnEvents does not contain expected final rows yet");
        }
      }
    };
  }

  private void assertSameTxnFinalContents() {
    List<Map<String, Object>> expected =
        List.of(Map.of("id", 1, "val", "recreated_v4"), Map.of("id", 3, "val", "out_of_line_clob"));
    SpannerAsserts.assertThatStructs(
            spannerResourceManager.runQuery("select id, val from SameTxnEvents"))
        .hasRecordsUnorderedCaseInsensitiveColumns(expected);
    Assert.assertEquals(expected.size(), (long) spannerResourceManager.getRowCount(TABLE_SAME_TXN));

    ImmutableList<Struct> clobRows =
        spannerResourceManager.runQuery("select payload from SameTxnEvents where id = 3");
    Assert.assertEquals(1, clobRows.size());
    Assert.assertFalse(clobRows.get(0).isNull(0));
    Assert.assertEquals(LARGE_CLOB_PAYLOAD, clobRows.get(0).getString(0));

    // Verify sort_keys shadow column was created and populated by Datastream sort_keys.
    ImmutableList<Struct> shadowRows =
        spannerResourceManager.runQuery("select sort_keys from shadow_SameTxnEvents where id = 1");
    Assert.assertEquals(1, shadowRows.size());
    Assert.assertFalse(shadowRows.get(0).isNull(0));
    Assert.assertTrue(shadowRows.get(0).getString(0).startsWith("["));
  }
}
