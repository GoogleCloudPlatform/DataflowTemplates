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

import static com.google.cloud.teleport.v2.spanner.migrations.constants.Constants.ORACLE_SOURCE_TYPE;
import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.cloud.teleport.v2.spanner.oracleutils.SpannerOracleResourceManager;
import com.google.cloud.teleport.v2.templates.SpannerToSourceDb;
import com.google.cloud.teleport.v2.templates.SpannerToSourceDbITBase;
import com.google.common.io.Resources;
import com.google.pubsub.v1.SubscriptionName;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Integration test for checking the timezone conversion. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(SpannerToSourceDb.class)
@RunWith(JUnit4.class)
public class SpannerToOracleTimezoneIT extends SpannerToSourceDbITBase {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerToOracleTimezoneIT.class);

  private static final String SPANNER_DDL_RESOURCE =
      "oracle/SpannerToOracleTimezoneIT/oracle-GOOGLE_STANDARD_SQL-spanner-schema.sql";
  private static final String SESSION_FILE_RESOURCE =
      "oracle/SpannerToOracleTimezoneIT/session.json";
  private static final String ORACLE_SCHEMA_FILE_RESOURCE =
      "oracle/SpannerToOracleTimezoneIT/oracle-schema.sql";

  private static final String TABLE = "Users";
  private static final HashSet<SpannerToOracleTimezoneIT> testInstances = new HashSet<>();
  private static PipelineLauncher.LaunchInfo jobInfo;
  private static String oracleUsername;
  public static SpannerResourceManager spannerResourceManager;
  private static SpannerResourceManager spannerMetadataResourceManager;
  private static SpannerOracleResourceManager jdbcResourceManager;
  private static GcsResourceManager gcsResourceManager;
  private static PubsubResourceManager pubsubResourceManager;
  private SubscriptionName subscriptionName;

  /**
   * Setup resource managers and Launch dataflow job once during the execution of this test class.
   *
   * @throws IOException
   */
  @Before
  public void setUp() throws IOException {
    skipBaseCleanup = true;
    synchronized (SpannerToOracleTimezoneIT.class) {
      testInstances.add(this);
      if (jobInfo == null) {
        spannerResourceManager =
            createSpannerDatabase(SpannerToOracleTimezoneIT.SPANNER_DDL_RESOURCE);
        spannerMetadataResourceManager = createSpannerMetadataDatabase();

        jdbcResourceManager = SharedOracleReverseITContainer.getInstance();
        oracleUsername = SharedOracleReverseITContainer.createIsolatedUser();
        testUsername = oracleUsername;

        SharedOracleReverseITContainer.createSchema(
            testUsername, SpannerToOracleTimezoneIT.ORACLE_SCHEMA_FILE_RESOURCE);

        gcsResourceManager = setUpSpannerITGcsResourceManager();
        createAndUploadShardConfigToGcs(gcsResourceManager, jdbcResourceManager);
        gcsResourceManager.uploadArtifact(
            "input/session.json",
            Resources.getResource(SpannerToOracleTimezoneIT.SESSION_FILE_RESOURCE).getPath());
        pubsubResourceManager = setUpPubSubResourceManager();
        subscriptionName =
            createPubsubResources(
                getClass().getSimpleName(),
                pubsubResourceManager,
                getGcsPath("dlq", gcsResourceManager)
                    .replace("gs://" + gcsResourceManager.getBucket(), ""),
                gcsResourceManager);
        Map<String, String> jobParameters =
            new HashMap<>() {
              {
                put("sessionFilePath", getGcsPath("input/session.json", gcsResourceManager));
              }
            };
        jobInfo =
            launchDataflowJob(
                gcsResourceManager,
                spannerResourceManager,
                spannerMetadataResourceManager,
                subscriptionName.toString(),
                null,
                null,
                null,
                "+10:00",
                null,
                ORACLE_SOURCE_TYPE,
                jobParameters);
      }
      testUsername = oracleUsername;
    }
  }

  /**
   * Cleanup dataflow job and all the resources and resource managers.
   *
   * @throws IOException
   */
  @AfterClass
  public static void cleanUp() throws IOException {
    try {
      for (SpannerToOracleTimezoneIT instance : testInstances) {
        instance.tearDownBase();
      }
      ResourceManagerUtils.cleanResources(
          spannerResourceManager,
          spannerMetadataResourceManager,
          gcsResourceManager,
          pubsubResourceManager);
    } finally {
      SharedOracleReverseITContainer.dropIsolatedUser(oracleUsername);
      oracleUsername = null;
      testInstances.clear();
      jobInfo = null;
      spannerResourceManager = null;
      spannerMetadataResourceManager = null;
      jdbcResourceManager = null;
      gcsResourceManager = null;
      pubsubResourceManager = null;
    }
  }

  @Test
  public void timezoneTest() throws IOException, InterruptedException {
    assertThatPipeline(jobInfo).isRunning();
    // Write row in Spanner
    writeRowInSpanner();
    // Assert events on Oracle
    assertRowInOracle();
  }

  private void writeRowInSpanner() {
    Timestamp ts1 = Timestamp.parseTimestamp("2024-02-02T00:00:00Z");
    Mutation m =
        Mutation.newInsertOrUpdateBuilder("Users")
            .set("id")
            .to(1)
            .set("time_colm")
            .to(ts1)
            .set("date_colm")
            .to(ts1)
            .set("tstz_colm")
            .to(ts1)
            .set("tsltz_colm")
            .to(ts1)
            .build();
    spannerResourceManager.write(m);
    Timestamp ts2 = Timestamp.parseTimestamp("2024-02-02T10:00:00Z");
    Mutation m2 =
        Mutation.newInsertOrUpdateBuilder("Users")
            .set("id")
            .to(2)
            .set("time_colm")
            .to(ts2)
            .set("date_colm")
            .to(ts2)
            .set("tstz_colm")
            .to(ts2)
            .set("tsltz_colm")
            .to(ts2)
            .build();
    spannerResourceManager.write(m2);
    Timestamp ts3 = Timestamp.parseTimestamp("2024-02-02T20:00:00Z");
    Mutation m3 =
        Mutation.newInsertOrUpdateBuilder("Users")
            .set("id")
            .to(3)
            .set("time_colm")
            .to(ts3)
            .set("date_colm")
            .to(ts3)
            .set("tstz_colm")
            .to(ts3)
            .set("tsltz_colm")
            .to(ts3)
            .build();
    spannerResourceManager.write(m3);
  }

  private void assertRowInOracle() throws InterruptedException {
    PipelineOperator.Result result =
        pipelineOperator()
            .waitForCondition(
                createConfig(jobInfo, Duration.ofMinutes(10)),
                () -> SharedOracleReverseITContainer.getRowCount(testUsername, "\"Users\"") == 3);
    assertThatResult(result).meetsConditions();
    List<Map<String, Object>> rows =
        SharedOracleReverseITContainer.runQuery(
            testUsername,
            "SELECT \"id\", "
                + "TO_CHAR(\"time_colm\", 'YYYY-MM-DD HH24:MI:SS') AS \"time_colm\", "
                + "TO_CHAR(\"date_colm\", 'YYYY-MM-DD HH24:MI:SS') AS \"date_colm\", "
                + "TO_CHAR(SYS_EXTRACT_UTC(\"tstz_colm\"), 'YYYY-MM-DD HH24:MI:SS') AS \"tstz_utc\", "
                + "TO_CHAR(SYS_EXTRACT_UTC(CAST(\"tsltz_colm\" AS TIMESTAMP WITH TIME ZONE)), 'YYYY-MM-DD HH24:MI:SS') AS \"tsltz_utc\" "
                + "FROM \"Users\" ORDER BY \"id\"");
    assertThat(rows).hasSize(3);

    // Zone-less TIMESTAMP and DATE shift by sourceDbTimezoneOffset (+10:00);
    // zone-aware TSTZ and TSLTZ preserve the exact UTC instant.
    assertThat(rows.get(0).get("id")).isEqualTo(java.math.BigDecimal.valueOf(1));
    assertThat(rows.get(0).get("time_colm")).isEqualTo("2024-02-02 10:00:00");
    assertThat(rows.get(0).get("date_colm")).isEqualTo("2024-02-02 10:00:00");
    assertThat(rows.get(0).get("tstz_utc")).isEqualTo("2024-02-02 00:00:00");
    assertThat(rows.get(0).get("tsltz_utc")).isEqualTo("2024-02-02 00:00:00");

    assertThat(rows.get(1).get("id")).isEqualTo(java.math.BigDecimal.valueOf(2));
    assertThat(rows.get(1).get("time_colm")).isEqualTo("2024-02-02 20:00:00");
    assertThat(rows.get(1).get("date_colm")).isEqualTo("2024-02-02 20:00:00");
    assertThat(rows.get(1).get("tstz_utc")).isEqualTo("2024-02-02 10:00:00");
    assertThat(rows.get(1).get("tsltz_utc")).isEqualTo("2024-02-02 10:00:00");

    assertThat(rows.get(2).get("id")).isEqualTo(java.math.BigDecimal.valueOf(3));
    assertThat(rows.get(2).get("time_colm")).isEqualTo("2024-02-03 06:00:00");
    assertThat(rows.get(2).get("date_colm")).isEqualTo("2024-02-03 06:00:00");
    assertThat(rows.get(2).get("tstz_utc")).isEqualTo("2024-02-02 20:00:00");
    assertThat(rows.get(2).get("tsltz_utc")).isEqualTo("2024-02-02 20:00:00");
  }
}
