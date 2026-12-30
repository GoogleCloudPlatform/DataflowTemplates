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

import static com.google.cloud.teleport.v2.templates.constants.Constants.SOURCE_SQLSERVER;
import static org.apache.beam.it.gcp.artifacts.utils.ArtifactUtils.getFullGcsPath;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.teleport.metadata.TemplateLoadTest;
import com.google.common.io.Resources;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Duration;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.gcp.datagenerator.DataGenerator;
import org.apache.beam.it.gcp.secretmanager.SecretManagerResourceManager;
import org.apache.beam.it.jdbc.JDBCResourceManager;
import org.apache.beam.it.jdbc.conditions.JDBCRowsCheck;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reverse replication load test for SQL Server, same load as {@link SpannerToMySqlSourceLT}: the
 * Streaming Data Generator inserts 300K rows into Spanner at 1K QPS and all of them must reach SQL
 * Server.
 *
 * <p>Each run creates a new database on a static Cloud SQL for SQL Server instance and drops it at
 * the end.
 */
@Category(TemplateLoadTest.class)
@TemplateLoadTest(SpannerToSourceDb.class)
@RunWith(JUnit4.class)
public class SpannerToSQLServerSourceLT extends SpannerToSourceDbLTBase {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerToSQLServerSourceLT.class);

  private static final String DATABASE_PREFIX = "lt_reverse_";
  // Databases with this prefix older than this were left behind by runs that crashed.
  private static final Duration STALE_DATABASE_AGE = Duration.ofDays(1);

  private String generatorSchemaPath;
  private final String spannerDdlResource = "SpannerToSQLServerSourceLT/spanner-schema.sql";
  private final String sessionFileResource = "SpannerToSQLServerSourceLT/session.json";
  private final String sqlServerDdlResource = "SpannerToSQLServerSourceLT/sqlserver-schema.sql";
  private final String dataGeneratorSchemaResource =
      "SpannerToSQLServerSourceLT/datagenerator-schema.json";
  private final String table = "Person";
  private final int maxWorkers = 50;
  private final int numWorkers = 20;
  private PipelineLauncher.LaunchInfo jobInfo;
  private final int numShards = 1;

  @Before
  public void setup() throws IOException {
    String host;
    int port;
    String username;
    String password;
    SecretManagerResourceManager secretClient =
        SecretManagerResourceManager.builder(project, CREDENTIALS_PROVIDER).build();
    try {
      host =
          secretClient.accessSecret(
              "projects/269744978479/secrets/nokill-spanner-to-sqlserver-cloudsql-ip-address/versions/1");
      port =
          Integer.parseInt(
              secretClient.accessSecret(
                  "projects/269744978479/secrets/nokill-spanner-to-sqlserver-cloudsql-port/versions/1"));
      username =
          secretClient.accessSecret(
              "projects/269744978479/secrets/nokill-spanner-to-sqlserver-cloudsql-username/versions/1");
      password =
          secretClient.accessSecret(
              "projects/269744978479/secrets/nokill-spanner-to-sqlserver-cloudsql-password/versions/1");
    } finally {
      secretClient.cleanupAll();
    }

    dropStaleSqlServerDatabases(
        host, port, username, password, DATABASE_PREFIX, STALE_DATABASE_AGE);
    setupResourceManagers(spannerDdlResource, sessionFileResource);
    setupSqlServerResourceManager(numShards, DATABASE_PREFIX, host, port, username, password);
    generatorSchemaPath =
        getFullGcsPath(
            gcsResourceManager.getBucket(),
            gcsResourceManager
                .uploadArtifact(
                    SCHEMA_FILE_NAME, Resources.getResource(dataGeneratorSchemaResource).getPath())
                .name());

    createSQLServerSchema(jdbcResourceManagers.get(0));
    jobInfo =
        launchDataflowJob(
            numWorkers,
            maxWorkers,
            null,
            SOURCE_SQLSERVER,
            SOURCE_SHARDS_FILE_NAME,
            SESSION_FILE_NAME);
  }

  @After
  public void tearDown() {
    // Stop the template job first so that it releases its connections before the database is
    // dropped. On success the test has already cancelled it.
    if (jobInfo != null) {
      try {
        pipelineLauncher.cancelJob(project, region, jobInfo.jobId());
      } catch (Exception e) {
        LOG.info("Could not cancel job {}: {}", jobInfo.jobId(), e.getMessage());
      }
    }
    cleanupResourceManagers();
  }

  @Test
  public void sqlServerReverseReplication1KTpsLoadTest()
      throws IOException, ParseException, InterruptedException {
    // Start data generator
    DataGenerator dataGenerator =
        DataGenerator.builderWithSchemaLocation(testName, generatorSchemaPath)
            .setQPS("1000")
            .setMessagesLimit(String.valueOf(300000))
            .setSpannerInstanceName(spannerResourceManager.getInstanceId())
            .setSpannerDatabaseName(spannerResourceManager.getDatabaseId())
            .setSpannerTableName(table)
            .setNumWorkers("50")
            .setMaxNumWorkers("100")
            .setSinkType("SPANNER")
            .setProjectId(project)
            .setBatchSizeBytes("0")
            .build();

    dataGenerator.execute(Duration.ofMinutes(90));
    assertThatPipeline(jobInfo).isRunning();

    JDBCRowsCheck check =
        JDBCRowsCheck.builder(jdbcResourceManagers.get(0), table)
            .setMinRows(300000)
            .setMaxRows(300000)
            .build();

    PipelineOperator.Result result =
        pipelineOperator.waitForCondition(
            createConfig(jobInfo, Duration.ofMinutes(10), Duration.ofSeconds(30)), check);

    // Assert Conditions
    assertThatResult(result).meetsConditions();

    PipelineOperator.Result result1 =
        pipelineOperator.cancelJobAndFinish(createConfig(jobInfo, Duration.ofMinutes(20)));

    assertThatResult(result1).isLaunchFinished();

    exportMetrics(jobInfo, numShards);
  }

  private void createSQLServerSchema(JDBCResourceManager jdbcResourceManager) throws IOException {
    String ddl =
        String.join(
            " ",
            Resources.readLines(
                Resources.getResource(sqlServerDdlResource), StandardCharsets.UTF_8));
    for (String d : ddl.trim().split(";")) {
      if (!d.isBlank()) {
        jdbcResourceManager.runSQLUpdate(d);
      }
    }
  }
}
