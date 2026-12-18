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
import static org.apache.beam.it.common.logging.LogStrings.formatForLogging;
import static org.apache.beam.it.gcp.artifacts.utils.ArtifactUtils.getFullGcsPath;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.teleport.metadata.TemplateLoadTest;
import com.google.common.io.Resources;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.TestProperties;
import org.apache.beam.it.gcp.datagenerator.DataGenerator;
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
 * <p>SQL Server is a container on the test host by default (see {@link
 * SpannerToSourceDbLTBase#setupMSSQLResourceManager}); set {@code -DsqlServerHost} to use a new
 * database on an existing SQL Server instead. Optional overrides for manual runs: {@code
 * -DnumWorkers}, {@code -DmaxWorkers}, {@code -DworkerMachineType}, {@code -DmaxShardConnections},
 * {@code -DgeneratorNumWorkers}, {@code -DgeneratorMaxWorkers}, {@code -DworkerSubnetwork} and
 * {@code -DworkerIpConfiguration}. Metrics are exported to BigQuery only if {@code -DexportDataset}
 * is set, otherwise they are logged.
 */
@Category(TemplateLoadTest.class)
@TemplateLoadTest(SpannerToSourceDb.class)
@RunWith(JUnit4.class)
public class SpannerToSQLServerSourceManualLT extends SpannerToSourceDbLTBase {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerToSQLServerSourceManualLT.class);

  private String generatorSchemaPath;
  private final String spannerDdlResource = "SpannerToSQLServerSourceManualLT/spanner-schema.sql";
  private final String sessionFileResource = "SpannerToSQLServerSourceManualLT/session.json";
  private final String sqlServerDdlResource =
      "SpannerToSQLServerSourceManualLT/sqlserver-schema.sql";
  private final String dataGeneratorSchemaResource =
      "SpannerToSQLServerSourceManualLT/datagenerator-schema.json";
  private final String table = "Person";
  private final int maxWorkers = Integer.parseInt(System.getProperty("maxWorkers", "50"));
  private final int numWorkers = Integer.parseInt(System.getProperty("numWorkers", "20"));
  private PipelineLauncher.LaunchInfo jobInfo;
  private final int numShards = 1;

  @Before
  public void setup() throws IOException {
    setupResourceManagers(spannerDdlResource, sessionFileResource);
    setupMSSQLResourceManager(numShards, "lt_reverse_");
    generatorSchemaPath =
        getFullGcsPath(
            gcsResourceManager.getBucket(),
            gcsResourceManager
                .uploadArtifact(
                    SCHEMA_FILE_NAME, Resources.getResource(dataGeneratorSchemaResource).getPath())
                .name());

    createSQLServerSchema(jdbcResourceManagers.get(0));
    Map<String, String> extraParams = new HashMap<>();
    extraParams.put("maxShardConnections", System.getProperty("maxShardConnections", "100"));
    jobInfo =
        launchDataflowJob(
            numWorkers,
            maxWorkers,
            null,
            SOURCE_SQLSERVER,
            SOURCE_SHARDS_FILE_NAME,
            SESSION_FILE_NAME,
            extraParams);
  }

  @After
  public void tearDown() {
    cleanupResourceManagers();
  }

  @Test
  public void reverseReplication1KTpsLoadTest()
      throws IOException, ParseException, InterruptedException {
    // Start data generator
    DataGenerator dataGenerator =
        DataGenerator.builderWithSchemaLocation(testName, generatorSchemaPath)
            .setQPS("1000")
            .setMessagesLimit(String.valueOf(300000))
            .setSpannerInstanceName(spannerResourceManager.getInstanceId())
            .setSpannerDatabaseName(spannerResourceManager.getDatabaseId())
            .setSpannerTableName(table)
            .setNumWorkers(System.getProperty("generatorNumWorkers", "50"))
            .setMaxNumWorkers(System.getProperty("generatorMaxWorkers", "100"))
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

    if (TestProperties.exportDataset() != null) {
      exportMetrics(jobInfo, numShards);
    } else {
      Map<String, Double> metrics = getMetrics(jobInfo);
      getCustomCounters(jobInfo, numShards, metrics);
      getResourceManagerMetrics(metrics);
      LOG.info(
          "Metrics (not exported, -DexportDataset is not set):\n{}", formatForLogging(metrics));
    }
  }

  @Override
  protected Map<String, Object> getAdditionalLaunchEnvironment() {
    Map<String, Object> environment = new HashMap<>();
    putIfSet(environment, "machineType", "workerMachineType");
    putIfSet(environment, "subnetwork", "workerSubnetwork");
    putIfSet(environment, "ipConfiguration", "workerIpConfiguration");
    return environment;
  }

  private static void putIfSet(Map<String, Object> environment, String key, String property) {
    String value = System.getProperty(property);
    if (value != null && !value.isEmpty()) {
      environment.put(key, value);
    }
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
