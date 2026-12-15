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
package com.google.cloud.teleport.v2.templates;

import com.google.cloud.teleport.v2.spanner.migrations.shard.Shard;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.JdbcShardConfig;
import com.google.cloud.teleport.v2.spanner.migrations.transformation.CustomTransformation;
import com.google.cloud.teleport.v2.templates.utils.LTMySQLResourceManager;
import com.google.common.io.Resources;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.pubsub.v1.SubscriptionName;
import com.google.pubsub.v1.TopicName;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.text.ParseException;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.utils.IORedirectUtil;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateLoadTestBase;
import org.apache.beam.it.gcp.TestConstants;
import org.apache.beam.it.gcp.artifacts.utils.ArtifactUtils;
import org.apache.beam.it.gcp.cloudsql.CloudSqlServerResourceManager;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.apache.beam.it.jdbc.AbstractJDBCResourceManager;
import org.apache.beam.it.jdbc.JDBCResourceManager;
import org.apache.beam.it.jdbc.MSSQLResourceManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for Spanner to sourcedb Load tests. It provides helper functions related to
 * environment setup and assertConditions.
 */
public class SpannerToSourceDbLTBase extends TemplateLoadTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerToSourceDbLTBase.class);
  public static final String SOURCE_SHARDS_FILE_NAME = "input/shard.json";
  public static final String SESSION_FILE_NAME = "input/session.json";
  public static final String SCHEMA_FILE_NAME = "input/schema.json";
  public SpannerResourceManager spannerResourceManager;
  public SpannerResourceManager spannerMetadataResourceManager;
  public List<JDBCResourceManager> jdbcResourceManagers = new ArrayList<>();
  public GcsResourceManager gcsResourceManager;
  protected PubsubResourceManager pubsubResourceManager;
  protected SubscriptionName subscriptionName;

  // mcr.microsoft.com/mssql/server:2025-latest intermittently dies a few seconds after boot with a
  // SQLPAL assertion ("ASSERT: Expression=(!currentWorker->IsPreemptiveOnEntry())").
  private static final int MSSQL_STARTUP_ATTEMPTS = 3;

  /** Databases this test created on an external SQL Server (-DsqlServerHost). */
  private final List<CloudSqlServerResourceManager> externalSqlServerResourceManagers =
      new ArrayList<>();

  public void setupResourceManagers(String spannerDdlResource, String sessionFileResource)
      throws IOException {
    spannerResourceManager = createSpannerDatabase(spannerDdlResource);
    spannerMetadataResourceManager = createSpannerMetadataDatabase();

    gcsResourceManager = createSpannerLTGcsResourceManager();

    gcsResourceManager.uploadArtifact(
        SESSION_FILE_NAME, Resources.getResource(sessionFileResource).getPath());

    pubsubResourceManager = setUpPubSubResourceManager();
    subscriptionName =
        createPubsubResources(
            getClass().getSimpleName(),
            pubsubResourceManager,
            getGcsPath("dlq", gcsResourceManager)
                .replace("gs://" + gcsResourceManager.getBucket(), ""));
  }

  public void setupMySQLResourceManager(int numShards) throws IOException {
    for (int i = 0; i < numShards; ++i) {
      jdbcResourceManagers.add(LTMySQLResourceManager.builder(testName).build());
    }

    createAndUploadShardConfigToGcs(gcsResourceManager, jdbcResourceManagers);
  }

  /**
   * Sets up SQL Server shards and uploads the shard config.
   *
   * <p>By default each shard is a SQL Server container on the test host, which Dataflow workers
   * reach through {@code -DhostIp} (like the MySQL container). If {@code -DsqlServerHost} is set,
   * each shard is a new database named {@code databasePrefix + <timestamp>_<shard>} on that server
   * instead ({@code -DsqlServerPort} (default 1433), {@code -DsqlServerUsername} and {@code
   * -DsqlServerPassword}), which is dropped in {@link #cleanupResourceManagers()}.
   */
  public void setupMSSQLResourceManager(int numShards, String databasePrefix) throws IOException {
    String host = System.getProperty("sqlServerHost");
    String suffix =
        ZonedDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
    for (int i = 0; i < numShards; ++i) {
      if (host == null || host.isEmpty()) {
        jdbcResourceManagers.add(startMSSQLContainer());
      } else {
        int port = Integer.parseInt(System.getProperty("sqlServerPort", "1433"));
        String username = getRequiredSqlServerProperty("sqlServerUsername");
        String password = getRequiredSqlServerProperty("sqlServerPassword");
        String databaseName = databasePrefix + suffix + "_" + i;
        runSqlServerUpdate(
            host, port, username, password, "CREATE DATABASE [" + databaseName + "]");
        LOG.info("Created SQL Server database {}", databaseName);
        // A custom (pre-created) database: the resource manager neither creates it nor enables CDC.
        CloudSqlServerResourceManager resourceManager =
            (CloudSqlServerResourceManager)
                CloudSqlServerResourceManager.builder(testName)
                    .maybeUseStaticInstance(host, port, username, password)
                    .setDatabaseName(databaseName)
                    .build();
        externalSqlServerResourceManagers.add(resourceManager);
        jdbcResourceManagers.add(resourceManager);
      }
    }

    createAndUploadShardConfigToGcs(gcsResourceManager, jdbcResourceManagers);
  }

  private static String getRequiredSqlServerProperty(String name) {
    String value = System.getProperty(name);
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("-D" + name + " is required when -DsqlServerHost is set");
    }
    return value;
  }

  private MSSQLResourceManager startMSSQLContainer() {
    RuntimeException lastFailure = null;
    for (int attempt = 1; attempt <= MSSQL_STARTUP_ATTEMPTS; attempt++) {
      try {
        MSSQLResourceManager.Builder builder = MSSQLResourceManager.builder(testName);
        builder.setContainerImageName("mcr.microsoft.com/mssql/server");
        builder.setContainerImageTag("2025-latest");
        return builder.build();
      } catch (RuntimeException e) {
        lastFailure = e;
        LOG.warn(
            "SQL Server container failed to start (attempt {}/{})",
            attempt,
            MSSQL_STARTUP_ATTEMPTS,
            e);
      }
    }
    throw new IllegalStateException(
        "SQL Server container failed to start after " + MSSQL_STARTUP_ATTEMPTS + " attempts",
        lastFailure);
  }

  private static void runSqlServerUpdate(
      String host, int port, String username, String password, String sql) {
    String url =
        String.format(
            "jdbc:sqlserver://%s:%d;encrypt=true;trustServerCertificate=true;", host, port);
    try (Connection connection = DriverManager.getConnection(url, username, password);
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(sql);
    } catch (SQLException e) {
      throw new RuntimeException("Error running SQL Server statement: " + sql, e);
    }
  }

  private static void dropExternalSqlServerDatabase(CloudSqlServerResourceManager resourceManager) {
    try {
      runSqlServerUpdate(
          resourceManager.getHost(),
          resourceManager.getPort(),
          resourceManager.getUsername(),
          resourceManager.getPassword(),
          // The template job may still hold connections, so close them first.
          String.format(
              "ALTER DATABASE [%1$s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%1$s]",
              resourceManager.getDatabaseName()));
      LOG.info("Dropped SQL Server database {}", resourceManager.getDatabaseName());
    } catch (RuntimeException e) {
      LOG.warn("Failed to drop SQL Server database {}", resourceManager.getDatabaseName(), e);
    }
  }

  public void cleanupResourceManagers() {
    ResourceManagerUtils.cleanResources(
        spannerResourceManager,
        spannerMetadataResourceManager,
        gcsResourceManager,
        pubsubResourceManager);
    if (jdbcResourceManagers != null) {
      for (JDBCResourceManager jdbcResourceManager : jdbcResourceManagers) {
        ResourceManagerUtils.cleanResources(jdbcResourceManager);
      }
    }
    for (CloudSqlServerResourceManager resourceManager : externalSqlServerResourceManagers) {
      dropExternalSqlServerDatabase(resourceManager);
    }
  }

  public PubsubResourceManager setUpPubSubResourceManager() throws IOException {
    return PubsubResourceManager.builder(testName, project, CREDENTIALS_PROVIDER)
        .setMonitoringClient(monitoringClient)
        .build();
  }

  public SubscriptionName createPubsubResources(
      String identifierSuffix, PubsubResourceManager pubsubResourceManager, String gcsPrefix) {
    String topicNameSuffix = "rr-load" + identifierSuffix;
    String subscriptionNameSuffix = "rr-load-sub" + identifierSuffix;
    TopicName topic = pubsubResourceManager.createTopic(topicNameSuffix);
    SubscriptionName subscription =
        pubsubResourceManager.createSubscription(topic, subscriptionNameSuffix);
    String prefix = gcsPrefix;
    if (prefix.startsWith("/")) {
      prefix = prefix.substring(1);
    }
    prefix += "/retry/";
    gcsResourceManager.createNotification(topic.toString(), prefix);
    return subscription;
  }

  public SpannerResourceManager createSpannerDatabase(String spannerDdlResourceFile)
      throws IOException {
    SpannerResourceManager spannerResourceManager =
        SpannerResourceManager.builder("rr-loadtest-" + testName, project, region)
            .maybeUseStaticInstance(Optional.of(2))
            .build();
    String ddl =
        String.join(
            " ",
            Resources.readLines(
                Resources.getResource(spannerDdlResourceFile), StandardCharsets.UTF_8));
    ddl = ddl.trim();
    String[] ddls = ddl.split(";");
    for (String d : ddls) {
      if (!d.isBlank()) {
        spannerResourceManager.executeDdlStatement(d);
      }
    }
    return spannerResourceManager;
  }

  public SpannerResourceManager createSpannerMetadataDatabase() throws IOException {
    String metadataInstanceId = System.getProperty("spannerMetadataInstanceId");
    SpannerResourceManager.Builder builder =
        SpannerResourceManager.builder("rr-meta-" + testName, project, region);

    if (metadataInstanceId != null && !metadataInstanceId.isEmpty()) {
      builder.setInstanceId(metadataInstanceId).useStaticInstance();
    } else {
      builder.maybeUseStaticInstance(Optional.of(2));
    }

    SpannerResourceManager spannerMetadataResourceManager = builder.build();

    // Collision Detection and Auto-Avoidance
    if (spannerResourceManager != null
        && spannerMetadataResourceManager
            .getInstanceId()
            .equals(spannerResourceManager.getInstanceId())) {

      String spannerInstanceId =
          System.getProperty("spannerInstanceId"); // check if it was a user defined instance
      boolean isTestProject =
          java.util.Objects.equals(project, "cloud-teleport-testing")
              || java.util.Objects.equals(project, "span-cloud-teleport-testing");
      boolean shouldPickRandomInstance =
          com.google.common.base.Strings.isNullOrEmpty(spannerInstanceId)
              || java.util.Objects.equals(spannerInstanceId, "teleport");

      if (isTestProject && shouldPickRandomInstance) {
        List<String> staticInstanceList = new ArrayList<>(TestConstants.SPANNER_TEST_INSTANCES);
        // Avoid picking the same instance
        staticInstanceList.remove(spannerResourceManager.getInstanceId());
        if (!staticInstanceList.isEmpty()) {
          String newMetadataInstanceId =
              staticInstanceList.get(new Random().nextInt(staticInstanceList.size()));
          LOG.info(
              "Spanner collision detected. Re-selecting metadata instance to: {}",
              newMetadataInstanceId);
          spannerMetadataResourceManager =
              SpannerResourceManager.builder("rr-meta-" + testName, project, region)
                  .setInstanceId(newMetadataInstanceId)
                  .useStaticInstance()
                  .build();
        }
      } else {
        LOG.warn(
            "WARNING: Both primary and metadata Spanner resource managers are configured to use the same instance: {}. "
                + "To isolate resources, consider specifying '-DspannerInstanceId' and '-DspannerMetadataInstanceId' separately.",
            spannerResourceManager.getInstanceId());
      }
    }

    String dummy = "CREATE TABLE IF NOT EXISTS t1(id INT64 ) primary key(id)";
    spannerMetadataResourceManager.executeDdlStatement(dummy);
    return spannerMetadataResourceManager;
  }

  public void createAndUploadShardConfigToGcs(
      GcsResourceManager gcsResourceManager, List<JDBCResourceManager> jdbcResourceManagers)
      throws IOException {
    List<Shard> shards = new ArrayList<>();
    for (int i = 0; i < 1; ++i) {
      if (jdbcResourceManagers.get(i) instanceof LTMySQLResourceManager) {
        LTMySQLResourceManager resourceManager =
            (LTMySQLResourceManager) jdbcResourceManagers.get(i);
        Shard shard = new Shard();
        shard.setLogicalShardId("Shard" + (i + 1));
        shard.setUser(jdbcResourceManagers.get(i).getUsername());
        shard.setHost(resourceManager.getHost());
        shard.setPassword(jdbcResourceManagers.get(i).getPassword());
        shard.setPort(String.valueOf(resourceManager.getPort()));
        shard.setDbName(jdbcResourceManagers.get(i).getDatabaseName());
        shards.add(shard);
      } else if (jdbcResourceManagers.get(i) instanceof MSSQLResourceManager
          || jdbcResourceManagers.get(i) instanceof CloudSqlServerResourceManager) {
        AbstractJDBCResourceManager<?> resourceManager =
            (AbstractJDBCResourceManager<?>) jdbcResourceManagers.get(i);
        Shard shard = new Shard();
        shard.setLogicalShardId("Shard" + (i + 1));
        shard.setUser(resourceManager.getUsername());
        shard.setHost(resourceManager.getHost());
        shard.setPassword(resourceManager.getPassword());
        shard.setPort(String.valueOf(resourceManager.getPort()));
        shard.setDbName(resourceManager.getDatabaseName());
        shards.add(shard);
      } else {
        throw new UnsupportedOperationException(
            jdbcResourceManagers.get(i).getClass().getSimpleName() + " is not supported");
      }
    }
    JdbcShardConfig jdbcShardConfig = new JdbcShardConfig();
    jdbcShardConfig.setShardConfigs(shards);
    JsonObject jsObj = (JsonObject) new Gson().toJsonTree(jdbcShardConfig).getAsJsonObject();
    String shardFileContents = jsObj.toString();
    LOG.info("Shard file contents: {}", shardFileContents);
    gcsResourceManager.createArtifact("input/shard.json", shardFileContents);
  }

  public PipelineLauncher.LaunchInfo launchDataflowJob(
      int numWorkers,
      int maxWorkers,
      CustomTransformation customTransformation,
      String sourceType,
      String shardFileName,
      String sessionFileName)
      throws IOException {
    return launchDataflowJob(
        numWorkers,
        maxWorkers,
        customTransformation,
        sourceType,
        shardFileName,
        sessionFileName,
        Collections.emptyMap());
  }

  public PipelineLauncher.LaunchInfo launchDataflowJob(
      int numWorkers,
      int maxWorkers,
      CustomTransformation customTransformation,
      String sourceType,
      String shardFileName,
      String sessionFileName,
      Map<String, String> extraParams)
      throws IOException {
    // default parameters
    Map<String, String> params = new HashMap<>();
    if (sessionFileName != null) {
      params.put("sessionFilePath", getGcsPath(sessionFileName, gcsResourceManager));
    }
    params.put("instanceId", spannerResourceManager.getInstanceId());
    params.put("databaseId", spannerResourceManager.getDatabaseId());
    params.put("spannerProjectId", project);
    params.put("metadataDatabase", spannerMetadataResourceManager.getDatabaseId());
    params.put("metadataInstance", spannerMetadataResourceManager.getInstanceId());
    params.put("sourceShardsFilePath", getGcsPath(shardFileName, gcsResourceManager));
    params.put("changeStreamName", "allstream");
    params.put("dlqGcsPubSubSubscription", subscriptionName.toString());
    params.put("deadLetterQueueDirectory", getGcsPath("dlq", gcsResourceManager));
    params.put("maxShardConnections", "100");
    params.put("sourceType", sourceType);

    if (customTransformation != null) {
      params.put(
          "transformationJarPath", getGcsPath(customTransformation.jarPath(), gcsResourceManager));
      params.put("transformationClassName", customTransformation.classPath());
    }

    if (extraParams != null) {
      params.putAll(extraParams);
    }

    LaunchConfig.Builder options =
        LaunchConfig.builder(getClass().getSimpleName(), getTemplateSpecPath());
    options
        .addEnvironment("maxWorkers", maxWorkers)
        .addEnvironment("numWorkers", numWorkers)
        .addEnvironment(
            "additionalExperiments", List.of("use_runner_v2", "enable_streaming_rightfitting"))
        .addEnvironment("additionalPipelineOptions", List.of("resourceHints=cpu_count=4"));
    getAdditionalLaunchEnvironment().forEach(options::addEnvironment);

    options.setParameters(params);
    PipelineLauncher.LaunchInfo jobInfo = pipelineLauncher.launch(project, region, options.build());
    return jobInfo;
  }

  /** Extra Dataflow environment options for the template job. None by default. */
  protected Map<String, Object> getAdditionalLaunchEnvironment() {
    return Collections.emptyMap();
  }

  public String getGcsPath(String artifactId, GcsResourceManager gcsResourceManager) {
    return ArtifactUtils.getFullGcsPath(
        gcsResourceManager.getBucket(),
        getClass().getSimpleName(),
        gcsResourceManager.runId(),
        artifactId);
  }

  public Map<String, Double> getCustomCounters(
      LaunchInfo launchInfo, int numShards, Map<String, Double> metrics) throws IOException {
    Double successfulEvents =
        pipelineLauncher.getMetric(project, region, launchInfo.jobId(), "success_record_count");
    metrics.put(
        "Custom_Counter_SuccessRecordCount", successfulEvents != null ? successfulEvents : 0.0);
    Double retryableErrors =
        pipelineLauncher.getMetric(project, region, launchInfo.jobId(), "retryable_record_count");
    metrics.put(
        "Custom_Counter_RetryableRecordCount", retryableErrors != null ? retryableErrors : 0.0);

    Double severeErrorCount =
        pipelineLauncher.getMetric(project, region, launchInfo.jobId(), "severe_error_count");
    metrics.put(
        "Custom_Counter_SevereErrorCount", severeErrorCount != null ? severeErrorCount : 0.0);
    Double skippedRecordCount =
        pipelineLauncher.getMetric(project, region, launchInfo.jobId(), "skipped_record_count");
    metrics.put(
        "Custom_Counter_SkippedRecordCount", skippedRecordCount != null ? skippedRecordCount : 0.0);

    for (int i = 1; i <= numShards; ++i) {
      Double replicationLag =
          pipelineLauncher.getMetric(
              project,
              region,
              launchInfo.jobId(),
              "replication_lag_in_seconds_Shard" + i + "_MEAN");
      metrics.put(
          "Custom_Counter_MeanReplicationLagShard" + i,
          replicationLag != null ? replicationLag : 0.0);
    }
    return metrics;
  }

  public void exportMetrics(PipelineLauncher.LaunchInfo jobInfo, int numShards)
      throws ParseException, IOException, InterruptedException {
    Map<String, Double> metrics = getMetrics(jobInfo);
    getCustomCounters(jobInfo, numShards, metrics);
    getResourceManagerMetrics(metrics);

    // export results
    exportMetricsToBigQuery(jobInfo, metrics);
  }

  protected void createAndUploadJarToGcs(GcsResourceManager gcsResourceManager)
      throws IOException, InterruptedException {
    String[] shellCommand = {"/bin/bash", "-c", "cd ../spanner-custom-shard"};
    Process exec = Runtime.getRuntime().exec(shellCommand);
    IORedirectUtil.redirectLinesLog(exec.getInputStream(), LOG);
    IORedirectUtil.redirectLinesLog(exec.getErrorStream(), LOG);
    if (exec.waitFor() != 0) {
      throw new RuntimeException("Error staging template, check Maven logs.");
    }
    gcsResourceManager.uploadArtifact(
        "input/customShard.jar",
        "../spanner-custom-shard/target/spanner-custom-shard-1.0-SNAPSHOT.jar");
  }

  public void getResourceManagerMetrics(Map<String, Double> metrics) {
    pubsubResourceManager.collectMetrics(metrics);
  }
}
