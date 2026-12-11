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
package com.google.cloud.teleport.templates.yaml;

import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import com.google.cloud.teleport.it.iceberg.IcebergResourceManager;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.secretmanager.SecretManagerResourceManager;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.apache.beam.it.jdbc.JDBCResourceManager;
import org.apache.beam.it.jdbc.PostgresResourceManager;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(IcebergToAlloyDBYaml.class)
@RunWith(JUnit4.class)
public class IcebergToAlloyDBYamlIT extends TemplateTestBase {

  private PostgresResourceManager postgresResourceManager;
  private IcebergResourceManager icebergResourceManager;
  private GcsResourceManager warehouseGcsResourceManager;
  private SecretManagerResourceManager secretManagerResourceManager;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergToAlloyDBYamlIT.class);

  private static final String CATALOG_NAME = "hadoop_catalog";
  private final String namespace =
      "iceberg_namespace_" + UUID.randomUUID().toString().replace("-", "");
  private static final String ICEBERG_TABLE_NAME = "iceberg_table";
  private final String icebergTableIdentifier = namespace + "." + ICEBERG_TABLE_NAME;
  private static final String ALLOYDB_TABLE_NAME = "alloydb_table";

  @Before
  public void setUp() throws IOException {
    postgresResourceManager = PostgresResourceManager.builder(testName).build();

    warehouseGcsResourceManager =
        artifactBucketName != null && !artifactBucketName.isEmpty()
            ? GcsResourceManager.builder(
                    artifactBucketName, getClass().getSimpleName(), credentials)
                .build()
            : GcsResourceManager.builder(getClass().getSimpleName(), credentials).build();
    warehouseGcsResourceManager.registerTempDir(namespace);
    LOG.info("Warehouse bucket created: {}", warehouseGcsResourceManager.getBucket());

    icebergResourceManager =
        IcebergResourceManager.builder(testName)
            .setCatalogName(CATALOG_NAME)
            .setCatalogProperties(getCatalogProperties())
            .build();
    icebergResourceManager.createNamespace(namespace);

    secretManagerResourceManager =
        SecretManagerResourceManager.builder(PROJECT, credentialsProvider).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(
        postgresResourceManager,
        icebergResourceManager,
        warehouseGcsResourceManager,
        secretManagerResourceManager);
  }

  @Test
  public void testIcebergToAlloyDB() throws IOException {
    runIcebergToAlloyDB(postgresResourceManager.getPassword(), null);
  }

  @Test
  public void testIcebergToAlloyDBWithSecretManager() throws IOException {
    String secretId =
        "iceberg-alloydb-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    secretManagerResourceManager.createSecret(secretId, postgresResourceManager.getPassword());
    String passwordSecretSpec =
        new JSONObject(Map.of("name", secretId, "project", PROJECT)).toString();
    runIcebergToAlloyDB(passwordSecretSpec, "GoogleCloudSecretManager");
  }

  private void runIcebergToAlloyDB(String passwordParam, String secretManager) throws IOException {
    // Iceberg setup

    // Re-invoke createNamespace to act as a propagation barrier and cache-warming step for BigLake
    // REST catalog before Dataflow launches. Do not remove: prevents eventual consistency failures.
    icebergResourceManager.createNamespace(namespace);
    LOG.info("Namespace '{}' created/verified successfully", namespace);

    Schema icebergSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "active", Types.IntegerType.get()));
    icebergResourceManager.createTable(icebergTableIdentifier, icebergSchema);

    List<Map<String, Object>> icebergRecords =
        List.of(
            Map.of("id", 1, "name", "Alice", "active", 1),
            Map.of("id", 2, "name", "Bob", "active", 0),
            Map.of("id", 3, "name", "Charlie", "active", 1));
    icebergResourceManager.write(icebergTableIdentifier, icebergRecords);

    // AlloyDB (Postgres) setup
    HashMap<String, String> columns = new HashMap<>();
    columns.put("id", "INTEGER");
    columns.put("name", "VARCHAR(255)");
    columns.put("active", "INTEGER");
    JDBCResourceManager.JDBCSchema schema = new JDBCResourceManager.JDBCSchema(columns, "id");
    postgresResourceManager.createTable(ALLOYDB_TABLE_NAME, schema);

    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("table", icebergTableIdentifier)
            .addParameter("catalogName", CATALOG_NAME)
            .addParameter("catalogProperties", new JSONObject(getCatalogProperties()).toString())
            .addParameter("jdbcUrl", postgresResourceManager.getUri())
            .addParameter("username", postgresResourceManager.getUsername())
            .addParameter("password", passwordParam)
            .addParameter("alloydbTable", ALLOYDB_TABLE_NAME);
    if (secretManager != null) {
      options.addParameter("secretManager", secretManager);
    }

    // Act
    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    PipelineOperator.Result result = pipelineOperator().waitUntilDone(createConfig(info));

    // Assert
    assertThatResult(result).isLaunchFinished();
    List<Map<String, Object>> alloyDbRecords =
        postgresResourceManager.readTable(ALLOYDB_TABLE_NAME);
    assertNotNull(alloyDbRecords);
    assertEquals(3, alloyDbRecords.size());

    alloyDbRecords.sort(
        (a, b) -> ((Number) a.get("id")).intValue() - ((Number) b.get("id")).intValue());

    assertEquals(icebergRecords, alloyDbRecords);
  }

  @Override
  protected PipelineOperator.Config createConfig(LaunchInfo info) {
    return PipelineOperator.Config.builder()
        .setJobId(info.jobId())
        .setProject(PROJECT)
        .setRegion(REGION)
        .build();
  }

  private Map<String, String> getCatalogProperties() {
    return Map.of(
        "type", "rest",
        "uri", "https://biglake.googleapis.com/iceberg/v1/restcatalog",
        "warehouse", "gs://" + warehouseGcsResourceManager.getBucket(),
        "header.x-goog-user-project", PROJECT,
        "rest.auth.type", "org.apache.iceberg.gcp.auth.GoogleAuthManager");
  }
}
