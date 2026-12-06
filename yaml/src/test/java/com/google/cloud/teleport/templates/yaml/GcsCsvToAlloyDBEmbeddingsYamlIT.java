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

import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator.Result;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.secretmanager.SecretManagerResourceManager;
import org.apache.beam.it.jdbc.AbstractJDBCResourceManager;
import org.apache.commons.lang3.RandomStringUtils;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** Integration test for {@link GcsCsvToAlloyDBEmbeddingsYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(GcsCsvToAlloyDBEmbeddingsYaml.class)
@RunWith(JUnit4.class)
public final class GcsCsvToAlloyDBEmbeddingsYamlIT extends TemplateTestBase {

  private static final String EMBEDDINGS_TABLE = "document_embeddings";
  private static final String TEST_MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2";
  private static final int EXPECTED_EMBEDDING_DIMS = 384;

  private PgVectorResourceManager pgVectorResourceManager;
  private SecretManagerResourceManager secretManagerResourceManager;

  @Before
  public void setUp() throws IOException {
    pgVectorResourceManager = PgVectorResourceManager.builder(testName).build();
    secretManagerResourceManager =
        SecretManagerResourceManager.builder(PROJECT, credentialsProvider).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(pgVectorResourceManager, secretManagerResourceManager);
  }

  @Test
  public void testGcsCsvToAlloyDBEmbeddings() throws IOException {
    // 1. Enable pgvector and create target embeddings table.
    pgVectorResourceManager.runSQLUpdate("CREATE EXTENSION IF NOT EXISTS vector");
    pgVectorResourceManager.runSQLUpdate(
        String.format(
            "CREATE TABLE %s (text_content TEXT, embedding vector(%d))",
            EMBEDDINGS_TABLE, EXPECTED_EMBEDDING_DIMS));

    // 2. Store the PostgreSQL password in Google Cloud Secret Manager.
    String secretId = "alloydb-csv-emb-" + RandomStringUtils.randomAlphanumeric(8).toLowerCase();
    secretManagerResourceManager.createSecret(secretId, pgVectorResourceManager.getPassword());
    String passwordSecretSpec =
        new JSONObject(Map.of("name", secretId, "project", PROJECT)).toString();

    // 3. Upload CSV input data to Cloud Storage.
    String csvContent =
        "text_content\n"
            + "Apache Beam unified batch and streaming processing.\n"
            + "AlloyDB pgvector stores dense semantic embeddings.\n";
    gcsClient.createArtifact("input/documents.csv", csvContent);

    String artifactLocation = getGcsPath("ml-artifacts/" + UUID.randomUUID());

    // 4. Launch the template with a compact SentenceTransformer model for CI speed.
    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("csvPath", getGcsPath("input/documents.csv"))
            .addParameter("artifactLocation", artifactLocation)
            .addParameter("embeddingModelName", TEST_MODEL_NAME)
            .addParameter("jdbcUrl", pgVectorResourceManager.getUri())
            .addParameter("username", pgVectorResourceManager.getUsername())
            .addParameter("password", passwordSecretSpec)
            .addParameter("secretManager", "GoogleCloudSecretManager");

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    // 5. Wait for completion and verify preserved text and pgvector dimensions.
    Result result = pipelineOperator().waitUntilDone(createConfig(info));
    assertThatResult(result).isLaunchFinished();

    List<Map<String, Object>> rows =
        pgVectorResourceManager.runSQLQuery(
            String.format(
                "SELECT text_content, vector_dims(embedding) AS dims FROM %s ORDER BY text_content",
                EMBEDDINGS_TABLE));
    assertEquals(2, rows.size());
    assertEquals(
        "AlloyDB pgvector stores dense semantic embeddings.", rows.get(0).get("text_content"));
    assertEquals(
        "Apache Beam unified batch and streaming processing.", rows.get(1).get("text_content"));
    for (Map<String, Object> row : rows) {
      assertEquals(EXPECTED_EMBEDDING_DIMS, ((Number) row.get("dims")).intValue());
    }
  }

  /** PostgreSQL test container manager backed by {@code pgvector/pgvector}. */
  private static final class PgVectorResourceManager
      extends AbstractJDBCResourceManager<PostgreSQLContainer<?>> {

    private static final String DEFAULT_IMAGE_NAME = "pgvector/pgvector";
    private static final String DEFAULT_IMAGE_TAG = "pg16";

    private PgVectorResourceManager(PostgreSQLContainer<?> container, Builder builder) {
      super(container, builder);
    }

    static Builder builder(String testId) {
      return new Builder(testId);
    }

    @Override
    protected int getJDBCPort() {
      return PostgreSQLContainer.POSTGRESQL_PORT;
    }

    @Override
    public String getJDBCPrefix() {
      return "postgresql";
    }

    @Override
    public synchronized String getDockerImageName() {
      return "postgresql";
    }

    private static final class Builder
        extends AbstractJDBCResourceManager.Builder<PostgreSQLContainer<?>> {

      private Builder(String testId) {
        super(testId, DEFAULT_IMAGE_NAME, DEFAULT_IMAGE_TAG);
      }

      @Override
      public PgVectorResourceManager build() {
        PostgreSQLContainer<?> container =
            new PostgreSQLContainer<>(
                DockerImageName.parse(containerImageName)
                    .withTag(containerImageTag)
                    .asCompatibleSubstituteFor("postgres"));
        container.setCommand("postgres", "-c", "fsync=off", "-c", "max_connections=1000");
        return new PgVectorResourceManager(container, this);
      }
    }
  }
}
