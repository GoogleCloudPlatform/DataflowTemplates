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
import static org.junit.Assert.assertTrue;

import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.SubscriptionName;
import com.google.pubsub.v1.TopicName;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.beam.it.gcp.secretmanager.SecretManagerResourceManager;
import org.apache.beam.it.jdbc.AbstractJDBCResourceManager;
import org.apache.beam.it.jdbc.conditions.JDBCRowsCheck;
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

/** Integration test for {@link PubSubToAlloyDBEmbeddingsYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(PubSubToAlloyDBEmbeddingsYaml.class)
@RunWith(JUnit4.class)
public final class PubSubToAlloyDBEmbeddingsYamlIT extends TemplateTestBase {

  private static final String EMBEDDINGS_TABLE = "streaming_embeddings";
  private static final String ERRORS_TABLE = "streaming_embeddings_errors";
  private static final int EXPECTED_EMBEDDING_DIMS = 768;

  private PubsubResourceManager pubsubResourceManager;
  private PgVectorResourceManager pgVectorResourceManager;
  private SecretManagerResourceManager secretManagerResourceManager;

  @Before
  public void setUp() throws IOException {
    pubsubResourceManager =
        PubsubResourceManager.builder(testName, PROJECT, credentialsProvider).build();
    pgVectorResourceManager = PgVectorResourceManager.builder(testName).build();
    secretManagerResourceManager =
        SecretManagerResourceManager.builder(PROJECT, credentialsProvider).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(
        pubsubResourceManager, pgVectorResourceManager, secretManagerResourceManager);
  }

  @Test
  public void testPubSubToAlloyDBEmbeddings() throws IOException {
    // Enable pgvector and create target embeddings + dead-letter error tables.
    pgVectorResourceManager.runSQLUpdate("CREATE EXTENSION IF NOT EXISTS vector");
    pgVectorResourceManager.runSQLUpdate(
        String.format(
            "CREATE TABLE %s (message_id VARCHAR(255), text_content TEXT, embedding vector(%d))",
            EMBEDDINGS_TABLE, EXPECTED_EMBEDDING_DIMS));
    pgVectorResourceManager.runSQLUpdate(
        String.format(
            "CREATE TABLE %s (raw_payload TEXT, error_message TEXT, stack_trace TEXT)",
            ERRORS_TABLE));

    // Store the PostgreSQL password in Google Cloud Secret Manager.
    String secretId = "alloydb-emb-" + RandomStringUtils.randomAlphanumeric(8).toLowerCase();
    secretManagerResourceManager.createSecret(secretId, pgVectorResourceManager.getPassword());
    String passwordSecretSpec =
        new JSONObject(Map.of("name", secretId, "project", PROJECT)).toString();

    String nameSuffix = RandomStringUtils.randomAlphanumeric(8);
    TopicName inputTopic = pubsubResourceManager.createTopic("input-" + nameSuffix);
    SubscriptionName inputSubscription =
        pubsubResourceManager.createSubscription(inputTopic, "input-sub-" + nameSuffix);

    String artifactLocation = getGcsPath("ml-artifacts/" + UUID.randomUUID());

    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("subscription", inputSubscription.toString())
            .addParameter("artifactLocation", artifactLocation)
            .addParameter("gcpProject", PROJECT)
            .addParameter("gcpLocation", "us-central1")
            .addParameter("jdbcUrl", pgVectorResourceManager.getUri())
            .addParameter("username", pgVectorResourceManager.getUsername())
            .addParameter("password", passwordSecretSpec)
            .addParameter("secretManager", "GoogleCloudSecretManager")
            .addParameter("alloydbErrorTable", ERRORS_TABLE);

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    // Publish 2 valid JSON messages and 1 malformed message to exercise error flattening.
    List<Map<String, Object>> validMessages =
        List.of(
            Map.of("message_id", "msg-1", "text_content", "Apache Beam runs unified pipelines."),
            Map.of(
                "message_id",
                "msg-2",
                "text_content",
                "Dataflow generates real-time Vertex AI text embeddings."));
    for (Map<String, Object> message : validMessages) {
      pubsubResourceManager.publish(
          inputTopic, Map.of(), ByteString.copyFromUtf8(new JSONObject(message).toString()));
    }
    pubsubResourceManager.publish(inputTopic, Map.of(), ByteString.copyFromUtf8("{not-valid-json"));

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForConditionsAndFinish(
                createConfig(info),
                JDBCRowsCheck.builder(pgVectorResourceManager, EMBEDDINGS_TABLE)
                    .setMinRows(validMessages.size())
                    .build(),
                JDBCRowsCheck.builder(pgVectorResourceManager, ERRORS_TABLE).setMinRows(1).build());

    assertThatResult(result).meetsConditions();

    List<Map<String, Object>> embeddingRows =
        pgVectorResourceManager.runSQLQuery(
            String.format(
                "SELECT message_id, text_content, vector_dims(embedding) AS dims FROM %s ORDER BY message_id",
                EMBEDDINGS_TABLE));
    assertEquals(validMessages.size(), embeddingRows.size());
    assertEquals("msg-1", embeddingRows.get(0).get("message_id"));
    assertEquals("msg-2", embeddingRows.get(1).get("message_id"));
    for (Map<String, Object> row : embeddingRows) {
      assertEquals(EXPECTED_EMBEDDING_DIMS, ((Number) row.get("dims")).intValue());
    }

    List<Map<String, Object>> errorRows = pgVectorResourceManager.readTable(ERRORS_TABLE);
    assertTrue("Expected at least one flattened Pub/Sub error row", errorRows.size() >= 1);
    assertNotNull(errorRows.get(0).get("raw_payload"));
    assertNotNull(errorRows.get(0).get("error_message"));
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
