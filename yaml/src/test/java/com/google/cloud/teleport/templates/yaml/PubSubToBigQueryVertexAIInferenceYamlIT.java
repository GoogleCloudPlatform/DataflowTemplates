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
import static org.junit.Assert.assertTrue;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.SubscriptionName;
import com.google.pubsub.v1.TopicName;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.bigquery.BigQueryResourceManager;
import org.apache.beam.it.gcp.bigquery.conditions.BigQueryRowsCheck;
import org.apache.beam.it.gcp.pubsub.PubsubResourceManager;
import org.apache.commons.lang3.RandomStringUtils;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Integration test for {@link PubSubToBigQueryVertexAIInferenceYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(PubSubToBigQueryVertexAIInferenceYaml.class)
@RunWith(JUnit4.class)
public final class PubSubToBigQueryVertexAIInferenceYamlIT extends TemplateTestBase {

  private static final String TABLE_NAME = "vertex_predictions";
  private static final String PUBSUB_ERROR_TABLE_NAME = "pubsub_read_errors";
  private static final String INFERENCE_ERROR_TABLE_NAME = "inference_errors";
  private static final String BQ_ERROR_TABLE_NAME = "bigquery_write_errors";
  private static final String VPC_NETWORK_NAME = "default";

  private PubsubResourceManager pubsubResourceManager;
  private BigQueryResourceManager bigQueryResourceManager;
  private VertexAIEndpointResourceManager vertexAIEndpointResourceManager;

  @Before
  public void setUp() throws Exception {
    pubsubResourceManager =
        PubsubResourceManager.builder(testName, PROJECT, credentialsProvider).build();
    bigQueryResourceManager =
        BigQueryResourceManager.builder(testName, PROJECT, credentials).build();

    gcsClient.createArtifact(
        "vertex-model/saved_model.pbtxt",
        VertexAIEndpointResourceManager.loadEchoSavedModelPbtxt());
    vertexAIEndpointResourceManager =
        VertexAIEndpointResourceManager.createAndDeploy(
            PROJECT, REGION, getGcsPath("vertex-model"), VPC_NETWORK_NAME, credentialsProvider);
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(
        vertexAIEndpointResourceManager, pubsubResourceManager, bigQueryResourceManager);
  }

  @Test
  public void testPubSubToBigQueryVertexAIInference() throws Exception {
    // 1. Setup BigQuery dataset and predictions table.
    Schema bqSchema =
        Schema.of(
            Field.of("request_id", StandardSQLTypeName.STRING),
            Field.of("prompt", StandardSQLTypeName.STRING),
            Field.of("prediction", StandardSQLTypeName.STRING));
    bigQueryResourceManager.createDataset(REGION);
    TableId outputTable = bigQueryResourceManager.createTable(TABLE_NAME, bqSchema);
    String datasetId = bigQueryResourceManager.getDatasetId();
    String pubsubErrorsSpec =
        String.format("%s:%s.%s", PROJECT, datasetId, PUBSUB_ERROR_TABLE_NAME);
    String inferenceErrorsSpec =
        String.format("%s:%s.%s", PROJECT, datasetId, INFERENCE_ERROR_TABLE_NAME);
    String bqErrorsSpec = String.format("%s:%s.%s", PROJECT, datasetId, BQ_ERROR_TABLE_NAME);

    // 2. Setup Pub/Sub topic and subscription.
    String nameSuffix = RandomStringUtils.randomAlphanumeric(8);
    TopicName inputTopic = pubsubResourceManager.createTopic("input-" + nameSuffix);
    SubscriptionName inputSubscription =
        pubsubResourceManager.createSubscription(inputTopic, "input-sub-" + nameSuffix);

    // 3. Launch the streaming Vertex AI inference template against the ephemeral private endpoint.
    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("subscription", inputSubscription.toString())
            .addParameter("vertexEndpointId", vertexAIEndpointResourceManager.getEndpointId())
            .addParameter("gcpProject", PROJECT)
            .addParameter("gcpLocation", REGION)
            .addParameter("privateEndpoint", "true")
            .addParameter("endpointNetwork", vertexAIEndpointResourceManager.getEndpointNetwork())
            .addParameter("table", toTableSpecLegacy(outputTable))
            .addParameter("pubsubReadErrorTable", pubsubErrorsSpec)
            .addParameter("inferenceErrorTable", inferenceErrorsSpec)
            .addParameter("bigqueryWriteErrorTable", bqErrorsSpec);

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    // 4. Publish valid prompts, a null-prompt message (filtered), and a malformed JSON message.
    List<Map<String, String>> validMessages =
        List.of(
            Map.of("request_id", "req-1", "prompt", "hello from dataflow"),
            Map.of("request_id", "req-2", "prompt", "beam yaml inference"));
    for (Map<String, String> message : validMessages) {
      pubsubResourceManager.publish(
          inputTopic, Map.of(), ByteString.copyFromUtf8(new JSONObject(message).toString()));
    }
    pubsubResourceManager.publish(
        inputTopic,
        Map.of(),
        ByteString.copyFromUtf8("{\"request_id\":\"req-null\",\"prompt\":null}"));
    pubsubResourceManager.publish(inputTopic, Map.of(), ByteString.copyFromUtf8("{not-valid-json"));

    // 5. Wait for predictions and dead-letter error row to land in BigQuery.
    PipelineOperator.Result result =
        pipelineOperator()
            .waitForConditionsAndFinish(
                createConfig(info),
                BigQueryRowsCheck.builder(bigQueryResourceManager, outputTable)
                    .setMinRows(validMessages.size())
                    .build(),
                BigQueryRowsCheck.builder(
                        bigQueryResourceManager, TableId.of(datasetId, PUBSUB_ERROR_TABLE_NAME))
                    .setMinRows(1)
                    .build());

    assertThatResult(result).meetsConditions();

    TableResult records = bigQueryResourceManager.readTable(TABLE_NAME);
    assertEquals(validMessages.size(), records.getTotalRows());

    Map<String, String> predictionsById = new HashMap<>();
    for (FieldValueList row : records.iterateAll()) {
      JSONObject record = new JSONObject(row.get(0).getStringValue());
      predictionsById.put(record.getString("request_id"), record.getString("prediction"));
    }
    assertEquals("\"echo: hello from dataflow\"", predictionsById.get("req-1"));
    assertEquals("\"echo: beam yaml inference\"", predictionsById.get("req-2"));

    long errorRowCount = bigQueryResourceManager.getRowCount(PUBSUB_ERROR_TABLE_NAME);
    assertTrue("Expected at least one Pub/Sub read error row", errorRowCount >= 1);
  }
}
