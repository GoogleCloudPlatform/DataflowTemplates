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
import java.io.IOException;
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

/** Integration test for {@link PubSubToBigQueryHuggingFaceInferenceYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(PubSubToBigQueryHuggingFaceInferenceYaml.class)
@RunWith(JUnit4.class)
public final class PubSubToBigQueryHuggingFaceInferenceYamlIT extends TemplateTestBase {

  private static final String TABLE_NAME = "sentiment_predictions";
  private static final String PUBSUB_ERROR_TABLE_NAME = "pubsub_read_errors";
  private static final String INFERENCE_ERROR_TABLE_NAME = "inference_errors";
  private static final String BQ_ERROR_TABLE_NAME = "bigquery_write_errors";

  private PubsubResourceManager pubsubResourceManager;
  private BigQueryResourceManager bigQueryResourceManager;

  @Before
  public void setUp() throws IOException {
    pubsubResourceManager =
        PubsubResourceManager.builder(testName, PROJECT, credentialsProvider).build();
    bigQueryResourceManager =
        BigQueryResourceManager.builder(testName, PROJECT, credentials).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(pubsubResourceManager, bigQueryResourceManager);
  }

  @Test
  public void testPubSubToBigQueryHuggingFaceInference() throws IOException {
    // 1. Setup BigQuery dataset and predictions table.
    Schema bqSchema =
        Schema.of(
            Field.of("message_id", StandardSQLTypeName.STRING),
            Field.of("text", StandardSQLTypeName.STRING),
            Field.of("sentiment_label", StandardSQLTypeName.STRING),
            Field.of("sentiment_score", StandardSQLTypeName.FLOAT64));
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

    // 3. Launch the streaming Hugging Face inference template.
    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("subscription", inputSubscription.toString())
            .addParameter("table", toTableSpecLegacy(outputTable))
            .addParameter("pubsubReadErrorTable", pubsubErrorsSpec)
            .addParameter("inferenceErrorTable", inferenceErrorsSpec)
            .addParameter("bigqueryWriteErrorTable", bqErrorsSpec);

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    // 4. Publish positive/negative messages, a long (>512 token) message to verify truncation,
    // a null-text message (filtered), and a malformed message.
    String longPositiveText = "I love Apache Beam and Dataflow! ".repeat(100);
    List<Map<String, String>> validMessages =
        List.of(
            Map.of("message_id", "msg-pos", "text", "I love Apache Beam and Dataflow!"),
            Map.of("message_id", "msg-neg", "text", "This outage is terrible and frustrating."),
            Map.of("message_id", "msg-long", "text", longPositiveText));
    for (Map<String, String> message : validMessages) {
      pubsubResourceManager.publish(
          inputTopic, Map.of(), ByteString.copyFromUtf8(new JSONObject(message).toString()));
    }
    pubsubResourceManager.publish(
        inputTopic,
        Map.of(),
        ByteString.copyFromUtf8("{\"message_id\":\"msg-null\",\"text\":null}"));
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

    Map<String, String> labelsById = new HashMap<>();
    for (FieldValueList row : records.iterateAll()) {
      JSONObject record = new JSONObject(row.get(0).getStringValue());
      String messageId = record.getString("message_id");
      String label = record.getString("sentiment_label");
      double score = record.getDouble("sentiment_score");
      labelsById.put(messageId, label);
      assertTrue("Expected confidence score > 0.5 for " + messageId, score > 0.5);
    }
    assertEquals("POSITIVE", labelsById.get("msg-pos"));
    assertEquals("NEGATIVE", labelsById.get("msg-neg"));
    assertEquals("POSITIVE", labelsById.get("msg-long"));

    long errorRowCount = bigQueryResourceManager.getRowCount(PUBSUB_ERROR_TABLE_NAME);
    assertTrue("Expected at least one Pub/Sub read error row", errorRowCount >= 1);
  }
}
