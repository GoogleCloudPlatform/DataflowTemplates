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

import com.google.cloud.teleport.it.iceberg.IcebergResourceManager;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.TestProperties;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.storage.GcsResourceManager;
import org.apache.beam.it.kafka.KafkaResourceManager;
import org.apache.iceberg.data.Record;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Integration test for {@link KafkaToIcebergEmbeddingsYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(KafkaToIcebergEmbeddingsYaml.class)
@RunWith(JUnit4.class)
public final class KafkaToIcebergEmbeddingsYamlIT extends TemplateTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(KafkaToIcebergEmbeddingsYamlIT.class);

  private static final String CATALOG_NAME = "hadoop_catalog";
  private static final String TEST_MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2";
  private static final int EXPECTED_EMBEDDING_DIMS = 384;

  private final String namespace =
      "kafka_iceberg_emb_" + UUID.randomUUID().toString().replace("-", "");
  private final String icebergTableIdentifier = namespace + ".embeddings_table";
  private final String kafkaErrorTableIdentifier = namespace + ".kafka_read_errors";
  private final String icebergErrorTableIdentifier = namespace + ".iceberg_write_errors";

  private KafkaResourceManager kafkaResourceManager;
  private IcebergResourceManager icebergResourceManager;
  private GcsResourceManager warehouseGcsResourceManager;

  @Before
  public void setUp() throws IOException {
    warehouseGcsResourceManager =
        artifactBucketName != null && !artifactBucketName.isEmpty()
            ? GcsResourceManager.builder(
                    artifactBucketName, getClass().getSimpleName(), credentials)
                .build()
            : GcsResourceManager.builder(getClass().getSimpleName(), credentials).build();
    warehouseGcsResourceManager.registerTempDir(namespace);

    icebergResourceManager =
        IcebergResourceManager.builder(testName)
            .setCatalogName(CATALOG_NAME)
            .setCatalogProperties(getCatalogProperties())
            .build();
    icebergResourceManager.createNamespace(namespace);

    kafkaResourceManager =
        KafkaResourceManager.builder(testName).setHost(TestProperties.hostIp()).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(
        kafkaResourceManager, icebergResourceManager, warehouseGcsResourceManager);
  }

  @Test
  public void testKafkaToIcebergEmbeddings() throws IOException {
    // Re-invoke createNamespace as a propagation barrier for BigLake REST catalog.
    icebergResourceManager.createNamespace(namespace);

    String topicName = kafkaResourceManager.createTopic(testName, 5);
    String artifactLocation = getGcsPath("ml-artifacts/" + UUID.randomUUID());

    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter(
                "bootstrapServers",
                kafkaResourceManager.getBootstrapServers().replace("PLAINTEXT://", ""))
            .addParameter("topic", topicName)
            .addParameter("artifactLocation", artifactLocation)
            .addParameter("embeddingModelName", TEST_MODEL_NAME)
            .addParameter("table", icebergTableIdentifier)
            .addParameter("catalogName", CATALOG_NAME)
            .addParameter("catalogProperties", new JSONObject(getCatalogProperties()).toString())
            .addParameter("triggeringFrequencySeconds", "10")
            .addParameter("kafkaReadErrorTable", kafkaErrorTableIdentifier)
            .addParameter("icebergErrorTable", icebergErrorTableIdentifier);

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    KafkaProducer<String, String> kafkaProducer =
        kafkaResourceManager.buildProducer(new StringSerializer(), new StringSerializer());

    List<Map<String, String>> validEvents =
        List.of(
            Map.of("event_id", "evt-1", "text_content", "Streaming Kafka events into Iceberg."),
            Map.of(
                "event_id",
                "evt-2",
                "text_content",
                "SentenceTransformer generates dense embeddings."),
            Map.of("event_id", "evt-3", "text_content", "Apache Beam YAML MLTransform pipeline."));
    for (Map<String, String> event : validEvents) {
      publish(kafkaProducer, topicName, event.get("event_id"), new JSONObject(event).toString());
    }
    // Publish a malformed message to exercise the Kafka dead-letter Iceberg table.
    publish(kafkaProducer, topicName, "evt-bad", "{not-valid-json");

    PipelineOperator.Result result =
        pipelineOperator()
            .waitForConditionsAndFinish(
                createConfig(info),
                () -> {
                  try {
                    return icebergResourceManager.read(icebergTableIdentifier).size()
                        >= validEvents.size();
                  } catch (Exception e) {
                    return false;
                  }
                },
                () -> {
                  try {
                    return icebergResourceManager.read(kafkaErrorTableIdentifier).size() >= 1;
                  } catch (Exception e) {
                    return false;
                  }
                });

    assertThatResult(result).meetsConditions();

    List<Record> icebergRecords = icebergResourceManager.read(icebergTableIdentifier);
    assertEquals(validEvents.size(), icebergRecords.size());
    icebergRecords.sort(Comparator.comparing(r -> String.valueOf(r.getField("event_id"))));
    assertEquals("evt-1", icebergRecords.get(0).getField("event_id"));
    assertEquals("evt-2", icebergRecords.get(1).getField("event_id"));
    assertEquals("evt-3", icebergRecords.get(2).getField("event_id"));
    for (Record record : icebergRecords) {
      Object embedding = record.getField("embedding");
      assertTrue("Expected List embedding field", embedding instanceof List<?>);
      assertEquals(EXPECTED_EMBEDDING_DIMS, ((List<?>) embedding).size());
    }

    List<Record> kafkaErrorRecords = icebergResourceManager.read(kafkaErrorTableIdentifier);
    assertTrue("Expected at least one Kafka error record", kafkaErrorRecords.size() >= 1);
  }

  private void publish(
      KafkaProducer<String, String> producer, String topicName, String key, String value) {
    try {
      producer.send(new ProducerRecord<>(topicName, key, value)).get();
      LOG.info("Published Kafka record with key {}", key);
    } catch (Exception e) {
      throw new RuntimeException("Error publishing record to Kafka", e);
    }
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
        "type",
        "rest",
        "uri",
        "https://biglake.googleapis.com/iceberg/v1/restcatalog",
        "warehouse",
        "gs://" + warehouseGcsResourceManager.getBucket(),
        "header.x-goog-user-project",
        PROJECT,
        "rest.auth.type",
        "org.apache.iceberg.gcp.auth.GoogleAuthManager");
  }
}
