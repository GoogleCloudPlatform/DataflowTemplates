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

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import java.awt.Color;
import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import javax.imageio.ImageIO;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator.Result;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.bigquery.BigQueryResourceManager;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Integration test for {@link GcsCsvToBigQueryImageEmbeddingsYaml}. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(GcsCsvToBigQueryImageEmbeddingsYaml.class)
@RunWith(JUnit4.class)
public final class GcsCsvToBigQueryImageEmbeddingsYamlIT extends TemplateTestBase {

  private static final String TABLE_NAME = "image_embeddings";
  private static final String MAP_ERROR_TABLE_NAME = "image_load_errors";
  private static final String BQ_ERROR_TABLE_NAME = "bigquery_write_errors";
  private static final int EMBEDDING_DIMENSION = 512;

  private BigQueryResourceManager bigQueryResourceManager;

  @Before
  public void setUp() {
    bigQueryResourceManager =
        BigQueryResourceManager.builder(testName, PROJECT, credentials).build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(bigQueryResourceManager);
  }

  @Test
  public void testGcsCsvToBigQueryImageEmbeddings() throws IOException {
    // 1. Upload two small synthetic JPEG images and a catalog CSV referencing them.
    gcsClient.createArtifact("images/red.jpg", createSampleJpeg(Color.RED));
    gcsClient.createArtifact("images/blue.jpg", createSampleJpeg(Color.BLUE));

    String redUri = getGcsPath("images/red.jpg");
    String blueUri = getGcsPath("images/blue.jpg");
    String csvContent =
        String.format("item_id,image_gcs_uri\nitem-1,%s\nitem-2,%s\n", redUri, blueUri);
    gcsClient.createArtifact("input/catalog.csv", csvContent);

    // 2. Setup BigQuery dataset and target vector catalog table.
    Schema bqSchema =
        Schema.of(
            Field.of("item_id", StandardSQLTypeName.STRING),
            Field.of("image_gcs_uri", StandardSQLTypeName.STRING),
            Field.newBuilder("embedding", StandardSQLTypeName.FLOAT64)
                .setMode(Field.Mode.REPEATED)
                .build());
    bigQueryResourceManager.createDataset(REGION);
    TableId outputTable = bigQueryResourceManager.createTable(TABLE_NAME, bqSchema);
    String datasetId = bigQueryResourceManager.getDatasetId();
    String mapErrorsSpec = String.format("%s:%s.%s", PROJECT, datasetId, MAP_ERROR_TABLE_NAME);
    String bqErrorsSpec = String.format("%s:%s.%s", PROJECT, datasetId, BQ_ERROR_TABLE_NAME);

    String artifactLocation = getGcsPath("ml-artifacts/" + UUID.randomUUID());

    // 3. Launch the template.
    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("csvPath", getGcsPath("input/catalog.csv"))
            .addParameter("artifactLocation", artifactLocation)
            .addParameter("dimension", String.valueOf(EMBEDDING_DIMENSION))
            .addParameter("gcpProject", PROJECT)
            .addParameter("gcpLocation", "us-central1")
            .addParameter("table", toTableSpecLegacy(outputTable))
            .addParameter("createDisposition", "CREATE_IF_NEEDED")
            .addParameter("mapFieldsErrorTable", mapErrorsSpec)
            .addParameter("bigqueryWriteErrorTable", bqErrorsSpec);

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    // 4. Wait for completion and verify embeddings were written with expected dimension.
    Result result = pipelineOperator().waitUntilDone(createConfig(info));
    assertThatResult(result).isLaunchFinished();

    TableResult records = bigQueryResourceManager.readTable(TABLE_NAME);
    assertEquals(2, records.getTotalRows());
    Set<String> itemIds = new HashSet<>();
    for (FieldValueList row : records.iterateAll()) {
      JSONObject record = new JSONObject(row.get(0).getStringValue());
      itemIds.add(record.getString("item_id"));
      assertEquals(EMBEDDING_DIMENSION, record.getJSONArray("embedding").length());
    }
    assertEquals(Set.of("item-1", "item-2"), itemIds);
    assertErrorTableEmpty(MAP_ERROR_TABLE_NAME);
    assertErrorTableEmpty(BQ_ERROR_TABLE_NAME);
  }

  private void assertErrorTableEmpty(String tableName) {
    try {
      bigQueryResourceManager.getTableIfExists(tableName);
    } catch (IllegalStateException expectedWhenNoErrorsWritten) {
      return;
    }
    assertEquals(0L, bigQueryResourceManager.getRowCount(tableName).longValue());
  }

  private static byte[] createSampleJpeg(Color color) throws IOException {
    BufferedImage image = new BufferedImage(64, 64, BufferedImage.TYPE_INT_RGB);
    Graphics2D graphics = image.createGraphics();
    try {
      graphics.setColor(color);
      graphics.fillRect(0, 0, 64, 64);
    } finally {
      graphics.dispose();
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ImageIO.write(image, "jpg", out);
    return out.toByteArray();
  }
}
