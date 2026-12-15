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

import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.gcp.bigtable.BigtableResourceManagerUtils.generateTableId;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.teleport.it.iceberg.IcebergResourceManager;
import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.TemplateTestBase;
import org.apache.beam.it.gcp.bigtable.BigtableResourceManager;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Integration test for {@link BigtableToLakehouseYaml} template. */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@TemplateIntegrationTest(BigtableToLakehouseYaml.class)
@RunWith(JUnit4.class)
public final class BigtableToLakehouseYamlIT extends TemplateTestBase {

  private static final String COLUMN_FAMILY = "cf1";
  private static final String CATALOG_NAME = "hadoop_catalog";
  private static final String LAKEHOUSE_TABLE_NAME = "lakehouse_table";

  private final String namespace =
      "bigtable_lakehouse_ns_" + UUID.randomUUID().toString().replace("-", "");
  private final String lakehouseTableIdentifier = namespace + "." + LAKEHOUSE_TABLE_NAME;

  private BigtableResourceManager bigtableResourceManager;
  private IcebergResourceManager icebergResourceManager;

  @Before
  public void setUp() throws IOException {
    gcsClient.registerTempDir(namespace);

    bigtableResourceManager =
        BigtableResourceManager.builder(testName, PROJECT, credentialsProvider)
            .maybeUseStaticInstance()
            .build();

    icebergResourceManager =
        IcebergResourceManager.builder(testName)
            .setCatalogName(CATALOG_NAME)
            .setCatalogProperties(getCatalogProperties())
            .build();
  }

  @After
  public void tearDown() {
    ResourceManagerUtils.cleanResources(bigtableResourceManager, icebergResourceManager);
  }

  @Test
  public void testBigtableToLakehouse() throws Exception {
    // 1. Arrange: Create and populate Bigtable source table.
    String tableId = generateTableId("bt_lh");
    bigtableResourceManager.createTable(tableId, ImmutableList.of(COLUMN_FAMILY));
    bigtableResourceManager.write(
        ImmutableList.of(
            RowMutation.create(tableId, "row1")
                .setCell(COLUMN_FAMILY, "cq1", 1000L, "Alice")
                .setCell(COLUMN_FAMILY, "cq2", 2000L, "Bob"),
            RowMutation.create(tableId, "row2").setCell(COLUMN_FAMILY, "cq1", 3000L, "Charlie")));

    // Create destination Lakehouse table matching ReadFromBigTable's flattened schema.
    icebergResourceManager.createNamespace(namespace);
    Types.StructType cellStruct =
        Types.StructType.of(
            Types.NestedField.required(6, "value", Types.BinaryType.get()),
            Types.NestedField.required(7, "timestamp_micros", Types.LongType.get()));
    Schema icebergSchema =
        new Schema(
            Types.NestedField.required(1, "key", Types.BinaryType.get()),
            Types.NestedField.required(2, "family_name", Types.StringType.get()),
            Types.NestedField.required(3, "column_qualifier", Types.BinaryType.get()),
            Types.NestedField.required(4, "cells", Types.ListType.ofRequired(5, cellStruct)));
    icebergResourceManager.createTable(lakehouseTableIdentifier, icebergSchema);

    // 2. Act: Launch the Bigtable to Lakehouse YAML template.
    LaunchConfig.Builder options =
        LaunchConfig.builder(testName, specPath)
            .addParameter("projectId", PROJECT)
            .addParameter("instanceId", bigtableResourceManager.getInstanceId())
            .addParameter("tableId", tableId)
            .addParameter("flatten", "true")
            .addParameter("lakehouseTable", lakehouseTableIdentifier)
            .addParameter("lakehouseCatalogName", CATALOG_NAME)
            .addParameter(
                "lakehouseCatalogProperties", new JSONObject(getCatalogProperties()).toString());

    LaunchInfo info = launchTemplate(options);
    assertThatPipeline(info).isRunning();

    PipelineOperator.Result result = pipelineOperator().waitUntilDone(createConfig(info));

    // 3. Assert: Verify all three flattened column records landed in Lakehouse.
    assertThatResult(result).isLaunchFinished();

    List<Record> records = icebergResourceManager.read(lakehouseTableIdentifier);
    assertThat(records).hasSize(3);

    Map<String, Record> recordsByCoordinate = new HashMap<>();
    for (Record record : records) {
      String key = decodeUtf8((ByteBuffer) record.getField("key"));
      String family = (String) record.getField("family_name");
      String qualifier = decodeUtf8((ByteBuffer) record.getField("column_qualifier"));
      recordsByCoordinate.put(key + "|" + family + "|" + qualifier, record);
    }

    assertSingleCell(recordsByCoordinate, "row1|cf1|cq1", "Alice", 1000L);
    assertSingleCell(recordsByCoordinate, "row1|cf1|cq2", "Bob", 2000L);
    assertSingleCell(recordsByCoordinate, "row2|cf1|cq1", "Charlie", 3000L);
  }

  @SuppressWarnings("unchecked")
  private static void assertSingleCell(
      Map<String, Record> recordsByCoordinate,
      String coordinate,
      String expectedValue,
      long expectedTimestampMicros) {
    assertThat(recordsByCoordinate).containsKey(coordinate);
    List<Record> cells = (List<Record>) recordsByCoordinate.get(coordinate).getField("cells");
    assertThat(cells).hasSize(1);
    Record cell = cells.get(0);
    assertThat(decodeUtf8((ByteBuffer) cell.getField("value"))).isEqualTo(expectedValue);
    assertThat(cell.getField("timestamp_micros")).isEqualTo(expectedTimestampMicros);
  }

  private static String decodeUtf8(ByteBuffer buffer) {
    return StandardCharsets.UTF_8.decode(buffer.slice()).toString();
  }

  private Map<String, String> getCatalogProperties() {
    return Map.of(
        "type", "rest",
        "uri", "https://biglake.googleapis.com/iceberg/v1/restcatalog",
        "warehouse", "gs://" + gcsClient.getBucket(),
        "header.x-goog-user-project", PROJECT,
        "rest.auth.type", "org.apache.iceberg.gcp.auth.GoogleAuthManager",
        "rest-metrics-reporting-enabled", "false");
  }
}
