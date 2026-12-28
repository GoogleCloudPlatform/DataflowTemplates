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
package com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.Type;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.Mod;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.ModColumnType;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.TrackedSpannerColumn;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.TrackedSpannerTable;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.schemautils.SchemaUpdateUtils;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.schemautils.SpannerChangeStreamsUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.io.gcp.spanner.SpannerAccessor;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ModType;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.TypeCode;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ValueCaptureType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public final class SchemaUpdateUtilsTest {
  private static final String changeStreamName = "Singers";
  @Mock private DatabaseClient mockDatabaseClient;
  @Mock private ReadContext mockReadContext;
  @Mock private SpannerAccessor mockSpannerAccessor;
  private Timestamp now = Timestamp.now();
  private Options.RpcPriority priority = Options.RpcPriority.HIGH;

  @Before
  public void setUp() {
    when(mockSpannerAccessor.getDatabaseClient()).thenReturn(mockDatabaseClient);
  }

  public Map<String, TrackedSpannerTable> createSpannerTableByName() {
    List<TrackedSpannerColumn> singersPkColumns =
        Collections.singletonList(TrackedSpannerColumn.create("SingerId", Type.int64(), -1, 1));
    List<TrackedSpannerColumn> singersNonPkColumns =
        Collections.singletonList(TrackedSpannerColumn.create("FirstName", Type.string(), 2, -1));
    Map<String, TrackedSpannerTable> spannerTableByName = new HashMap<>();
    spannerTableByName.put(
        "Singers", new TrackedSpannerTable("Singers", singersPkColumns, singersNonPkColumns));
    return spannerTableByName;
  }

  @Test
  public void testDetectDiffColumnInModWithoutDiff() {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    ObjectNode nonPkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    nonPkColJsonNode.put("FirstName", "firstName");
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("INT64"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("STRING"), false, 2));
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            nonPkColJsonNode.toString(),
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.INSERT,
            ValueCaptureType.OLD_AND_NEW_VALUES,
            1L,
            1L);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    assertThat(SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)).isEqualTo(false);
  }

  @Test
  public void testDetectDiffColumnInModWithColDiff() {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    ObjectNode nonPkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    nonPkColJsonNode.put("FirstName", "firstName");
    nonPkColJsonNode.put("LastName", "lastName");
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("{\"code\":\"STRING\"}"), false, 2));
    rowTypes.add(new ModColumnType("LastName", new TypeCode("{\"code\":\"STRING\"}"), false, 3));
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            nonPkColJsonNode.toString(),
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.INSERT,
            ValueCaptureType.OLD_AND_NEW_VALUES,
            1L,
            1L);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    assertThat(SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)).isEqualTo(true);
  }

  @Test
  public void testDetectDiffColumnInModWithNullNewValues() {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("{\"code\":\"STRING\"}"), false, 2));
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            null,
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.DELETE,
            ValueCaptureType.NEW_ROW,
            1L,
            1L);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    assertThat(SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)).isFalse();
  }

  @Test
  public void testDetectDiffColumnInModWithEmptyNewValues() {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("{\"code\":\"STRING\"}"), false, 2));
    // Distinct String instance so the test verifies value check rather than reference equality.
    String emptyNewValuesJson = new String("");
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            emptyNewValuesJson,
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.DELETE,
            ValueCaptureType.NEW_ROW,
            1L,
            1L);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    assertThat(SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)).isFalse();
  }

  @Test
  public void testDetectDiffColumnInModWithMissingTable() {
    Mod mod = createDeleteModWithNullNewValues(ValueCaptureType.NEW_ROW);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    assertThat(SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)).isTrue();
  }

  @Test
  public void testUpdateStoredSchemaNewRow() {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    ObjectNode nonPkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    nonPkColJsonNode.put("FirstName", "firstName");
    nonPkColJsonNode.put("LastName", "lastName");
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("{\"code\":\"STRING\"}"), false, 2));
    rowTypes.add(new ModColumnType("LastName", new TypeCode("{\"code\":\"STRING\"}"), false, 3));
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            nonPkColJsonNode.toString(),
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.INSERT,
            ValueCaptureType.NEW_ROW,
            1L,
            1L);
    Map<String, TrackedSpannerTable> spannerTableByName = createSpannerTableByName();
    SchemaUpdateUtils.updateStoredSchemaNewRow(
        mod, spannerTableByName, Dialect.GOOGLE_STANDARD_SQL);
    assertThat(spannerTableByName.get("Singers").getNonPkColumns().size()).isEqualTo(2);
  }

  public void testUpdateStoredSchemaInNeeded(ValueCaptureType valueCaptureType, Dialect dialect) {
    // Construct expectedSpannerTableByName got from INFORMATION_SCHEMA
    Map<String, TrackedSpannerTable> expectedSpannerTableByName = new HashMap<>();
    List<TrackedSpannerColumn> singersPkColumns =
        Collections.singletonList(TrackedSpannerColumn.create("SingerId", Type.int64(), -1, 1));
    List<TrackedSpannerColumn> singersNonPkColumns =
        Arrays.asList(
            TrackedSpannerColumn.create("FirstName", Type.string(), 2, -1),
            TrackedSpannerColumn.create("LastName", Type.string(), 3, -1));
    expectedSpannerTableByName.put(
        "Singers", new TrackedSpannerTable("Singers", singersPkColumns, singersNonPkColumns));
    // Construct the current mod.
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    ObjectNode nonPkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    nonPkColJsonNode.put("FirstName", "firstName");
    nonPkColJsonNode.put("LastName", "lastName");
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("FirstName", new TypeCode("{\"code\":\"STRING\"}"), false, 2));
    rowTypes.add(new ModColumnType("LastName", new TypeCode("{\"code\":\"STRING\"}"), false, 3));
    Mod mod =
        new Mod(
            pkColJsonNode.toString(),
            nonPkColJsonNode.toString(),
            Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
            "1",
            true,
            "00000001",
            "Singers",
            rowTypes,
            ModType.INSERT,
            valueCaptureType,
            1L,
            1L);

    try (MockedConstruction<SpannerChangeStreamsUtils> mockedSpannerChangeStreamsUtils =
        Mockito.mockConstruction(
            SpannerChangeStreamsUtils.class,
            (mock, context) -> {
              when(mock.getSpannerTableByName()).thenReturn(expectedSpannerTableByName);
            })) {
      // The current stored schema information.
      Map<String, TrackedSpannerTable> currSpannerTableByName = createSpannerTableByName();
      currSpannerTableByName =
          SchemaUpdateUtils.updateStoredSchemaIfNeeded(
              mockSpannerAccessor,
              changeStreamName,
              dialect,
              mod,
              currSpannerTableByName,
              priority);
      // Ensure the stored schema is updated with the schema from INFORMATION_SCHEMA.
      assertThat(expectedSpannerTableByName.get("Singers").getNonPkColumns().size()).isEqualTo(2);
      assertThat(currSpannerTableByName.get("Singers").getNonPkColumns().size()).isEqualTo(2);
    }
  }

  @Test
  public void testUpdateStoredSchemaInNeeded() {
    testUpdateStoredSchemaInNeeded(
        ValueCaptureType.OLD_AND_NEW_VALUES, Dialect.GOOGLE_STANDARD_SQL);
    testUpdateStoredSchemaInNeeded(ValueCaptureType.NEW_ROW, Dialect.GOOGLE_STANDARD_SQL);
    testUpdateStoredSchemaInNeeded(ValueCaptureType.OLD_AND_NEW_VALUES, Dialect.POSTGRESQL);
    testUpdateStoredSchemaInNeeded(ValueCaptureType.NEW_ROW, Dialect.POSTGRESQL);
  }

  @Test
  public void testUpdateStoredSchemaNewRowDeleteWithNullNewValuesOnNewTable() {
    Mod mod = createDeleteModWithNullNewValues(ValueCaptureType.NEW_ROW);
    Map<String, TrackedSpannerTable> spannerTableByName = new HashMap<>();

    SchemaUpdateUtils.updateStoredSchemaNewRow(
        mod, spannerTableByName, Dialect.GOOGLE_STANDARD_SQL);

    TrackedSpannerTable expectedTable =
        new TrackedSpannerTable(
            "Albums",
            Arrays.asList(
                TrackedSpannerColumn.create("SingerId", Type.int64(), -1, 1),
                TrackedSpannerColumn.create("AlbumId", Type.int64(), -1, 2)),
            Collections.emptyList());
    assertThat(spannerTableByName).containsKey("Albums");
    TrackedSpannerTable actualTable = spannerTableByName.get("Albums");
    assertThat(actualTable).isEqualTo(expectedTable);
    assertThat(actualTable.getPkColumns())
        .containsExactlyElementsIn(expectedTable.getPkColumns())
        .inOrder();
    assertThat(actualTable.getNonPkColumns()).isEmpty();
    assertThat(actualTable.getAllColumns())
        .containsExactlyElementsIn(expectedTable.getAllColumns())
        .inOrder();
  }

  private void testUpdateStoredSchemaIfNeededDeleteWithNullNewValues(
      ValueCaptureType valueCaptureType, Dialect dialect) {
    Mod mod = createDeleteModWithNullNewValues(valueCaptureType);
    TrackedSpannerTable expectedTable =
        new TrackedSpannerTable(
            "Albums",
            Arrays.asList(
                TrackedSpannerColumn.create("SingerId", Type.int64(), -1, 1),
                TrackedSpannerColumn.create("AlbumId", Type.int64(), -1, 2)),
            Collections.emptyList());

    try (MockedConstruction<SpannerChangeStreamsUtils> mockedSpannerChangeStreamsUtils =
        Mockito.mockConstruction(SpannerChangeStreamsUtils.class)) {
      Map<String, TrackedSpannerTable> currSpannerTableByName = new HashMap<>();
      currSpannerTableByName =
          SchemaUpdateUtils.updateStoredSchemaIfNeeded(
              mockSpannerAccessor,
              changeStreamName,
              dialect,
              mod,
              currSpannerTableByName,
              priority);

      assertThat(mockedSpannerChangeStreamsUtils.constructed()).isEmpty();
      assertThat(currSpannerTableByName).containsKey("Albums");
      TrackedSpannerTable actualTable = currSpannerTableByName.get("Albums");
      assertThat(actualTable).isEqualTo(expectedTable);
      assertThat(actualTable.getAllColumns())
          .containsExactlyElementsIn(expectedTable.getAllColumns())
          .inOrder();
    }
  }

  @Test
  public void testUpdateStoredSchemaIfNeededDeleteWithNullNewValues() {
    testUpdateStoredSchemaIfNeededDeleteWithNullNewValues(
        ValueCaptureType.NEW_ROW, Dialect.GOOGLE_STANDARD_SQL);
    testUpdateStoredSchemaIfNeededDeleteWithNullNewValues(
        ValueCaptureType.NEW_ROW_AND_OLD_VALUES, Dialect.GOOGLE_STANDARD_SQL);
    testUpdateStoredSchemaIfNeededDeleteWithNullNewValues(
        ValueCaptureType.NEW_ROW, Dialect.POSTGRESQL);
    testUpdateStoredSchemaIfNeededDeleteWithNullNewValues(
        ValueCaptureType.NEW_ROW_AND_OLD_VALUES, Dialect.POSTGRESQL);
  }

  private Mod createDeleteModWithNullNewValues(ValueCaptureType valueCaptureType) {
    ObjectNode pkColJsonNode = new ObjectNode(JsonNodeFactory.instance);
    pkColJsonNode.put("SingerId", 1);
    pkColJsonNode.put("AlbumId", 2);
    List<ModColumnType> rowTypes = new ArrayList<>();
    rowTypes.add(new ModColumnType("SingerId", new TypeCode("{\"code\":\"INT64\"}"), true, 1));
    rowTypes.add(new ModColumnType("AlbumId", new TypeCode("{\"code\":\"INT64\"}"), true, 2));
    rowTypes.add(new ModColumnType("AlbumTitle", new TypeCode("{\"code\":\"STRING\"}"), false, 3));
    return new Mod(
        pkColJsonNode.toString(),
        null,
        Timestamp.ofTimeSecondsAndNanos(1650908264L, 925679000),
        "1",
        true,
        "00000001",
        "Albums",
        rowTypes,
        ModType.DELETE,
        valueCaptureType,
        1L,
        1L);
  }
}
