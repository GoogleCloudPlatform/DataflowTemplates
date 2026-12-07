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
package com.google.cloud.teleport.v2.templates.source.neptune;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamEventAggregator.EmittedChangeEvent;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.ElementSnapshot;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamRecord;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.Test;

/** Unit tests for {@link NeptuneStreamEventAggregator}. */
public final class NeptuneStreamEventAggregatorTest {

  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  public void testVertexAndEdgeInsertCommitAggregationAndDataTypes() throws Exception {
    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    NeptuneStreamEventAggregator aggregator =
        new NeptuneStreamEventAggregator(mockClient, "test-neptune");
    long ts = 1796655221690L;

    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    1L,
                    ts,
                    "ADD",
                    "v-1",
                    "vl",
                    "label",
                    TextNode.valueOf("Person"),
                    "String",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    2L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "name",
                    TextNode.valueOf("Diana"),
                    "String",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    3L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "age",
                    LongNode.valueOf(34L),
                    "Long",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    4L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "active",
                    BooleanNode.TRUE,
                    "Boolean",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    5L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "score",
                    DoubleNode.valueOf(98.5),
                    "Double",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    6L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "created_at",
                    LongNode.valueOf(1796655221000L),
                    "Date",
                    null,
                    null,
                    false))
            .isEmpty());
    assertTrue(
        aggregator
            .addRecord(
                new NeptuneStreamRecord(
                    1L,
                    7L,
                    ts,
                    "ADD",
                    "e-1",
                    "e",
                    "label",
                    TextNode.valueOf("WORKS_AT"),
                    "String",
                    "v-1",
                    "c-1",
                    false))
            .isEmpty());

    List<EmittedChangeEvent> events =
        aggregator.addRecord(
            new NeptuneStreamRecord(
                1L,
                8L,
                ts,
                "ADD",
                "e-1",
                "ep",
                "since",
                LongNode.valueOf(2024L),
                "Long",
                null,
                null,
                true));

    assertEquals(2, events.size());

    // Vertex INSERT must be emitted before edge INSERT.
    JsonNode personEvent = mapper.readTree(events.get(0).getJsonPayload());
    assertEquals("neptune", personEvent.get(Constants.EVENT_SOURCE_TYPE_KEY).asText());
    assertEquals("Person", personEvent.get(Constants.EVENT_TABLE_NAME_KEY).asText());
    assertEquals(Constants.INSERT_EVENT, personEvent.get(Constants.EVENT_CHANGE_TYPE_KEY).asText());
    assertEquals("v-1", personEvent.get("neptune_id").asText());
    assertEquals("Diana", personEvent.get("name").asText());
    assertEquals(34L, personEvent.get("age").asLong());
    assertTrue(personEvent.get("active").asBoolean());
    assertEquals(98.5, personEvent.get("score").asDouble(), 0.001);
    assertEquals("2026-12-07T14:53:41Z", personEvent.get("created_at").asText());
    assertEquals(1L, personEvent.get(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY).asLong());
    assertEquals(6L, personEvent.get(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY).asLong());

    JsonNode edgeEvent = mapper.readTree(events.get(1).getJsonPayload());
    assertEquals("WORKS_AT", edgeEvent.get(Constants.EVENT_TABLE_NAME_KEY).asText());
    assertEquals(Constants.INSERT_EVENT, edgeEvent.get(Constants.EVENT_CHANGE_TYPE_KEY).asText());
    assertEquals("e-1", edgeEvent.get("neptune_id").asText());
    assertEquals("v-1", edgeEvent.get("from_id").asText());
    assertEquals("c-1", edgeEvent.get("to_id").asText());
    assertEquals(2024L, edgeEvent.get("since").asLong());
  }

  @Test
  public void testPartialPropertyUpdateHydratesLabelAndHandlesPropertyRemoval() throws Exception {
    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    Map<String, JsonNode> hydratedProps = new LinkedHashMap<>();
    hydratedProps.put("name", TextNode.valueOf("Alice"));
    hydratedProps.put("age", LongNode.valueOf(32L));
    when(mockClient.lookupElement("v-existing", false))
        .thenReturn(
            Optional.of(
                new ElementSnapshot(
                    Collections.singletonList("Person"), false, null, null, hydratedProps)));

    NeptuneStreamEventAggregator aggregator =
        new NeptuneStreamEventAggregator(mockClient, "test-neptune");
    long ts = 1796655300000L;

    // Commit removes old age=31, adds new age=32, and removes role completely.
    aggregator.addRecord(
        new NeptuneStreamRecord(
            2L,
            1L,
            ts,
            "REMOVE",
            "v-existing",
            "vp",
            "age",
            LongNode.valueOf(31L),
            "Long",
            null,
            null,
            false));
    aggregator.addRecord(
        new NeptuneStreamRecord(
            2L,
            2L,
            ts,
            "ADD",
            "v-existing",
            "vp",
            "age",
            LongNode.valueOf(32L),
            "Long",
            null,
            null,
            false));
    List<EmittedChangeEvent> events =
        aggregator.addRecord(
            new NeptuneStreamRecord(
                2L,
                3L,
                ts,
                "REMOVE",
                "v-existing",
                "vp",
                "role",
                TextNode.valueOf("Engineer"),
                "String",
                null,
                null,
                true));

    assertEquals(1, events.size());
    JsonNode updateEvent = mapper.readTree(events.get(0).getJsonPayload());
    assertEquals("Person", updateEvent.get(Constants.EVENT_TABLE_NAME_KEY).asText());
    assertEquals(Constants.UPDATE_EVENT, updateEvent.get(Constants.EVENT_CHANGE_TYPE_KEY).asText());
    assertEquals("v-existing", updateEvent.get("neptune_id").asText());
    assertEquals("Alice", updateEvent.get("name").asText());
    assertEquals(32L, updateEvent.get("age").asLong());
    assertTrue(updateEvent.has("role"));
    assertTrue(updateEvent.get("role").isNull());
  }

  @Test
  public void testDetachDeleteOrdersEdgeDeleteBeforeVertexDelete() throws Exception {
    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    NeptuneStreamEventAggregator aggregator =
        new NeptuneStreamEventAggregator(mockClient, "test-neptune");
    long ts = 1796655400000L;

    aggregator.addRecord(
        new NeptuneStreamRecord(
            3L,
            1L,
            ts,
            "REMOVE",
            "v-1",
            "vl",
            "label",
            TextNode.valueOf("Person"),
            "String",
            null,
            null,
            false));
    List<EmittedChangeEvent> events =
        aggregator.addRecord(
            new NeptuneStreamRecord(
                3L,
                2L,
                ts,
                "REMOVE",
                "e-1",
                "e",
                "label",
                TextNode.valueOf("WORKS_AT"),
                "String",
                "v-1",
                "c-1",
                true));

    assertEquals(2, events.size());
    JsonNode first = mapper.readTree(events.get(0).getJsonPayload());
    JsonNode second = mapper.readTree(events.get(1).getJsonPayload());

    assertEquals("WORKS_AT", first.get(Constants.EVENT_TABLE_NAME_KEY).asText());
    assertEquals(Constants.DELETE_EVENT, first.get(Constants.EVENT_CHANGE_TYPE_KEY).asText());
    assertEquals("e-1", first.get("neptune_id").asText());

    assertEquals("Person", second.get(Constants.EVENT_TABLE_NAME_KEY).asText());
    assertEquals(Constants.DELETE_EVENT, second.get(Constants.EVENT_CHANGE_TYPE_KEY).asText());
    assertEquals("v-1", second.get("neptune_id").asText());
  }

  @Test
  public void testMultiValuedPropertySerializesAsJsonArrayString() throws Exception {
    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    NeptuneStreamEventAggregator aggregator =
        new NeptuneStreamEventAggregator(mockClient, "test-neptune");
    long ts = 1796655500000L;

    aggregator.addRecord(
        new NeptuneStreamRecord(
            4L,
            1L,
            ts,
            "ADD",
            "v-mv",
            "vl",
            "label",
            TextNode.valueOf("Person"),
            "String",
            null,
            null,
            false));
    aggregator.addRecord(
        new NeptuneStreamRecord(
            4L,
            2L,
            ts,
            "ADD",
            "v-mv",
            "vp",
            "tags",
            TextNode.valueOf("graph"),
            "String",
            null,
            null,
            false));
    List<EmittedChangeEvent> events =
        aggregator.addRecord(
            new NeptuneStreamRecord(
                4L,
                3L,
                ts,
                "ADD",
                "v-mv",
                "vp",
                "tags",
                TextNode.valueOf("cloud"),
                "String",
                null,
                null,
                true));

    assertEquals(1, events.size());
    JsonNode ev = mapper.readTree(events.get(0).getJsonPayload());
    assertEquals("[\"graph\",\"cloud\"]", ev.get("tags").asText());
  }
}
