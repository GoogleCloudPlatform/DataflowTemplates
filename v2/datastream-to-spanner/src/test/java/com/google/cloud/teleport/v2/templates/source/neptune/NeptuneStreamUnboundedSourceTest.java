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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamBatch;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamRecord;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import java.util.Arrays;
import java.util.Collections;
import org.apache.beam.sdk.io.UnboundedSource.UnboundedReader;
import org.junit.Test;

/** Unit tests for {@link NeptuneStreamUnboundedSource}. */
public final class NeptuneStreamUnboundedSourceTest {

  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  public void testReaderPollsEmitsAndCheckpoints() throws Exception {
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    config.setEndpoint("test.neptune.amazonaws.com");
    config.setBatchLimit(50);
    config.setPollIntervalMs(100L);

    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    long ts = 1796655221690L;
    NeptuneStreamBatch batch =
        new NeptuneStreamBatch(
            1L,
            2L,
            ts,
            Arrays.asList(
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
                    false),
                new NeptuneStreamRecord(
                    1L,
                    2L,
                    ts,
                    "ADD",
                    "v-1",
                    "vp",
                    "name",
                    TextNode.valueOf("Alice"),
                    "String",
                    null,
                    null,
                    true)));

    when(mockClient.getPropertyGraphStream("TRIM_HORIZON", null, null, 50)).thenReturn(batch);
    when(mockClient.getPropertyGraphStream("AFTER_SEQUENCE_NUMBER", 1L, 2L, 50))
        .thenReturn(NeptuneStreamBatch.empty());

    NeptuneStreamUnboundedSource source = new NeptuneStreamUnboundedSource(config, mockClient);
    assertEquals(1, source.split(4, null).size());

    UnboundedReader<FailsafeElement<String, String>> reader = source.createReader(null, null);
    assertTrue(reader.start());
    FailsafeElement<String, String> elem = reader.getCurrent();
    JsonNode json = mapper.readTree(elem.getOriginalPayload());
    assertEquals("Person", json.get("_metadata_table").asText());
    assertEquals("Alice", json.get("name").asText());

    NeptuneStreamCheckpointMark cp = (NeptuneStreamCheckpointMark) reader.getCheckpointMark();
    assertTrue(cp.hasPosition());
    assertEquals(Long.valueOf(1L), cp.getLastCommitNum());
    assertEquals(Long.valueOf(2L), cp.getLastOpNum());

    assertFalse(reader.advance());
    reader.close();
  }

  @Test
  public void testReaderResumesFromCheckpoint() throws Exception {
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    config.setEndpoint("test.neptune.amazonaws.com");
    config.setBatchLimit(100);

    NeptuneStreamsClient mockClient = mock(NeptuneStreamsClient.class);
    long ts = 1796655300000L;
    NeptuneStreamBatch nextBatch =
        new NeptuneStreamBatch(
            2L,
            1L,
            ts,
            Collections.singletonList(
                new NeptuneStreamRecord(
                    2L,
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
                    true)));

    when(mockClient.getPropertyGraphStream("AFTER_SEQUENCE_NUMBER", 1L, 7L, 100))
        .thenReturn(nextBatch);

    NeptuneStreamUnboundedSource source = new NeptuneStreamUnboundedSource(config, mockClient);
    NeptuneStreamCheckpointMark checkpoint = new NeptuneStreamCheckpointMark(1L, 7L, true);
    UnboundedReader<FailsafeElement<String, String>> reader = source.createReader(null, checkpoint);

    assertTrue(reader.start());
    verify(mockClient).getPropertyGraphStream("AFTER_SEQUENCE_NUMBER", 1L, 7L, 100);
    JsonNode json = mapper.readTree(reader.getCurrent().getOriginalPayload());
    assertEquals("DELETE", json.get("_metadata_change_type").asText());
    reader.close();
  }
}
