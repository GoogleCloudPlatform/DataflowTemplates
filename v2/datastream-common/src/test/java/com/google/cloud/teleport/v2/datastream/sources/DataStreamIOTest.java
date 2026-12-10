/*
 * Copyright (C) 2018 Google LLC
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
package com.google.cloud.teleport.v2.datastream.sources;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests for the scalable Datastream FileIO.
 *
 * <p>Tests that require GCS access have been marked to Ignore, but should be run when developing
 * locally.
 */
@RunWith(JUnit4.class)
public class DataStreamIOTest {
  private static final Logger LOG = LoggerFactory.getLogger(DataStreamIOTest.class);
  public static final String BUCKET = "gs://ds-fileio-tests/";
  public static final String ROOT_PATH_WITH_DIRECTORIES = "path-with-directories/";
  public static final String ROOT_PATH_WITH_FILES = "path-with-files/";
  @Rule public final transient TestPipeline testPipeline = TestPipeline.create();

  @Ignore
  @Test
  public void testFullContinuous() {
    Pipeline pipeline = Pipeline.create();
    DataStreamIO dsIo = new DataStreamIO(null, BUCKET, "avro", null, null);
    pipeline.apply(dsIo);
    PAssert.that(dsIo.directories)
        .containsInAnyOrder(
            "gs://ds-fileio-tests/path-with-files/HR_JOBS/2020/07/14/11/03/",
            "gs://ds-fileio-tests/path-with-files/HR_JOBS/2020/07/14/12/16/");
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testExtractGcsFileIgnoresMessageWithNullAttributes() {
    PubsubMessage message = new PubsubMessage(new byte[0], Collections.emptyMap());
    PCollection<Metadata> results =
        testPipeline
            .apply(Create.of(message))
            .apply(ParDo.of(new DataStreamIO.ExtractGcsFile(null)));
    PAssert.that(results).empty();
    testPipeline.run();
  }

  @Test
  public void testExtractGcsFileIgnoresMessageWithMissingObjectId() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("eventType", "OBJECT_FINALIZE");
    attributes.put("bucketId", "my-bucket");
    PubsubMessage message = new PubsubMessage(new byte[0], attributes);
    PCollection<Metadata> results =
        testPipeline
            .apply(Create.of(message))
            .apply(ParDo.of(new DataStreamIO.ExtractGcsFile(null)));
    PAssert.that(results).empty();
    testPipeline.run();
  }

  @Test
  public void testExtractGcsFileIgnoresNonFinalizeEvents() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("eventType", "OBJECT_DELETE");
    attributes.put("bucketId", "my-bucket");
    attributes.put("objectId", "some/path/file.avro");
    PubsubMessage message = new PubsubMessage(new byte[0], attributes);
    PCollection<Metadata> results =
        testPipeline
            .apply(Create.of(message))
            .apply(ParDo.of(new DataStreamIO.ExtractGcsFile(null)));
    PAssert.that(results).empty();
    testPipeline.run();
  }

  private static PubsubMessage finalizeMessage(String bucketId, String objectId) {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("eventType", "OBJECT_FINALIZE");
    attributes.put("bucketId", bucketId);
    attributes.put("objectId", objectId);
    return new PubsubMessage(new byte[0], attributes);
  }

  @Test
  public void testExtractGcsFileIgnoresFilesOutsideInputFilePattern() {
    List<PubsubMessage> messages =
        Arrays.asList(
            finalizeMessage("my-bucket", "other/report.avro"),
            finalizeMessage("my-bucket", "stream10/table/file.avro"),
            finalizeMessage("other-bucket", "stream1/table/file.avro"));
    PCollection<Metadata> results =
        testPipeline
            .apply(Create.of(messages))
            .apply(ParDo.of(new DataStreamIO.ExtractGcsFile("gs://my-bucket/stream1")));
    PAssert.that(results).empty();
    testPipeline.run();
  }

  @Test
  public void testWithoutNotificationPathCheckAcceptsAllFiles() {
    DataStreamIO dataStreamIO =
        new DataStreamIO(null, "gs://my-bucket/stream1/", "avro", "my-subscription", null);
    assertEquals("gs://my-bucket/stream1/", dataStreamIO.notificationPathPattern());
    assertNull(dataStreamIO.withoutNotificationPathCheck().notificationPathPattern());
  }

  /** Covers supported inputFilePattern forms. */
  @Test
  public void testLiteralDirectoryPrefix() {
    String[][] cases = {
      {"gs://my-bucket/stream1/", "gs://my-bucket/stream1/"},
      {"gs://my-bucket/stream1", "gs://my-bucket/stream1/"},
      {"gs://my-bucket", "gs://my-bucket/"},
      {"gs://my-bucket/stream1/**", "gs://my-bucket/stream1/"},
      {"gs://my-bucket/stream1/*.avro", "gs://my-bucket/stream1/"},
      {"gs://my-bucket/stream?/", "gs://my-bucket/"},
      {"gs://my-bucket/stream[12]/", "gs://my-bucket/"},
      {"gs://my-bucket/{a,b}/", "gs://my-bucket/"},
    };
    for (String[] c : cases) {
      assertEquals(c[0], c[1], DataStreamIO.ExtractGcsFile.literalDirectoryPrefix(c[0]));
    }
  }
}
