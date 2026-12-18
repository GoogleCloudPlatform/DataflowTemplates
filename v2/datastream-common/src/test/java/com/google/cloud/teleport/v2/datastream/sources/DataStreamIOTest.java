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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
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
  @Rule public final transient TemporaryFolder tempFolder = new TemporaryFolder();

  // One Datastream JSON record (SQL Server) with sort_keys.
  private static final String SQLSERVER_JSON_RECORD =
      "{\"uuid\":\"00c32134-f50e-4460-a6c0-399900010014\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"dbo_EMPLOYEES\","
          + "\"read_method\":\"sqlserver-cdc\","
          + "\"stream_name\":\"projects/test-project/locations/us-central1/streams/test-stream\","
          + "\"schema_key\":\"abc123\","
          + "\"sort_keys\":[1640410924408,46,2944,2,1],"
          + "\"source_metadata\":{\"schema\":\"dbo\",\"table\":\"EMPLOYEES\","
          + "\"database\":\"mydb\",\"lsn\":\"0000002E00000B800002\",\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\",\"primary_keys\":[\"EMPLOYEE_ID\"]},"
          + "\"payload\":{\"EMPLOYEE_ID\":1}}";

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
        testPipeline.apply(Create.of(message)).apply(ParDo.of(new DataStreamIO.ExtractGcsFile()));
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
        testPipeline.apply(Create.of(message)).apply(ParDo.of(new DataStreamIO.ExtractGcsFile()));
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
        testPipeline.apply(Create.of(message)).apply(ParDo.of(new DataStreamIO.ExtractGcsFile()));
    PAssert.that(results).empty();
    testPipeline.run();
  }

  @Test
  public void testSortKeysJsonFilesWithFlag() throws Exception {
    PAssert.that(readSortKeys(jsonFile(), "json", /* withSortKeys= */ true))
        .containsInAnyOrder("[1640410924408,46,2944,2,1]");
    testPipeline.run();
  }

  @Test
  public void testSortKeysJsonFilesWithoutFlag() throws Exception {
    PAssert.that(readSortKeys(jsonFile(), "json", /* withSortKeys= */ false))
        .containsInAnyOrder("absent");
    testPipeline.run();
  }

  @Test
  public void testSortKeysAvroFilesWithFlag() throws Exception {
    PAssert.that(readSortKeys(avroFile(), "avro", /* withSortKeys= */ true))
        .containsInAnyOrder("[1795996800,46,2944,2,1]");
    testPipeline.run();
  }

  @Test
  public void testSortKeysAvroFilesWithoutFlag() throws Exception {
    PAssert.that(readSortKeys(avroFile(), "avro", /* withSortKeys= */ false))
        .containsInAnyOrder("absent");
    testPipeline.run();
  }

  /** Reads the files with DataStreamIO and returns each record's _metadata_sort_keys as JSON. */
  private PCollection<String> readSortKeys(
      String filePattern, String fileType, boolean withSortKeys) {
    DataStreamIO dataStreamIO =
        new DataStreamIO("my-stream", filePattern, fileType, null, null)
            .withDatastreamSourceType("sqlserver")
            .withoutDatastreamRecordsReshuffle();
    if (withSortKeys) {
      dataStreamIO.withSortKeys();
    }
    PCollection<FileIO.ReadableFile> files =
        testPipeline
            .apply("Match", FileIO.match().filepattern(filePattern))
            .apply("ReadMatches", FileIO.readMatches());
    return dataStreamIO
        .expandDataStreamJsonStrings(files)
        .apply(
            "ExtractSortKeys",
            MapElements.into(TypeDescriptors.strings())
                .via(
                    (FailsafeElement<String, String> element) -> {
                      try {
                        JsonNode sortKeys =
                            new ObjectMapper()
                                .readTree(element.getPayload())
                                .get("_metadata_sort_keys");
                        return sortKeys == null ? "absent" : sortKeys.toString();
                      } catch (Exception e) {
                        throw new RuntimeException(e);
                      }
                    }));
  }

  private String jsonFile() throws Exception {
    File file = tempFolder.newFile("sqlserver.jsonl");
    Files.write(file.toPath(), SQLSERVER_JSON_RECORD.getBytes(StandardCharsets.UTF_8));
    return file.getAbsolutePath();
  }

  private String avroFile() throws Exception {
    return new File(
            getClass()
                .getClassLoader()
                .getResource("FormatDatastreamRecordToJsonTest/sqlserver_cdc_sort_keys.avro")
                .toURI())
        .getAbsolutePath();
  }
}
