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
package com.google.cloud.teleport.v2.templates;

import com.google.cloud.teleport.v2.coders.FailsafeElementCoder;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import java.util.Arrays;
import java.util.stream.Collectors;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.bson.Document;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link DataStreamToMongoDB}. */
@RunWith(JUnit4.class)
public class DataStreamToMongoDBTest {

  private static final String VALID_JSON =
      "{\"id\": 1, \"name\": \"A\", \"_metadata_table\": \"users\", \"_metadata_deleted\": false}";
  private static final String TRUNCATED_JSON = "{\"id\": 2, \"name\": \"B\"";
  private static final String INVALID_OBJECT_ID_JSON = "{\"id\": {\"$oid\": \"not-an-objectid\"}}";

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private PCollection<Document> toDocuments(String... payloads) {
    Create.Values<FailsafeElement<String, String>> input =
        Create.of(
                Arrays.stream(payloads)
                    .map(p -> FailsafeElement.of(p, p))
                    .collect(Collectors.toList()))
            .withCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
    return pipeline.apply(input).apply(ParDo.of(new DataStreamToMongoDB.JsonToDocumentFn()));
  }

  @Test
  public void testUnparseableRecordIsSkippedAndValidRecordsAreOutput() {
    PAssert.that(toDocuments(TRUNCATED_JSON, INVALID_OBJECT_ID_JSON, VALID_JSON))
        .containsInAnyOrder(new Document("id", 1).append("name", "A"));
    pipeline.run();
  }

  /** Regression guard: a valid record becomes the same document, without metadata fields. */
  @Test
  public void testValidRecordIsConvertedWithoutMetadataFields() {
    PAssert.that(toDocuments(VALID_JSON))
        .containsInAnyOrder(new Document("id", 1).append("name", "A"));
    pipeline.run();
  }
}
