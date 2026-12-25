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
package com.google.cloud.teleport.v2.cdc.dlq;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.services.storage.model.StorageObject;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.beam.sdk.extensions.gcp.options.GcsOptions;
import org.apache.beam.sdk.extensions.gcp.util.GcsUtil;
import org.apache.beam.sdk.extensions.gcp.util.GcsUtil.StorageObjectOrIOException;
import org.apache.beam.sdk.extensions.gcp.util.gcsfs.GcsPath;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.mockito.ArgumentCaptor;

/**
 * Tests for {@link PubSubNotifiedDlqIO}.
 *
 * <p>The DoFn is invoked directly so that GCS lookups go to a mock {@link GcsUtil} registered with
 * {@link FileSystems}; a pipeline runner would replace it with a real client.
 */
@RunWith(Enclosed.class)
public class PubSubNotifiedDlqIOTest {

  private static final String DLQ_BUCKET = "dlq-bucket";
  // No trailing slash: PubSubNotifiedDlqIO appends it.
  private static final String RETRY_DIRECTORY = "gs://dlq-bucket/dlq/retry";
  private static final String RETRY_OBJECT = "dlq/retry/2026/12/01/10/00/file.json";

  /**
   * Registers a mock GcsUtil, on which every looked-up object exists, and restores the defaults
   * afterwards.
   */
  public abstract static class MockGcsTestBase {
    GcsUtil gcsUtil;
    DoFn<PubsubMessage, Metadata>.ProcessContext context;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws IOException {
      gcsUtil = mock(GcsUtil.class);
      when(gcsUtil.getObjects(any()))
          .thenAnswer(
              invocation ->
                  ((List<GcsPath>) invocation.getArgument(0))
                      .stream()
                          .map(
                              path ->
                                  StorageObjectOrIOException.create(
                                      new StorageObject()
                                          .setBucket(path.getBucket())
                                          .setName(path.getObject())))
                          .collect(Collectors.toList()));
      GcsOptions options = PipelineOptionsFactory.as(GcsOptions.class);
      options.setGcsUtil(gcsUtil);
      FileSystems.setDefaultPipelineOptions(options);
      context = mock(DoFn.ProcessContext.class);
    }

    @After
    public void tearDown() {
      FileSystems.setDefaultPipelineOptions(PipelineOptionsFactory.create());
    }

    void process(Map<String, String> attributes) throws Exception {
      when(context.element()).thenReturn(new PubsubMessage(new byte[0], attributes));
      new PubSubNotifiedDlqIO(
              "projects/p/subscriptions/s", RETRY_DIRECTORY, Arrays.asList("/severe/", ".temp"))
          .new ExtractGcsFileForRetry()
          .process(context);
    }
  }

  private static Map<String, String> notification(
      String eventType, String bucketId, String objectId) {
    return ImmutableMap.of("eventType", eventType, "bucketId", bucketId, "objectId", objectId);
  }

  /** Notifications that must be skipped without output and without any GCS lookup. */
  @RunWith(Parameterized.class)
  public static class SkippedNotificationTest extends MockGcsTestBase {

    @Parameter(0)
    public String description;

    @Parameter(1)
    public Map<String, String> attributes;

    @Parameters(name = "{0}")
    public static Collection<Object[]> data() {
      return Arrays.asList(
          new Object[][] {
            {"missingEventType", ImmutableMap.of("bucketId", DLQ_BUCKET, "objectId", RETRY_OBJECT)},
            {
              "missingObjectId",
              ImmutableMap.of("eventType", "OBJECT_FINALIZE", "bucketId", DLQ_BUCKET)
            },
            {"otherBucket", notification("OBJECT_FINALIZE", "other-bucket", RETRY_OBJECT)},
            {
              "severeDirectory",
              notification("OBJECT_FINALIZE", DLQ_BUCKET, "dlq/severe/2026/12/01/file.json")
            },
            {
              "siblingOfRetryDirectory",
              notification("OBJECT_FINALIZE", DLQ_BUCKET, "dlq/retry_old/file.json")
            },
            // Regression guards: skipped before this change as well.
            {
              "regressionGuardNonFinalizeEvent",
              notification("OBJECT_DELETE", DLQ_BUCKET, RETRY_OBJECT)
            },
            {
              "regressionGuardDirectoryPlaceholder",
              notification("OBJECT_FINALIZE", DLQ_BUCKET, "dlq/retry/2026/")
            }
          });
    }

    @Test
    public void skipsNotificationWithoutGcsLookup() throws Exception {
      process(attributes);

      verify(context, never()).output(any());
      verifyNoInteractions(gcsUtil);
    }
  }

  /** Regression guard: files under the retry directory are still looked up and emitted. */
  @RunWith(JUnit4.class)
  public static class RetryFileTest extends MockGcsTestBase {

    @Test
    public void regressionGuardEmitsFileUnderRetryDirectory() throws Exception {
      process(notification("OBJECT_FINALIZE", DLQ_BUCKET, RETRY_OBJECT));

      ArgumentCaptor<Metadata> emitted = ArgumentCaptor.forClass(Metadata.class);
      verify(context).output(emitted.capture());
      assertThat(emitted.getValue().resourceId().toString())
          .isEqualTo("gs://" + DLQ_BUCKET + "/" + RETRY_OBJECT);
    }
  }
}
