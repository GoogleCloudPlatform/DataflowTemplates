/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.it.gcp.dataflow;

import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.LEGACY_RUNNER;
import static org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.PARAM_JOB_ID;
import static org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.PARAM_JOB_TYPE;
import static org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.PARAM_RUNNER;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.services.dataflow.Dataflow;
import com.google.api.services.dataflow.Dataflow.Projects.Locations;
import com.google.api.services.dataflow.Dataflow.Projects.Locations.FlexTemplates;
import com.google.api.services.dataflow.Dataflow.Projects.Locations.FlexTemplates.Launch;
import com.google.api.services.dataflow.Dataflow.Projects.Locations.Jobs.Get;
import com.google.api.services.dataflow.model.Environment;
import com.google.api.services.dataflow.model.FlexTemplateRuntimeEnvironment;
import com.google.api.services.dataflow.model.Job;
import com.google.api.services.dataflow.model.JobMessage;
import com.google.api.services.dataflow.model.JobMetadata;
import com.google.api.services.dataflow.model.LaunchFlexTemplateParameter;
import com.google.api.services.dataflow.model.LaunchFlexTemplateRequest;
import com.google.api.services.dataflow.model.LaunchFlexTemplateResponse;
import com.google.api.services.dataflow.model.ListJobMessagesResponse;
import com.google.api.services.dataflow.model.SdkVersion;
import com.google.auth.Credentials;
import com.google.common.collect.ImmutableMap;
import dev.failsafe.FailsafeException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Collectors;
import org.apache.beam.it.common.PipelineLauncher.JobState;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.JobFailedBeforeLaunchException;
import org.apache.beam.it.gcp.dataflow.AbstractPipelineLauncher.LauncherVmStockoutException;
import org.apache.beam.sdk.util.ReleaseInfo;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

/** Unit test for {@link FlexTemplateClient}. */
@RunWith(JUnit4.class)
public final class FlexTemplateClientTest {
  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock(answer = Answers.RETURNS_DEEP_STUBS)
  private Dataflow client;

  private static final String PROJECT = "test-project";
  private static final String REGION = "us-east1";
  private static final String JOB_ID = "test-job-id";
  private static final String JOB_NAME = "test-job";
  private static final String SPEC_PATH = "gs://test-bucket/test-dir/test-spec.json";

  private static final String FAILED_JOB_ID = "failed-job-id";
  // Error messages of real failed jobs, as returned by the Dataflow messages API, with the project
  // and service account replaced.
  private static final String LAUNCHER_STOCKOUT_MESSAGE =
      "Failed to start the launcher VM, launcher-2026111011234416670086038381075998, because the"
          + " zone has insufficient resources to create the requested machine type. To resolve,"
          + " specify a different launcher machine type. For more details, see"
          + " https://docs.cloud.google.com/dataflow/docs/guides/troubleshoot-templates#launcher-resource-exhaustion.\n"
          + "Details: Unknown error in operation"
          + " 'operation-1794339356075-65ff12fece49a-a2b7613f-1305c800':"
          + " [ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS] 'The zone"
          + " 'projects/test-project/zones/us-central1-c' does not have enough resources available"
          + " to fulfill the request.  '(resource type:compute)'.'.";
  private static final String LAUNCHER_TIMEOUT_MESSAGE =
      "Timeout in polling result file:"
          + " gs://dataflow-staging-us-central1-123/staging/template_launches/2026-11-10_11_23_44-16670086038381075998/operation_result.\n"
          + "Service account: 123-compute@developer.gserviceaccount.com\n"
          + "Image URL: gcr.io/test-project/source-db-to-spanner:2026-11-10-17-47-b2f723_IT\n"
          + "Troubleshooting guide at"
          + " https://cloud.google.com/dataflow/docs/guides/troubleshoot-templates#timeout-polling";
  // Reported just before the stockout message when the launcher VM never ran.
  private static final String RESULT_FILE_MISSING_MESSAGE =
      "Failed to read the result file :"
          + " gs://dataflow-staging-us-central1-123/staging/template_launches/2026-11-01_03_06_43-10879896467983619134/operation_result."
          + " Please check the troubleshooting guide at"
          + " https://cloud.google.com/dataflow/docs/guides/troubleshoot-templates#result-file.";

  private static final String PARAM_KEY = "key";
  private static final String PARAM_VALUE = "value";

  @Captor private ArgumentCaptor<String> projectCaptor;
  @Captor private ArgumentCaptor<String> regionCaptor;
  @Captor private ArgumentCaptor<String> jobIdCaptor;
  @Captor private ArgumentCaptor<LaunchFlexTemplateRequest> requestCaptor;

  @Test
  public void testCreateWithCredentials() {
    Credentials credentials = mock(Credentials.class);
    FlexTemplateClient.builder(credentials).build();
    // Lack of exception is all we really can test
  }

  @Test
  public void testLaunchNewJob() throws IOException {
    // Arrange
    Launch launch = mock(Launch.class);
    Get get = mock(Get.class);
    Job launchJob = new Job().setId(JOB_ID);
    Job getJob =
        new Job()
            .setId(JOB_ID)
            .setProjectId(PROJECT)
            .setLocation(REGION)
            .setCurrentState(JobState.RUNNING.toString())
            .setCreateTime("")
            .setJobMetadata(
                new JobMetadata()
                    .setSdkVersion(
                        new SdkVersion()
                            .setVersionDisplayName("Apache Beam Java")
                            .setVersion("2.42.0")))
            .setType("JOB_TYPE_BATCH")
            .setEnvironment(new Environment().setExperiments(Collections.singletonList("")));

    LaunchFlexTemplateResponse response = new LaunchFlexTemplateResponse().setJob(launchJob);

    LaunchConfig options =
        LaunchConfig.builderWithName(JOB_NAME, SPEC_PATH)
            .addParameter(PARAM_KEY, PARAM_VALUE)
            .build();

    when(getFlexTemplates(client).launch(any(), any(), any())).thenReturn(launch);
    when(getLocationJobs(client).get(any(), any(), any()).setView(any())).thenReturn(get);
    when(launch.execute())
        .thenThrow(new SocketTimeoutException("Read timed out"))
        .thenReturn(response);
    when(get.execute()).thenReturn(getJob);

    // Act
    LaunchInfo actual =
        FlexTemplateClient.withDataflowClient(client).launch(PROJECT, REGION, options);

    // Assert
    LaunchFlexTemplateRequest expectedRequest =
        new LaunchFlexTemplateRequest()
            .setLaunchParameter(
                new LaunchFlexTemplateParameter()
                    .setJobName(JOB_NAME)
                    .setContainerSpecGcsPath(SPEC_PATH)
                    .setParameters(ImmutableMap.of(PARAM_KEY, PARAM_VALUE))
                    .setEnvironment(
                        new FlexTemplateRuntimeEnvironment()
                            .setAdditionalPipelineOptions(
                                Collections.singletonList(
                                    "updateCompatibilityVersion="
                                        + ReleaseInfo.getReleaseInfo().getVersion()))));
    verify(getFlexTemplates(client), times(2))
        .launch(projectCaptor.capture(), regionCaptor.capture(), requestCaptor.capture());
    assertThat(projectCaptor.getValue()).isEqualTo(PROJECT);
    assertThat(regionCaptor.getValue()).isEqualTo(REGION);
    assertThat(requestCaptor.getValue()).isEqualTo(expectedRequest);

    verify(getLocationJobs(client), times(3))
        .get(projectCaptor.capture(), regionCaptor.capture(), jobIdCaptor.capture());
    assertThat(projectCaptor.getValue()).isEqualTo(PROJECT);
    assertThat(regionCaptor.getValue()).isEqualTo(REGION);
    assertThat(jobIdCaptor.getValue()).isEqualTo(JOB_ID);

    LaunchInfo expected =
        LaunchInfo.builder()
            .setJobId(JOB_ID)
            .setProjectId(PROJECT)
            .setRegion(REGION)
            .setState(JobState.RUNNING)
            .setCreateTime("")
            .setSdk("Apache Beam Java")
            .setVersion("2.42.0")
            .setJobType("JOB_TYPE_BATCH")
            .setRunner(LEGACY_RUNNER)
            .setParameters(
                ImmutableMap.<String, String>builder()
                    .put(PARAM_KEY, PARAM_VALUE)
                    .put(PARAM_JOB_ID, JOB_ID)
                    .put(PARAM_RUNNER, LEGACY_RUNNER)
                    .put(PARAM_JOB_TYPE, "JOB_TYPE_BATCH")
                    .build())
            .build();
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void testLaunchNewJobThrowsException() throws IOException {
    when(getFlexTemplates(client).launch(any(), any(), any())).thenThrow(new IOException());
    assertThrows(
        FailsafeException.class,
        () ->
            FlexTemplateClient.withDataflowClient(client)
                .launch(PROJECT, REGION, LaunchConfig.builder(JOB_NAME, SPEC_PATH).build()));
  }

  @Test
  public void testLaunchRetriesWhenLauncherVmHitsStockout() throws IOException {
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockJobState(JOB_ID, JobState.RUNNING);
    mockErrorMessages(RESULT_FILE_MISSING_MESSAGE, LAUNCHER_STOCKOUT_MESSAGE);

    LaunchInfo actual = newClientWithRetries(3).launch(PROJECT, REGION, launchConfig());

    verify(launch, times(2)).execute();
    assertThat(actual.jobId()).isEqualTo(JOB_ID);
    assertThat(actual.state()).isEqualTo(JobState.RUNNING);
  }

  @Test
  public void testLaunchDoesNotRetryOtherLaunchFailures() throws IOException {
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockErrorMessages("Template launch failed. See console logs.");

    assertThrows(
        JobFailedBeforeLaunchException.class,
        () -> newClientWithRetries(3).launch(PROJECT, REGION, launchConfig()));

    verify(launch, times(1)).execute();
  }

  @Test
  public void testLaunchDoesNotRetryWhenFailedJobHasNoMessages() throws IOException {
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    when(getLocationJobs(client)
            .messages()
            .list(any(), any(), any())
            .setMinimumImportance(any())
            .execute())
        .thenReturn(new ListJobMessagesResponse());

    assertThrows(
        JobFailedBeforeLaunchException.class,
        () -> newClientWithRetries(3).launch(PROJECT, REGION, launchConfig()));

    verify(launch, times(1)).execute();
  }

  @Test
  public void testLaunchDoesNotRetryStockoutAfterLauncherTimedOut() throws IOException {
    // The launcher VM ran and timed out; the stockout was on a later launcher VM request.
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockErrorMessages(LAUNCHER_TIMEOUT_MESSAGE, LAUNCHER_STOCKOUT_MESSAGE);

    assertThrows(
        JobFailedBeforeLaunchException.class,
        () -> newClientWithRetries(3).launch(PROJECT, REGION, launchConfig()));

    verify(launch, times(1)).execute();
  }

  @Test
  public void testLaunchDoesNotRetryWhenMessagesCannotBeRead() throws IOException {
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    when(getLocationJobs(client)
            .messages()
            .list(any(), any(), any())
            .setMinimumImportance(any())
            .execute())
        .thenThrow(new IllegalStateException("cannot list messages"));

    assertThrows(
        JobFailedBeforeLaunchException.class,
        () -> newClientWithRetries(3).launch(PROJECT, REGION, launchConfig()));

    verify(launch, times(1)).execute();
  }

  @Test
  public void testLaunchStopsAfterMaxStockoutRetries() throws IOException {
    Launch launch =
        mockLaunchReturning(FAILED_JOB_ID, FAILED_JOB_ID, FAILED_JOB_ID, FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockErrorMessages(LAUNCHER_STOCKOUT_MESSAGE);

    LauncherVmStockoutException thrown =
        assertThrows(
            LauncherVmStockoutException.class,
            () -> newClientWithRetries(3).launch(PROJECT, REGION, launchConfig()));

    // The first launch plus 3 retries.
    verify(launch, times(4)).execute();
    assertThat(thrown).hasMessageThat().contains("The job failed before launch!");
    assertThat(thrown).hasMessageThat().contains("all 4 launch attempts");
  }

  @Test
  public void testDefaultIsThreeStockoutRetries() throws IOException {
    Launch launch =
        mockLaunchReturning(FAILED_JOB_ID, FAILED_JOB_ID, FAILED_JOB_ID, FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockErrorMessages(LAUNCHER_STOCKOUT_MESSAGE);
    FlexTemplateClient flexClient = FlexTemplateClient.withDataflowClient(client);
    flexClient.withLauncherStockoutRetry(
        flexClient.launcherStockoutRetries(), Duration.ZERO, Duration.ZERO);

    assertThrows(
        LauncherVmStockoutException.class,
        () -> flexClient.launch(PROJECT, REGION, launchConfig()));

    verify(launch, times(4)).execute();
  }

  @Test
  public void testLaunchDoesNotRetryStockoutWhenRetriesAreDisabled() throws IOException {
    Launch launch = mockLaunchReturning(FAILED_JOB_ID, JOB_ID);
    mockJobState(FAILED_JOB_ID, JobState.FAILED);
    mockErrorMessages(LAUNCHER_STOCKOUT_MESSAGE);

    JobFailedBeforeLaunchException thrown =
        assertThrows(
            JobFailedBeforeLaunchException.class,
            () -> newClientWithRetries(0).launch(PROJECT, REGION, launchConfig()));

    // Left to the caller's own re-run, so it is not marked as an exhausted stockout.
    assertThat(thrown).isNotInstanceOf(LauncherVmStockoutException.class);

    verify(launch, times(1)).execute();
  }

  private FlexTemplateClient newClientWithRetries(int retries) {
    return FlexTemplateClient.withDataflowClient(client)
        .withLauncherStockoutRetry(retries, Duration.ZERO, Duration.ZERO);
  }

  private static LaunchConfig launchConfig() {
    return LaunchConfig.builderWithName(JOB_NAME, SPEC_PATH).build();
  }

  /** Makes each launch request return a job with the next of the given IDs. */
  private Launch mockLaunchReturning(String firstJobId, String... nextJobIds) throws IOException {
    Launch launch = mock(Launch.class);
    when(getFlexTemplates(client).launch(any(), any(), any())).thenReturn(launch);
    LaunchFlexTemplateResponse[] nextResponses =
        Arrays.stream(nextJobIds)
            .map(jobId -> new LaunchFlexTemplateResponse().setJob(new Job().setId(jobId)))
            .toArray(LaunchFlexTemplateResponse[]::new);
    when(launch.execute())
        .thenReturn(
            new LaunchFlexTemplateResponse().setJob(new Job().setId(firstJobId)), nextResponses);
    return launch;
  }

  private void mockJobState(String jobId, JobState state) throws IOException {
    Get get = mock(Get.class);
    when(getLocationJobs(client).get(any(), any(), eq(jobId)).setView(any())).thenReturn(get);
    when(get.execute())
        .thenReturn(
            new Job()
                .setId(jobId)
                .setProjectId(PROJECT)
                .setLocation(REGION)
                .setCurrentState(state.toString())
                .setCreateTime("")
                .setJobMetadata(
                    new JobMetadata()
                        .setSdkVersion(
                            new SdkVersion()
                                .setVersionDisplayName("Apache Beam Java")
                                .setVersion("2.42.0")))
                .setType("JOB_TYPE_BATCH")
                .setEnvironment(new Environment().setExperiments(Collections.singletonList(""))));
  }

  private void mockErrorMessages(String... messageTexts) throws IOException {
    when(getLocationJobs(client)
            .messages()
            .list(any(), any(), any())
            .setMinimumImportance(any())
            .execute())
        .thenReturn(
            new ListJobMessagesResponse()
                .setJobMessages(
                    Arrays.stream(messageTexts)
                        .map(text -> new JobMessage().setMessageText(text))
                        .collect(Collectors.toList())));
  }

  private static Locations.Jobs getLocationJobs(Dataflow client) {
    return client.projects().locations().jobs();
  }

  private static FlexTemplates getFlexTemplates(Dataflow client) {
    return client.projects().locations().flexTemplates();
  }
}
