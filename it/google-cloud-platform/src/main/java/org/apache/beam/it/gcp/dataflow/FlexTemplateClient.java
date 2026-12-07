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

import static org.apache.beam.it.common.logging.LogStrings.formatForLogging;
import static org.apache.beam.it.common.utils.RetryUtil.clientRetryPolicy;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkState;

import com.google.api.client.googleapis.util.Utils;
import com.google.api.services.dataflow.Dataflow;
import com.google.api.services.dataflow.model.FlexTemplateRuntimeEnvironment;
import com.google.api.services.dataflow.model.Job;
import com.google.api.services.dataflow.model.LaunchFlexTemplateParameter;
import com.google.api.services.dataflow.model.LaunchFlexTemplateRequest;
import com.google.api.services.dataflow.model.LaunchFlexTemplateResponse;
import com.google.auth.Credentials;
import com.google.auth.http.HttpCredentialsAdapter;
import dev.failsafe.Failsafe;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import org.apache.beam.sdk.util.ReleaseInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Client for interacting with Dataflow Flex Templates using the Dataflow SDK. */
public final class FlexTemplateClient extends AbstractPipelineLauncher {
  private static final Logger LOG = LoggerFactory.getLogger(FlexTemplateClient.class);

  /**
   * System property for how many times a launch is repeated when the job fails because the launcher
   * VM could not be created due to a zonal stockout. Set to 0 to disable, for example where failed
   * tests are already re-run as a whole.
   */
  static final String LAUNCHER_STOCKOUT_RETRIES_PROPERTY = "launcherStockoutRetries";

  private static final int DEFAULT_LAUNCHER_STOCKOUT_RETRIES = 3;
  private static final Duration DEFAULT_LAUNCHER_STOCKOUT_RETRY_DELAY = Duration.ofMinutes(2);
  private static final Duration DEFAULT_STOCKOUT_MESSAGE_CHECK_DELAY = Duration.ofSeconds(5);

  private int launcherStockoutRetries =
      Integer.getInteger(LAUNCHER_STOCKOUT_RETRIES_PROPERTY, DEFAULT_LAUNCHER_STOCKOUT_RETRIES);
  private Duration launcherStockoutRetryDelay = DEFAULT_LAUNCHER_STOCKOUT_RETRY_DELAY;
  private Duration stockoutMessageCheckDelay = DEFAULT_STOCKOUT_MESSAGE_CHECK_DELAY;

  private FlexTemplateClient(Builder builder) {
    super(
        new Dataflow(
            Utils.getDefaultTransport(),
            Utils.getDefaultJsonFactory(),
            new HttpCredentialsAdapter(builder.getCredentials())));
  }

  private FlexTemplateClient(Dataflow dataflow) {
    super(dataflow);
  }

  public static FlexTemplateClient withDataflowClient(Dataflow dataflow) {
    return new FlexTemplateClient(dataflow);
  }

  public static Builder builder(Credentials credentials) {
    return new Builder(credentials);
  }

  int launcherStockoutRetries() {
    return launcherStockoutRetries;
  }

  /** Overrides the launcher stockout retry settings, so tests do not have to wait. */
  FlexTemplateClient withLauncherStockoutRetry(
      int retries, Duration retryDelay, Duration messageCheckDelay) {
    this.launcherStockoutRetries = retries;
    this.launcherStockoutRetryDelay = retryDelay;
    this.stockoutMessageCheckDelay = messageCheckDelay;
    return this;
  }

  @Override
  public LaunchInfo launch(String project, String region, LaunchConfig options) throws IOException {
    checkState(
        options.specPath() != null,
        "Cannot launch a template job without specPath. Please specify specPath and try again!");
    LOG.info("Getting ready to launch {} in {} under {}", options.jobName(), region, project);
    LOG.info("Using the spec at {}", options.specPath());
    LOG.info("Using parameters:\n{}", formatForLogging(options.parameters()));

    @SuppressWarnings("nullness")
    LaunchFlexTemplateParameter parameter =
        new LaunchFlexTemplateParameter()
            .setJobName(options.jobName())
            .setParameters(options.parameters())
            .setContainerSpecGcsPath(options.specPath())
            .setEnvironment(buildEnvironment(options));
    LaunchFlexTemplateRequest request =
        new LaunchFlexTemplateRequest().setLaunchParameter(parameter);
    LOG.info("Sending request:\n{}", formatForLogging(request));

    Job job;
    JobState state;
    int stockoutRetries = 0;
    while (true) {
      LaunchFlexTemplateResponse response =
          Failsafe.with(clientRetryPolicy())
              .get(
                  () ->
                      client
                          .projects()
                          .locations()
                          .flexTemplates()
                          .launch(project, region, request)
                          .execute());
      job = response.getJob();
      printJobResponse(job);

      try {
        // Wait until the job is active to get more information
        state = waitUntilActive(project, region, job.getId());
        break;
      } catch (JobFailedBeforeLaunchException e) {
        // Launch again only if the launcher VM was never created because the zone was out of
        // capacity. Every other launch failure (template errors, bad parameters, unreachable
        // sources) is reported as is.
        if (launcherStockoutRetries <= 0
            || !failedOnLauncherVmStockout(
                project, region, job.getId(), stockoutMessageCheckDelay)) {
          throw e;
        }
        if (stockoutRetries >= launcherStockoutRetries) {
          // A distinct type, so that a test re-run mechanism does not retry this again.
          throw new LauncherVmStockoutException(
              String.format(
                  "%s The launcher VM hit a zonal stockout on all %d launch attempts.",
                  e.getMessage(), stockoutRetries + 1));
        }
        stockoutRetries++;
        LOG.warn(
            "Job {} failed before launch because the launcher VM hit a zonal stockout. Launching"
                + " {} again in {} seconds (retry {} of {}).",
            job.getId(),
            options.jobName(),
            launcherStockoutRetryDelay.getSeconds(),
            stockoutRetries,
            launcherStockoutRetries);
        if (!sleepUnlessInterrupted(launcherStockoutRetryDelay)) {
          throw e;
        }
      }
    }
    job = getJob(project, region, job.getId(), "JOB_VIEW_DESCRIPTION");
    LOG.info("Received flex template job {}: {}", job.getId(), formatForLogging(job));

    launchedJobs.add(job.getId());
    return getJobInfo(options, state, job);
  }

  private FlexTemplateRuntimeEnvironment buildEnvironment(LaunchConfig options) {
    FlexTemplateRuntimeEnvironment environment = new FlexTemplateRuntimeEnvironment();
    environment.putAll(options.environment());

    if (System.getProperty("launcherMachineType") != null) {
      environment.setLauncherMachineType(System.getProperty("launcherMachineType"));
    }

    if (environment.getAdditionalPipelineOptions() == null
        || environment.getAdditionalPipelineOptions().stream()
            .noneMatch(option -> option.startsWith("updateCompatibilityVersion="))) {
      ArrayList<String> additionalOptions = new ArrayList<>();
      if (environment.getAdditionalPipelineOptions() != null) {
        additionalOptions.addAll(environment.getAdditionalPipelineOptions());
      }
      additionalOptions.add(
          "updateCompatibilityVersion=" + ReleaseInfo.getReleaseInfo().getVersion());
      environment.setAdditionalPipelineOptions(additionalOptions);
    }

    return environment;
  }

  /** Builder for {@link FlexTemplateClient}. */
  public static final class Builder {
    private Credentials credentials;

    private Builder(Credentials credentials) {
      this.credentials = credentials;
    }

    public Credentials getCredentials() {
      return credentials;
    }

    public Builder setCredentials(Credentials value) {
      credentials = value;
      return this;
    }

    public FlexTemplateClient build() {
      return new FlexTemplateClient(this);
    }
  }
}
