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

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.longrunning.OperationTimedPollAlgorithm;
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.aiplatform.v1.DedicatedResources;
import com.google.cloud.aiplatform.v1.DeployModelResponse;
import com.google.cloud.aiplatform.v1.DeployedModel;
import com.google.cloud.aiplatform.v1.Endpoint;
import com.google.cloud.aiplatform.v1.EndpointName;
import com.google.cloud.aiplatform.v1.EndpointServiceClient;
import com.google.cloud.aiplatform.v1.EndpointServiceSettings;
import com.google.cloud.aiplatform.v1.LocationName;
import com.google.cloud.aiplatform.v1.MachineSpec;
import com.google.cloud.aiplatform.v1.Model;
import com.google.cloud.aiplatform.v1.ModelContainerSpec;
import com.google.cloud.aiplatform.v1.ModelName;
import com.google.cloud.aiplatform.v1.ModelServiceClient;
import com.google.cloud.aiplatform.v1.ModelServiceSettings;
import com.google.cloud.aiplatform.v1.UploadModelResponse;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.beam.it.common.ResourceManager;
import org.apache.commons.lang3.RandomStringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ephemeral {@link ResourceManager} that deploys a lightweight TensorFlow 2 echo model using
 * Google's pre-built CPU serving container onto a private Vertex AI online prediction endpoint and
 * tears it down after the test finishes.
 */
final class VertexAIEndpointResourceManager implements ResourceManager {

  private static final Logger LOG = LoggerFactory.getLogger(VertexAIEndpointResourceManager.class);

  private static final String PREBUILT_TF2_CPU_IMAGE =
      "us-docker.pkg.dev/vertex-ai/prediction/tf2-cpu.2-18:latest";
  private static final String MACHINE_TYPE = "n1-standard-2";
  private static final String ECHO_SAVED_MODEL_RESOURCE =
      "/vertexai/echo_saved_model/saved_model.pbtxt";

  private final ModelServiceClient modelClient;
  private final EndpointServiceClient endpointClient;

  private String modelResourceName;
  private String endpointResourceName;
  private String endpointId;
  private String endpointNetwork;
  private String deployedModelId;

  private VertexAIEndpointResourceManager(String region, CredentialsProvider credentialsProvider)
      throws IOException {
    String regionalEndpoint = String.format("%s-aiplatform.googleapis.com:443", region);
    OperationTimedPollAlgorithm pollAlgorithm =
        OperationTimedPollAlgorithm.create(
            RetrySettings.newBuilder()
                .setInitialRetryDelayDuration(Duration.ofSeconds(15))
                .setRetryDelayMultiplier(1.0)
                .setMaxRetryDelayDuration(Duration.ofSeconds(15))
                .setTotalTimeoutDuration(Duration.ofMinutes(30))
                .build());

    ModelServiceSettings.Builder modelSettings =
        ModelServiceSettings.newBuilder()
            .setEndpoint(regionalEndpoint)
            .setCredentialsProvider(credentialsProvider);
    modelSettings.uploadModelOperationSettings().setPollingAlgorithm(pollAlgorithm);
    modelSettings.deleteModelOperationSettings().setPollingAlgorithm(pollAlgorithm);
    this.modelClient = ModelServiceClient.create(modelSettings.build());

    try {
      EndpointServiceSettings.Builder endpointSettings =
          EndpointServiceSettings.newBuilder()
              .setEndpoint(regionalEndpoint)
              .setCredentialsProvider(credentialsProvider);
      endpointSettings.createEndpointOperationSettings().setPollingAlgorithm(pollAlgorithm);
      endpointSettings.deployModelOperationSettings().setPollingAlgorithm(pollAlgorithm);
      endpointSettings.undeployModelOperationSettings().setPollingAlgorithm(pollAlgorithm);
      endpointSettings.deleteEndpointOperationSettings().setPollingAlgorithm(pollAlgorithm);
      this.endpointClient = EndpointServiceClient.create(endpointSettings.build());
    } catch (IOException | RuntimeException e) {
      this.modelClient.close();
      throw e;
    }
  }

  /** Reads the bundled minimal TensorFlow 2 echo {@code saved_model.pbtxt} test resource. */
  static String loadEchoSavedModelPbtxt() throws IOException {
    try (InputStream stream =
        VertexAIEndpointResourceManager.class.getResourceAsStream(ECHO_SAVED_MODEL_RESOURCE)) {
      if (stream == null) {
        throw new IOException("Missing test resource: " + ECHO_SAVED_MODEL_RESOURCE);
      }
      return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  /**
   * Uploads the echo model from {@code modelArtifactUri} and deploys it onto a new ephemeral
   * private Vertex AI endpoint on {@code vpcNetworkName}.
   */
  static VertexAIEndpointResourceManager createAndDeploy(
      String project,
      String region,
      String modelArtifactUri,
      String vpcNetworkName,
      CredentialsProvider credentialsProvider)
      throws Exception {
    VertexAIEndpointResourceManager manager =
        new VertexAIEndpointResourceManager(region, credentialsProvider);
    try {
      manager.deploy(project, region, modelArtifactUri, vpcNetworkName);
      return manager;
    } catch (Exception e) {
      manager.cleanupAll();
      throw e;
    }
  }

  private void deploy(String project, String region, String modelArtifactUri, String vpcNetworkName)
      throws Exception {
    String suffix = RandomStringUtils.randomAlphanumeric(8).toLowerCase();
    String parent = LocationName.of(project, region).toString();

    LOG.info("Uploading ephemeral Vertex AI echo model from {}", modelArtifactUri);
    Model modelSpec =
        Model.newBuilder()
            .setDisplayName("beam-yaml-it-echo-model-" + suffix)
            .setArtifactUri(modelArtifactUri)
            .setContainerSpec(
                ModelContainerSpec.newBuilder().setImageUri(PREBUILT_TF2_CPU_IMAGE).build())
            .build();
    UploadModelResponse uploadResponse =
        modelClient.uploadModelAsync(parent, modelSpec).get(15, TimeUnit.MINUTES);
    this.modelResourceName = uploadResponse.getModel();

    // Vertex AI returns the numeric project number in the uploaded Model resource name,
    // which is required for Private Services Access endpoint network references.
    String projectNumber = ModelName.parse(this.modelResourceName).getProject();
    this.endpointNetwork =
        String.format("projects/%s/global/networks/%s", projectNumber, vpcNetworkName);

    LOG.info("Creating ephemeral private Vertex AI endpoint on network {}", this.endpointNetwork);
    Endpoint endpointSpec =
        Endpoint.newBuilder()
            .setDisplayName("beam-yaml-it-echo-ep-" + suffix)
            .setNetwork(this.endpointNetwork)
            .build();
    Endpoint createdEndpoint =
        endpointClient.createEndpointAsync(parent, endpointSpec).get(10, TimeUnit.MINUTES);
    this.endpointResourceName = createdEndpoint.getName();
    this.endpointId = EndpointName.parse(this.endpointResourceName).getEndpoint();

    LOG.info("Deploying model {} to endpoint {}", this.modelResourceName, this.endpointId);
    DeployedModel deployedModel =
        DeployedModel.newBuilder()
            .setModel(this.modelResourceName)
            .setDisplayName("beam-yaml-it-echo-dm-" + suffix)
            .setDedicatedResources(
                DedicatedResources.newBuilder()
                    .setMachineSpec(MachineSpec.newBuilder().setMachineType(MACHINE_TYPE).build())
                    .setMinReplicaCount(1)
                    .setMaxReplicaCount(1)
                    .build())
            .build();
    // Private Services Access endpoints do not support traffic splitting; pass an empty map.
    DeployModelResponse deployResponse =
        endpointClient
            .deployModelAsync(this.endpointResourceName, deployedModel, Map.of())
            .get(30, TimeUnit.MINUTES);
    this.deployedModelId = deployResponse.getDeployedModel().getId();
    LOG.info(
        "Vertex AI endpoint {} is ready (deployedModelId={})",
        this.endpointId,
        this.deployedModelId);
  }

  String getEndpointId() {
    return endpointId;
  }

  String getEndpointNetwork() {
    return endpointNetwork;
  }

  @Override
  public void cleanupAll() {
    try {
      if (endpointResourceName != null && deployedModelId != null) {
        try {
          LOG.info("Undeploying model {} from endpoint {}", deployedModelId, endpointResourceName);
          endpointClient
              .undeployModelAsync(endpointResourceName, deployedModelId, Map.of())
              .get(15, TimeUnit.MINUTES);
        } catch (Exception e) {
          LOG.warn("Failed to undeploy Vertex AI model {}", deployedModelId, e);
        }
      }
      if (endpointResourceName != null) {
        try {
          LOG.info("Deleting ephemeral Vertex AI endpoint {}", endpointResourceName);
          endpointClient.deleteEndpointAsync(endpointResourceName).get(10, TimeUnit.MINUTES);
        } catch (Exception e) {
          LOG.warn("Failed to delete Vertex AI endpoint {}", endpointResourceName, e);
        }
      }
      if (modelResourceName != null) {
        try {
          LOG.info("Deleting ephemeral Vertex AI model {}", modelResourceName);
          modelClient.deleteModelAsync(modelResourceName).get(10, TimeUnit.MINUTES);
        } catch (Exception e) {
          LOG.warn("Failed to delete Vertex AI model {}", modelResourceName, e);
        }
      }
    } finally {
      try {
        endpointClient.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Vertex AI endpoint client", e);
      }
      try {
        modelClient.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Vertex AI model client", e);
      }
    }
  }
}
