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

import com.google.cloud.teleport.metadata.Template;
import com.google.cloud.teleport.metadata.TemplateCategory;
import com.google.cloud.teleport.metadata.TemplateParameter;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Validation;

@Template(
    name = "PubSub_To_BigQuery_VertexAI_Inference_Yaml",
    category = TemplateCategory.STREAMING,
    type = Template.TemplateType.YAML,
    displayName = "Pub/Sub to BigQuery Vertex AI Inference (YAML)",
    description =
        "The Pub/Sub to BigQuery Vertex AI Inference template is a streaming pipeline that reads text messages from a Pub/Sub subscription, runs real-time online inference via RunInference with VertexAIModelHandlerJSON, and writes predictions (input fields plus a JSON-encoded STRING prediction column) to BigQuery while routing Pub/Sub, inference formatting, and BigQuery errors to BigQuery dead-letter tables.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "PubSubToBigQueryVertexAIInference.yaml",
    filesToCopy = {
      "main.py",
      "requirements.txt",
      "options/pubsub_options.yaml",
      "options/ml_options.yaml",
      "options/bigquery_options.yaml"
    },
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The input Pub/Sub subscription must exist.",
      "The Vertex AI online prediction endpoint must exist with a deployed model and be accessible to the Dataflow worker service account. For private endpoints, Dataflow workers must run in the same VPC network as the endpoint (configure the Dataflow network or subnetwork pipeline option to match endpointNetwork, peered via Private Services Access).",
      "The target BigQuery dataset must exist. When createDisposition is CREATE_NEVER (the default), the target BigQuery table must also exist with columns matching the input schema plus prediction: STRING (for the default JSON schema: request_id: STRING, prompt: STRING, prediction: STRING)."
    },
    streaming = true,
    hidden = false)
public interface PubSubToBigQueryVertexAIInferenceYaml {

  @TemplateParameter.Text(
      order = 1,
      name = "subscription",
      optional = false,
      description = "Pub/Sub input subscription",
      helpText = "Pub/Sub subscription to read the input from.",
      example = "projects/your-project-id/subscriptions/your-subscription-name")
  @Validation.Required
  String getSubscription();

  @TemplateParameter.Text(
      order = 2,
      name = "format",
      optional = true,
      description = "The message format.",
      helpText = "The message format. One of: AVRO, JSON, PROTO, RAW, or STRING.",
      example = "JSON")
  @Default.String("JSON")
  String getFormat();

  @TemplateParameter.Text(
      order = 3,
      name = "schema",
      optional = true,
      description = "Data schema.",
      helpText =
          "A schema is required if data format is JSON, AVRO or PROTO. For JSON, this is a JSON schema. For AVRO and PROTO, this is the full schema definition.",
      example = "{\"type\": \"object\", \"properties\": {\"field1\": {\"type\": \"string\"}}}")
  String getSchema();

  @TemplateParameter.Text(
      order = 4,
      name = "attributes",
      optional = true,
      description = "List of attribute keys.",
      helpText =
          "List of attribute keys whose values will be flattened into the output message as additional fields. For example, if the format is `raw` and attributes is `[a, b]` then this read will produce elements of the form `Row(payload=..., a=..., b=...)`.",
      example = "[\"attr1\", \"attr2\"]")
  String getAttributes();

  @TemplateParameter.Text(
      order = 5,
      name = "attributesMap",
      optional = true,
      description = "Name of a field in which to store the full set of attributes.",
      helpText =
          "Name of a field in which to store the full set of attributes associated with this message. For example, if the format is `raw` and `attributes_map` is set to `attrs` then this read will produce elements of the form `Row(payload=..., attrs=...)` where `attrs` is a Map type of string to string. If both `attributes` and `attributes_map` are set, the overlapping attribute values will be present in both the flattened structure and the attribute map.",
      example = "attrs")
  String getAttributesMap();

  @TemplateParameter.Text(
      order = 6,
      name = "idAttribute",
      optional = true,
      description =
          "The attribute on incoming Pub/Sub messages to use as a unique record identifier.",
      helpText =
          "The attribute on incoming Pub/Sub messages to use as a unique record identifier. When specified, the value of this attribute (which can be any string that uniquely identifies the record) will be used for deduplication of messages. If not provided, we cannot guarantee that no duplicate data will be delivered on the Pub/Sub stream. In this case, deduplication of the stream will be strictly best effort.",
      example = "id")
  String getIdAttribute();

  @TemplateParameter.Text(
      order = 7,
      name = "timestampAttribute",
      optional = true,
      description = "Message value to use as element timestamp.",
      helpText =
          "Message value to use as element timestamp. If None, uses message  publishing time as the timestamp. Timestamp values should be in one of two formats: 1). A numerical value representing the number of milliseconds since the Unix epoch. 2). A string in RFC 3339 format, UTC timezone. Example: ``2015-10-29T23:41:41.123Z``. The sub-second component of the timestamp is optional, and digits beyond the first three (i.e., time units smaller than milliseconds) may be ignored.",
      example = "timestamp")
  String getTimestampAttribute();

  @TemplateParameter.Text(
      order = 8,
      name = "publishTimeField",
      optional = true,
      description = "Field to add to output messages with the Pub/Sub message publish time.",
      helpText =
          "Field to add to output messages with the Pub/Sub message publish time. If None, no such field is added.",
      example = "publish_time")
  String getPublishTimeField();

  @TemplateParameter.Text(
      order = 9,
      name = "vertexEndpointId",
      optional = false,
      description = "Vertex AI online prediction endpoint ID.",
      helpText =
          "The numeric ID of the deployed Vertex AI online prediction endpoint to invoke via VertexAIModelHandlerJSON.",
      example = "1234567890123456789")
  @Validation.Required
  String getVertexEndpointId();

  @TemplateParameter.Text(
      order = 10,
      name = "gcpProject",
      optional = false,
      description = "Google Cloud project hosting the Vertex AI endpoint.",
      helpText =
          "The Google Cloud project ID where the Vertex AI online prediction endpoint is deployed.",
      example = "my-gcp-project")
  @Validation.Required
  String getGcpProject();

  @TemplateParameter.Text(
      order = 11,
      name = "gcpLocation",
      optional = true,
      description = "Google Cloud region hosting the Vertex AI endpoint.",
      helpText =
          "The Vertex AI region where the online prediction endpoint is deployed, such as us-central1.",
      example = "us-central1")
  @Default.String("us-central1")
  String getGcpLocation();

  @TemplateParameter.Text(
      order = 12,
      name = "promptColumn",
      optional = true,
      description = "Input column containing the prompt text.",
      helpText =
          "Name of the input column containing the text payload sent to the Vertex AI prediction endpoint.",
      example = "prompt")
  @Default.String("prompt")
  String getPromptColumn();

  @TemplateParameter.Text(
      order = 13,
      name = "modelInputField",
      optional = true,
      description = "JSON field name expected by the Vertex AI model.",
      helpText =
          "The JSON key name used to wrap the input text in each prediction request instance sent to the Vertex AI endpoint (for example, 'prompt', 'text', or 'content').",
      example = "prompt")
  @Default.String("prompt")
  String getModelInputField();

  @TemplateParameter.Boolean(
      order = 14,
      name = "privateEndpoint",
      optional = true,
      description = "Whether the Vertex AI endpoint is a private endpoint.",
      helpText =
          "Set to true when calling a private Vertex AI endpoint deployed on a VPC network via Private Services Access. Requires endpointNetwork to also be set, and Dataflow workers must run in the same VPC network (via the network or subnetwork pipeline option).",
      example = "false")
  Boolean getPrivateEndpoint();

  @TemplateParameter.Text(
      order = 15,
      name = "endpointNetwork",
      optional = true,
      description = "VPC network resource name for private Vertex AI endpoints.",
      helpText =
          "Full Compute Engine VPC network resource name in the format projects/<PROJECT_NUMBER>/global/networks/<NETWORK_NAME>. Required when privateEndpoint is true. The Dataflow pipeline's network or subnetwork option must match this VPC network (peered with Vertex AI via Private Services Access).",
      example = "projects/123456789/global/networks/my-vpc")
  String getEndpointNetwork();

  @TemplateParameter.Text(
      order = 16,
      name = "inferenceArgs",
      optional = true,
      description = "Additional arguments to pass to the Vertex AI prediction request.",
      helpText =
          "A JSON object of additional key-value arguments to pass as parameters to the Vertex AI prediction endpoint (for example, {\"temperature\": 0.2, \"maxOutputTokens\": 256}).",
      example = "{\"temperature\": 0.2}")
  String getInferenceArgs();

  @TemplateParameter.Text(
      order = 17,
      name = "table",
      optional = false,
      description = "BigQuery table",
      helpText =
          "BigQuery table location to write the output to or read from. The name  should be in the format <project>:<dataset>.<table_name>. For write,  the table's schema must match input objects.",
      example = "my-project:my_dataset.my_table")
  @Validation.Required
  String getTable();

  @TemplateParameter.Text(
      order = 18,
      name = "createDisposition",
      optional = true,
      description = "How to create",
      helpText =
          "Specifies whether a table should be created if it does not exist.  Valid inputs are 'CREATE_NEVER' and 'CREATE_IF_NEEDED'.",
      example = "CREATE_NEVER")
  @Default.String("CREATE_NEVER")
  String getCreateDisposition();

  @TemplateParameter.Text(
      order = 19,
      name = "writeDisposition",
      optional = true,
      description = "How to write",
      helpText =
          "How to specify if a write should append to an existing table, replace the table, or verify that the table is empty. Note that the dataset being written to must already exist. Unbounded collections can only be written using 'WRITE_EMPTY' or 'WRITE_APPEND'.",
      example = "WRITE_APPEND")
  @Default.String("WRITE_APPEND")
  String getWriteDisposition();

  @TemplateParameter.Integer(
      order = 20,
      name = "numStreams",
      optional = true,
      description = "Number of streams for BigQuery Storage Write API",
      helpText =
          "Number of streams defines the parallelism of the BigQueryIO’s Write  transform and roughly corresponds to the number of Storage Write API’s  streams which will be used by the pipeline. See https://cloud.google.com/blog/products/data-analytics/streaming-data-into-bigquery-using-storage-write-api for the recommended values. The default value is 1.",
      example = "1")
  @Default.Integer(1)
  Integer getNumStreams();

  @TemplateParameter.Text(
      order = 21,
      name = "pubsubReadErrorTable",
      optional = false,
      description = "BigQuery dead-letter table for Pub/Sub read errors.",
      helpText =
          "BigQuery table spec (project:dataset.table) to receive messages that failed parsing in ReadFromPubSub. Created automatically if it does not exist with schema (raw_payload: STRING, error_message: STRING, stack_trace: STRING).",
      example = "my-project:my_dataset.pubsub_read_errors")
  @Validation.Required
  String getPubsubReadErrorTable();

  @TemplateParameter.Text(
      order = 22,
      name = "inferenceErrorTable",
      optional = false,
      description = "BigQuery dead-letter table for inference output errors.",
      helpText =
          "BigQuery table spec (project:dataset.table) to receive records whose model inference output is missing or cannot be JSON-serialized. Created automatically if it does not exist with schema (raw_record: STRING, error_message: STRING, stack_trace: STRING).",
      example = "my-project:my_dataset.inference_errors")
  @Validation.Required
  String getInferenceErrorTable();

  @TemplateParameter.Text(
      order = 23,
      name = "bigqueryWriteErrorTable",
      optional = false,
      description = "BigQuery dead-letter table for BigQuery write errors.",
      helpText =
          "BigQuery table spec (project:dataset.table) to receive rows that failed to write to the main BigQuery predictions table. Created automatically if it does not exist with schema (failed_row: RECORD matching the prediction row schema, error_message: STRING).",
      example = "my-project:my_dataset.bigquery_write_errors")
  @Validation.Required
  String getBigqueryWriteErrorTable();
}
