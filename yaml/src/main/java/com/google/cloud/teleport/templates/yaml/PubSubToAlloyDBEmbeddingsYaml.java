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
    name = "PubSub_To_AlloyDB_Embeddings_Yaml",
    category = TemplateCategory.STREAMING,
    type = Template.TemplateType.YAML,
    displayName = "Pub/Sub to AlloyDB Embeddings (YAML)",
    description =
        "The Pub/Sub to AlloyDB Embeddings template is a streaming pipeline that reads JSON messages from a Pub/Sub subscription, generates text embeddings in real time using Vertex AI MLTransform, and writes preserved source columns and pgvector embeddings to AlloyDB while routing Pub/Sub parse errors to an AlloyDB dead-letter table.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "PubSubToAlloyDBEmbeddings.yaml",
    filesToCopy = {
      "main.py",
      "requirements.txt",
      "options/pubsub_options.yaml",
      "options/ml_options.yaml",
      "options/alloydb_options.yaml"
    },
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The input Pub/Sub subscription must exist.",
      "The Vertex AI API must be enabled and accessible to the Dataflow worker service account.",
      "The target AlloyDB instance must be reachable via VPC Private IP or the AlloyDB Auth Proxy SocketFactory, have the pgvector extension enabled, and contain the target embeddings and error tables.",
      "The Cloud Storage artifact location must be a fresh path for each run."
    },
    streaming = true,
    hidden = false)
public interface PubSubToAlloyDBEmbeddingsYaml {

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
      name = "artifactLocation",
      optional = false,
      description = "Cloud Storage location for MLTransform artifacts.",
      helpText =
          "A fresh Cloud Storage directory path where MLTransform writes its artifacts (for example, attributes.json). Each run must use a fresh path because MLTransform fails if attributes.json already exists.",
      example = "gs://your-bucket/ml-artifacts/run-001")
  @Validation.Required
  String getArtifactLocation();

  @TemplateParameter.Text(
      order = 10,
      name = "textColumn",
      optional = true,
      description = "Input column containing text to embed.",
      helpText =
          "Name of the input column containing text to copy into the embedding column prior to MLTransform so the original text column is preserved.",
      example = "text_content")
  @Default.String("text_content")
  String getTextColumn();

  @TemplateParameter.Text(
      order = 11,
      name = "embeddingModelName",
      optional = true,
      description = "Vertex AI text embedding model name.",
      helpText =
          "The pretrained Vertex AI text embedding model name used to generate dense text embeddings.",
      example = "text-embedding-005")
  @Default.String("text-embedding-005")
  String getEmbeddingModelName();

  @TemplateParameter.Text(
      order = 12,
      name = "taskType",
      optional = true,
      description = "Vertex AI embedding task type.",
      helpText =
          "The downstream task the Vertex AI text embeddings are optimized for. Valid values include RETRIEVAL_DOCUMENT, RETRIEVAL_QUERY, SEMANTIC_SIMILARITY, CLASSIFICATION, and CLUSTERING.",
      example = "RETRIEVAL_DOCUMENT")
  @Default.String("RETRIEVAL_DOCUMENT")
  String getTaskType();

  @TemplateParameter.Text(
      order = 13,
      name = "gcpProject",
      optional = true,
      description = "Google Cloud project for Vertex AI API calls.",
      helpText =
          "The Google Cloud project ID used to invoke the Vertex AI Embeddings API. Defaults to the pipeline project if omitted.",
      example = "my-gcp-project")
  String getGcpProject();

  @TemplateParameter.Text(
      order = 14,
      name = "gcpLocation",
      optional = true,
      description = "Google Cloud region for Vertex AI API calls.",
      helpText = "The Vertex AI region used for embedding generation, such as us-central1.",
      example = "us-central1")
  @Default.String("us-central1")
  String getGcpLocation();

  @TemplateParameter.Text(
      order = 15,
      name = "jdbcUrl",
      optional = false,
      description = "AlloyDB JDBC connection URL.",
      helpText =
          "The PostgreSQL JDBC connection URL for the target AlloyDB instance (reachable over VPC Private IP or via the AlloyDB Auth Proxy SocketFactory).",
      example = "jdbc:postgresql://your-alloydb-host:5432/your-db")
  @Validation.Required
  String getJdbcUrl();

  @TemplateParameter.Text(
      order = 16,
      name = "username",
      optional = true,
      description = "AlloyDB username.",
      helpText = "The database username for authenticating to AlloyDB.",
      example = "postgres")
  String getUsername();

  @TemplateParameter.Password(
      order = 17,
      name = "password",
      optional = true,
      description = "AlloyDB password or Secret Manager JSON spec.",
      helpText =
          "Plain database password when secretManager is unset, or a Secret Manager JSON specification such as {\"name\": \"my-db-secret\", \"project\": \"my-project\"} when secretManager is set.",
      example = "{\"name\": \"my-db-secret\", \"project\": \"my-project\"}")
  String getPassword();

  @TemplateParameter.Text(
      order = 18,
      name = "secretManager",
      optional = true,
      description = "Secret manager for fetching the AlloyDB password.",
      helpText =
          "Secret manager used to resolve the password secret specification. Available options: GoogleCloudSecretManager, GoogleCloudHsmGeneratedSecretManager. If unset, no secret manager is used and password is treated as a plain password.",
      example = "GoogleCloudSecretManager")
  String getSecretManager();

  @TemplateParameter.Text(
      order = 19,
      name = "query",
      optional = true,
      description = "AlloyDB SQL insert statement with pgvector cast.",
      helpText =
          "Parameterized INSERT statement writing source columns and pgvector embeddings into AlloyDB (using ?::vector to cast the embedding array into a pgvector column). Must contain one ? placeholder per input column, in schema order, with embedding last.",
      example =
          "INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)")
  @Default.String(
      "INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)")
  String getQuery();

  @TemplateParameter.Text(
      order = 20,
      name = "alloydbErrorTable",
      optional = false,
      description = "AlloyDB dead-letter table for Pub/Sub parse errors.",
      helpText =
          "The AlloyDB table receiving flattened Pub/Sub parsing errors with columns raw_payload, error_message, and stack_trace.",
      example = "streaming_embeddings_errors")
  @Validation.Required
  String getAlloydbErrorTable();

  @TemplateParameter.Text(
      order = 21,
      name = "connectionProperties",
      optional = true,
      description = "JDBC connection properties.",
      helpText = "A semicolon-separated list of key-value pairs for the JDBC connection.",
      example = "connectTimeout=30")
  String getConnectionProperties();

  @TemplateParameter.Integer(
      order = 22,
      name = "batchSize",
      optional = true,
      description = "The number of records to group for each write operation.",
      helpText = "The number of records to group together for each write.",
      example = "1000")
  @Default.Integer(1000)
  Integer getBatchSize();

  @TemplateParameter.Boolean(
      order = 23,
      name = "autoSharding",
      optional = true,
      description = "If true, enables using a dynamically determined number of shards to write.",
      helpText = "If true, a dynamic number of shards will be used for writing.",
      example = "False")
  Boolean getAutoSharding();
}
