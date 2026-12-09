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
    name = "GCS_CSV_To_AlloyDB_Embeddings_Yaml",
    category = TemplateCategory.BATCH,
    type = Template.TemplateType.YAML,
    displayName = "CSV files on Cloud Storage to AlloyDB Embeddings (YAML)",
    description =
        "The CSV files on Cloud Storage to AlloyDB Embeddings template is a batch pipeline that reads text records from Cloud Storage CSV files, generates dense text embeddings using SentenceTransformerEmbeddings in MLTransform, and writes preserved source columns and pgvector embeddings to AlloyDB.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "GcsCsvToAlloyDBEmbeddings.yaml",
    filesToCopy = {
      "main.py",
      "ml_dependencies.py",
      "requirements.txt",
      "options/csv_options.yaml",
      "options/ml_options.yaml",
      "options/alloydb_options.yaml"
    },
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The input CSV files must exist on Cloud Storage and have a header row containing the configured text column.",
      "The target AlloyDB instance must be reachable via VPC Private IP or the AlloyDB Auth Proxy SocketFactory, have the pgvector extension enabled, and contain the target embeddings table.",
      "The Cloud Storage artifact location must be a fresh path for each run."
    },
    streaming = false,
    hidden = false)
public interface GcsCsvToAlloyDBEmbeddingsYaml {

  @TemplateParameter.Text(
      order = 1,
      name = "csvPath",
      optional = false,
      description = "Cloud Storage CSV path",
      helpText =
          "The Cloud Storage path or file pattern to the CSV file(s) to read. For example: gs://my-bucket/path/*.csv",
      example = "")
  @Validation.Required
  String getCsvPath();

  @TemplateParameter.Text(
      order = 2,
      name = "delimiter",
      optional = true,
      description = "CSV delimiter character",
      helpText =
          "A single character string used to separate fields, e.g. ',' or '\t'. Defaults to ','.",
      example = "")
  String getDelimiter();

  @TemplateParameter.Text(
      order = 3,
      name = "comment",
      optional = true,
      description = "CSV comment character",
      helpText =
          "A single character string indicating that the remainder of the line should not be parsed, e.g. '#'.",
      example = "#")
  String getComment();

  @TemplateParameter.Text(
      order = 4,
      name = "filenameColumn",
      optional = true,
      description = "Column name for source filename",
      helpText =
          "If not None, the name of the column to add to each record, containing the filename of the source file.",
      example = "source_file")
  String getFilenameColumn();

  @TemplateParameter.Text(
      order = 5,
      name = "artifactLocation",
      optional = false,
      description = "Cloud Storage location for MLTransform artifacts.",
      helpText =
          "A fresh Cloud Storage directory path where MLTransform writes its artifacts (for example, attributes.json). Each run must use a fresh path because MLTransform fails if attributes.json already exists.",
      example = "gs://your-bucket/ml-artifacts/run-001")
  @Validation.Required
  String getArtifactLocation();

  @TemplateParameter.Text(
      order = 6,
      name = "textColumn",
      optional = true,
      description = "Input column containing text to embed.",
      helpText =
          "Name of the input column containing text to copy into the embedding column prior to MLTransform so the original text column is preserved.",
      example = "text_content")
  @Default.String("text_content")
  String getTextColumn();

  @TemplateParameter.Text(
      order = 7,
      name = "embeddingModelName",
      optional = true,
      description = "SentenceTransformer model name on Hugging Face Hub.",
      helpText =
          "The Hugging Face Hub model identifier compatible with sentence-transformers used to generate text embeddings.",
      example = "Qwen/Qwen3-Embedding-0.6B")
  @Default.String("Qwen/Qwen3-Embedding-0.6B")
  String getEmbeddingModelName();

  @TemplateParameter.Boolean(
      order = 8,
      name = "largeModel",
      optional = true,
      description = "Share the loaded model across worker processes.",
      helpText =
          "If true, shares a single loaded SentenceTransformer model across processes on each worker to reduce memory pressure for large models.",
      example = "True")
  Boolean getLargeModel();

  @TemplateParameter.Text(
      order = 9,
      name = "jdbcUrl",
      optional = false,
      description = "AlloyDB JDBC connection URL.",
      helpText =
          "The PostgreSQL JDBC connection URL for the target AlloyDB instance (reachable over VPC Private IP or via the AlloyDB Auth Proxy SocketFactory).",
      example = "jdbc:postgresql://your-alloydb-host:5432/your-db")
  @Validation.Required
  String getJdbcUrl();

  @TemplateParameter.Text(
      order = 10,
      name = "username",
      optional = true,
      description = "AlloyDB username.",
      helpText = "The database username for authenticating to AlloyDB.",
      example = "postgres")
  String getUsername();

  @TemplateParameter.Password(
      order = 11,
      name = "password",
      optional = true,
      description = "AlloyDB password or Secret Manager JSON spec.",
      helpText =
          "Plain database password when secretManager is unset, or a Secret Manager JSON specification such as {\"name\": \"my-db-secret\", \"project\": \"my-project\"} when secretManager is set.",
      example = "{\"name\": \"my-db-secret\", \"project\": \"my-project\"}")
  String getPassword();

  @TemplateParameter.Text(
      order = 12,
      name = "secretManager",
      optional = true,
      description = "Secret manager for fetching the AlloyDB password.",
      helpText =
          "Secret manager used to resolve the password secret specification. Available options: GoogleCloudSecretManager, GoogleCloudHsmGeneratedSecretManager. If unset, no secret manager is used and password is treated as a plain password.",
      example = "GoogleCloudSecretManager")
  String getSecretManager();

  @TemplateParameter.Text(
      order = 13,
      name = "query",
      optional = true,
      description = "AlloyDB SQL insert statement with pgvector cast.",
      helpText =
          "Parameterized INSERT statement writing source columns and pgvector embeddings into AlloyDB (using ?::vector to cast the embedding array into a pgvector column). Must contain one ? placeholder per input column, in schema order, with embedding last.",
      example = "INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)")
  @Default.String("INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)")
  String getQuery();

  @TemplateParameter.Text(
      order = 14,
      name = "connectionProperties",
      optional = true,
      description = "JDBC connection properties.",
      helpText = "A semicolon-separated list of key-value pairs for the JDBC connection.",
      example = "connectTimeout=30")
  String getConnectionProperties();

  @TemplateParameter.Integer(
      order = 15,
      name = "batchSize",
      optional = true,
      description = "The number of records to group for each write operation.",
      helpText = "The number of records to group together for each write.",
      example = "1000")
  @Default.Integer(1000)
  Integer getBatchSize();

  @TemplateParameter.Boolean(
      order = 16,
      name = "autoSharding",
      optional = true,
      description = "If true, enables using a dynamically determined number of shards to write.",
      helpText = "If true, a dynamic number of shards will be used for writing.",
      example = "False")
  Boolean getAutoSharding();
}
