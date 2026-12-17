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
    name = "GCS_CSV_To_BigQuery_Image_Embeddings_Yaml",
    category = TemplateCategory.BATCH,
    type = Template.TemplateType.YAML,
    displayName = "CSV files on Cloud Storage to BigQuery Image Embeddings (YAML)",
    description =
        "The CSV files on Cloud Storage to BigQuery Image Embeddings template is a batch pipeline that reads catalog CSV records containing Cloud Storage image URIs (image_gcs_uri), generates visual semantic embeddings via Vertex AI MLTransform, and writes preserved columns and embedding vectors to BigQuery while routing mapping and write errors to BigQuery dead-letter tables.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "GcsCsvToBigQueryImageEmbeddings.yaml",
    filesToCopy = {
      "main.py",
      "requirements.txt",
      "options/csv_options.yaml",
      "options/ml_options.yaml",
      "options/bigquery_options.yaml"
    },
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The input CSV files must exist on Cloud Storage with a header row including an image_gcs_uri column pointing to accessible Cloud Storage images.",
      "The Vertex AI API must be enabled and accessible to the Dataflow worker service account.",
      "The target BigQuery dataset must exist.",
      "The Cloud Storage artifact location must be a fresh path for each run."
    },
    streaming = false,
    hidden = false)
public interface GcsCsvToBigQueryImageEmbeddingsYaml {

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
      name = "embeddingModelName",
      optional = true,
      description = "Vertex AI multimodal embedding model name.",
      helpText =
          "The pretrained Vertex AI multimodal embedding model name used to generate image embeddings.",
      example = "multimodalembedding@001")
  @Default.String("multimodalembedding@001")
  String getEmbeddingModelName();

  @TemplateParameter.Integer(
      order = 7,
      name = "dimension",
      optional = true,
      description = "Output image embedding vector dimension.",
      helpText =
          "The length of the generated image embedding vector. Must be one of 128, 256, 512, or 1408.",
      example = "512")
  @Default.Integer(512)
  Integer getDimension();

  @TemplateParameter.Text(
      order = 8,
      name = "gcpProject",
      optional = true,
      description = "Google Cloud project for Vertex AI API calls.",
      helpText =
          "The Google Cloud project ID used to invoke the Vertex AI Multimodal Embeddings API. Defaults to the pipeline project if omitted.",
      example = "my-gcp-project")
  String getGcpProject();

  @TemplateParameter.Text(
      order = 9,
      name = "gcpLocation",
      optional = true,
      description = "Google Cloud region for Vertex AI API calls.",
      helpText = "The Vertex AI region used for embedding generation, such as us-central1.",
      example = "us-central1")
  @Default.String("us-central1")
  String getGcpLocation();

  @TemplateParameter.Text(
      order = 10,
      name = "table",
      optional = false,
      description = "BigQuery table",
      helpText =
          "BigQuery table location to write the output to or read from. The name  should be in the format <project>:<dataset>.<table_name>. For write,  the table's schema must match input objects.",
      example = "my-project:my_dataset.my_table")
  @Validation.Required
  String getTable();

  @TemplateParameter.Text(
      order = 11,
      name = "createDisposition",
      optional = true,
      description = "How to create",
      helpText =
          "Specifies whether a table should be created if it does not exist.  Valid inputs are 'CREATE_NEVER' and 'CREATE_IF_NEEDED'.",
      example = "CREATE_NEVER")
  @Default.String("CREATE_NEVER")
  String getCreateDisposition();

  @TemplateParameter.Text(
      order = 12,
      name = "writeDisposition",
      optional = true,
      description = "How to write",
      helpText =
          "How to specify if a write should append to an existing table, replace the table, or verify that the table is empty. Note that the dataset being written to must already exist. Unbounded collections can only be written using 'WRITE_EMPTY' or 'WRITE_APPEND'.",
      example = "WRITE_APPEND")
  @Default.String("WRITE_APPEND")
  String getWriteDisposition();

  @TemplateParameter.Integer(
      order = 13,
      name = "numStreams",
      optional = true,
      description = "Number of streams for BigQuery Storage Write API",
      helpText =
          "Number of streams defines the parallelism of the BigQueryIO’s Write  transform and roughly corresponds to the number of Storage Write API’s  streams which will be used by the pipeline. See https://cloud.google.com/blog/products/data-analytics/streaming-data-into-bigquery-using-storage-write-api for the recommended values. The default value is 1.",
      example = "1")
  @Default.Integer(1)
  Integer getNumStreams();

  @TemplateParameter.Text(
      order = 14,
      name = "mapFieldsErrorTable",
      optional = false,
      description = "BigQuery dead-letter table for image loading errors.",
      helpText =
          "BigQuery table spec (project:dataset.table) to receive errors from the MapToFields image-loading step.",
      example = "my-project:my_dataset.image_load_errors")
  @Validation.Required
  String getMapFieldsErrorTable();

  @TemplateParameter.Text(
      order = 15,
      name = "bigqueryWriteErrorTable",
      optional = false,
      description = "BigQuery dead-letter table for BigQuery write errors.",
      helpText =
          "BigQuery table spec (project:dataset.table) to receive rows that failed to write to the main BigQuery output table.",
      example = "my-project:my_dataset.bigquery_write_errors")
  @Validation.Required
  String getBigqueryWriteErrorTable();
}
