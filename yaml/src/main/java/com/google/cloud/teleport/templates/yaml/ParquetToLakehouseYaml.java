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
import org.apache.beam.sdk.options.Validation;

@Template(
    name = "Parquet_To_Lakehouse_Yaml",
    category = TemplateCategory.BATCH,
    type = Template.TemplateType.YAML,
    displayName = "Parquet files to Lakehouse",
    description =
        "The Parquet files to Lakehouse template is a batch pipeline that matches Parquet files, optionally copies them to Google Cloud Storage, and adds them to a Lakehouse table.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "ParquetToLakehouse.yaml",
    filesToCopy = {"main.py", "requirements.txt", "options/lakehouse_options.yaml"},
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The Input Parquet files must exist and be accessible.",
      "The Output Lakehouse table must exist or be created, and the warehouse must be accessible."
    },
    streaming = false,
    hidden = false)
public interface ParquetToLakehouseYaml {

  @TemplateParameter.Text(
      order = 1,
      name = "filePattern",
      optional = false,
      description = "Input file pattern for Parquet files.",
      helpText =
          "A file pattern (glob) matching the input Parquet files to add to the Lakehouse table.",
      example = "gs://your-bucket/path/*.parquet")
  @Validation.Required
  String getFilePattern();

  @TemplateParameter.Text(
      order = 2,
      name = "gcsFilePath",
      optional = true,
      description = "Optional destination GCS directory path to copy files to.",
      helpText =
          "An optional Google Cloud Storage directory path to copy the matched Parquet files into before registering them in the Lakehouse table. This will not be used if the files are already in GCS.",
      example = "gs://your-bucket/warehouse/data/")
  String getGcsFilePath();

  @TemplateParameter.Text(
      order = 3,
      name = "lakehouseTable",
      optional = false,
      description = "A fully-qualified table identifier.",
      helpText = "A fully-qualified table identifier, e.g., my_dataset.my_table.",
      example = "my_dataset.my_table")
  @Validation.Required
  String getLakehouseTable();

  @TemplateParameter.Text(
      order = 4,
      name = "lakehouseCatalogProperties",
      optional = true,
      description = "Properties used to set up the Lakehouse catalog.",
      helpText = "A map of properties for setting up the Lakehouse catalog.",
      example = "{\"type\": \"hadoop\", \"warehouse\": \"gs://your-bucket/warehouse\"}")
  String getLakehouseCatalogProperties();

  @TemplateParameter.Text(
      order = 5,
      name = "lakehouseConfigProperties",
      optional = true,
      description = "Properties passed to the Hadoop Configuration.",
      helpText = "A map of properties to pass to the Hadoop Configuration.",
      example = "{\"fs.gs.impl\": \"com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem\"}")
  String getLakehouseConfigProperties();

  @TemplateParameter.Text(
      order = 6,
      name = "lakehousePartitionFields",
      optional = true,
      description = "Fields used to create a partition spec for new tables.",
      helpText = "A list of fields and transforms for partitioning, e.g., ['day(ts)', 'category'].",
      example = "[\"day(ts)\", \"bucket(id, 4)\"]")
  String getLakehousePartitionFields();

  @TemplateParameter.Text(
      order = 7,
      name = "lakehouseTableProperties",
      optional = true,
      description = "Lakehouse table properties to be set on table creation.",
      helpText = "A map of Lakehouse table properties to set when the table is created.",
      example = "{\"commit.retry.num-retries\": \"2\"}")
  String getLakehouseTableProperties();

  @TemplateParameter.Text(
      order = 8,
      name = "lakehouseProjectId",
      optional = true,
      description = "The Google Cloud project ID for the Lakehouse catalog.",
      helpText =
          "The Google Cloud project ID used for the default BigLake Iceberg REST catalog when lakehouseCatalogProperties is not provided.",
      example = "your-project-id")
  String getLakehouseProjectId();

  @TemplateParameter.Text(
      order = 9,
      name = "lakehouseSchemaEvolutionOptions",
      optional = true,
      description = "Allowed schema evolution changes when adding files.",
      helpText =
          "A list of allowed table schema changes (ALLOW_FIELD_ADDITION, ALLOW_FIELD_RELAXATION, ALLOW_TYPE_PROMOTION) when adding Parquet files in batch jobs.",
      example = "[\"ALLOW_FIELD_ADDITION\"]")
  String getLakehouseSchemaEvolutionOptions();

  @TemplateParameter.Text(
      order = 10,
      name = "lakehouseRequiredColumns",
      optional = true,
      description = "Columns that must be present and non-null in added files.",
      helpText =
          "A list of column names (using dotted paths for nested fields) that must always be present and non-null when schema evolution is enabled.",
      example = "[\"id\", \"address.city\"]")
  String getLakehouseRequiredColumns();

  @TemplateParameter.Text(
      order = 11,
      name = "lakehouseIncompatibleSchemaHandling",
      optional = true,
      description = "How to handle files whose schema is incompatible with the table.",
      helpText =
          "Behavior when a file schema cannot be made compatible with the table (FAIL_PIPELINE or ROUTE_TO_ERRORS).",
      example = "FAIL_PIPELINE")
  String getLakehouseIncompatibleSchemaHandling();

  @TemplateParameter.Text(
      order = 12,
      name = "lakehouseUnverifiableFileHandling",
      optional = true,
      description = "How to handle files whose schema cannot be checked.",
      helpText = "Behavior when a file schema cannot be verified (REJECT or ACCEPT).",
      example = "REJECT")
  String getLakehouseUnverifiableFileHandling();

  @TemplateParameter.Integer(
      order = 13,
      name = "lakehouseManifestFileSize",
      optional = true,
      description = "The number of data files per manifest.",
      helpText =
          "The number of data files to include per generated Iceberg manifest file (default 10,000 files).",
      example = "10000")
  Integer getLakehouseManifestFileSize();

  @TemplateParameter.Text(
      order = 14,
      name = "lakehouseSortFields",
      optional = true,
      description = "Fields used to set the table's sort order when creating new tables.",
      helpText =
          "Fields used to set the table's sort order, applied when the table is created. Each entry has the form '<term> [asc|desc] [nulls first|nulls last]', where <term> is a field name or one of the partition transforms (for example, 'bucket(col, 4)', 'day(ts)'). Direction defaults to ascending; null order defaults to nulls-first for ascending and nulls-last for descending. For more information on sort orders, please visit https://iceberg.apache.org/spec/#sort-orders.",
      example = "[\"id asc\", \"day(ts) desc nulls last\"]")
  String getLakehouseSortFields();

  @TemplateParameter.Text(
      order = 15,
      name = "lakehouseLocationPrefix",
      optional = true,
      description = "An optional location prefix for data files.",
      helpText =
          "A location prefix used by the catalog when registering data files in the Lakehouse table.",
      example = "gs://your-bucket/warehouse")
  String getLakehouseLocationPrefix();

  @TemplateParameter.Text(
      order = 16,
      name = "errorPath",
      optional = false,
      description = "Output path for error records.",
      helpText = "The Cloud Storage path where failed records will be written in JSON format.",
      example = "gs://your-bucket/errors/error.json")
  @Validation.Required
  String getErrorPath();
}
