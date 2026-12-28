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
    name = "Iceberg_Cdc_To_Bigtable_Yaml",
    category = TemplateCategory.STREAMING,
    type = Template.TemplateType.YAML,
    displayName = "Iceberg CDC to Bigtable (YAML)",
    description =
        "The Iceberg CDC to Bigtable template is a streaming pipeline that continuously reads row-level changes from an Iceberg table, executes a user-defined mapping, and writes the resulting mutations to Bigtable. The change type of each record is available to the mapping as the _change_type field, and UPDATE_BEFORE records are dropped. Any errors which occur in the transformation of the data are written to Cloud Storage in JSON format.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "IcebergCdcToBigtable.yaml",
    filesToCopy = {
      "main.py",
      "requirements.txt",
      "options/iceberg_options.yaml",
      "options/maptofields_options.yaml",
      "options/windowinto_options.yaml",
      "options/bigtable_options.yaml",
      "options/json_options.yaml"
    },
    documentation =
        "https://cloud.google.com/dataflow/docs/guides/templates/provided-yaml/iceberg-cdc-to-bigtable",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The input Iceberg table must exist and be accessible through the provided catalog.",
      "The output Bigtable table must exist.",
      "The Cloud Storage directory for error records must be accessible."
    },
    streaming = true,
    hidden = false)
public interface IcebergCdcToBigtableYaml {

  @TemplateParameter.Text(
      order = 1,
      name = "table",
      optional = false,
      description = "A fully-qualified table identifier.",
      helpText = "A fully-qualified table identifier, e.g., my_dataset.my_table.",
      example = "my_dataset.my_table")
  @Validation.Required
  String getTable();

  @TemplateParameter.Text(
      order = 2,
      name = "catalogName",
      optional = false,
      description = "Name of the catalog containing the table.",
      helpText = "The name of the Iceberg catalog that contains the table.",
      example = "my_hadoop_catalog")
  @Validation.Required
  String getCatalogName();

  @TemplateParameter.Text(
      order = 3,
      name = "catalogProperties",
      optional = false,
      description = "Properties used to set up the Iceberg catalog.",
      helpText = "A map of properties for setting up the Iceberg catalog.",
      example = "{\"type\": \"hadoop\", \"warehouse\": \"gs://your-bucket/warehouse\"}")
  @Validation.Required
  String getCatalogProperties();

  @TemplateParameter.Text(
      order = 4,
      name = "configProperties",
      optional = true,
      description = "Properties passed to the Hadoop Configuration.",
      helpText = "A map of properties to pass to the Hadoop Configuration.",
      example = "{\"fs.gs.impl\": \"com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem\"}")
  String getConfigProperties();

  @TemplateParameter.Text(
      order = 5,
      name = "drop",
      optional = true,
      description = "A list of field names to drop from the input record before writing.",
      helpText = "A list of field names to drop. Mutually exclusive with 'keep' and 'only'.",
      example = "[\"field_to_drop_1\", \"field_to_drop_2\"]")
  String getDrop();

  @TemplateParameter.Text(
      order = 6,
      name = "keep",
      optional = true,
      description = "A list of field names to keep in the input record.",
      helpText = "A list of field names to keep. Mutually exclusive with 'drop' and 'only'.",
      example = "[\"field_to_keep_1\", \"field_to_keep_2\"]")
  String getKeep();

  @TemplateParameter.Text(
      order = 7,
      name = "filter",
      optional = true,
      description = "An optional filter expression to apply to the input records.",
      helpText = "A filter expression to apply to records from the Iceberg table.",
      example = "age > 18")
  String getFilter();

  @TemplateParameter.Text(
      order = 8,
      name = "startingStrategy",
      optional = true,
      description = "The starting strategy of the changelog read.",
      helpText =
          "Where to start reading changes from. Valid values are 'earliest' and 'latest'. Defaults to 'latest' for streaming pipelines.",
      example = "earliest")
  @Default.String("latest")
  String getStartingStrategy();

  @TemplateParameter.Integer(
      order = 9,
      name = "pollIntervalSeconds",
      optional = true,
      description = "The interval in seconds at which to poll for new snapshots.",
      helpText =
          "The interval in seconds at which the source polls the table for new snapshots. Defaults to 60 seconds.",
      example = "60")
  @Default.Integer(60)
  Integer getPollIntervalSeconds();

  @TemplateParameter.Text(
      order = 10,
      name = "language",
      optional = true,
      description = "Language used to define the expressions.",
      helpText =
          "The language used to define (and execute) the expressions and/or  callables in fields. Defaults to python.",
      example = "python")
  @Default.String("python")
  String getLanguage();

  @TemplateParameter.Text(
      order = 11,
      name = "fields",
      optional = false,
      description = "Field mapping configuration",
      helpText =
          "The output fields to compute, each mapping to the expression or callable that creates them. When writing to Bigtable, the expected mutation schema fields are: 'key' (bytes), 'type' (string: 'SetCell', 'DeleteFromColumn', 'DeleteFromFamily', or 'DeleteFromRow'), 'family_name' (string), 'column_qualifier' (bytes), 'value' (bytes), and 'timestamp_micros' (integer, optional; defaults to -1 for current Bigtable server time).",
      example =
          "{\"key\": {\"expression\": \"key.encode('utf-8')\", \"output_type\": \"bytes\"}, \"type\": {\"expression\": \"'SetCell'\", \"output_type\": \"string\"}, \"family_name\": {\"expression\": \"'cf1'\", \"output_type\": \"string\"}, \"column_qualifier\": {\"expression\": \"b'cq1'\", \"output_type\": \"bytes\"}, \"value\": {\"expression\": \"value.encode('utf-8')\", \"output_type\": \"bytes\"}, \"timestamp_micros\": {\"expression\": \"timestamp_micros\", \"output_type\": \"integer\"}}")
  @Validation.Required
  String getFields();

  @TemplateParameter.Boolean(
      order = 12,
      name = "append",
      optional = true,
      description = "Whether to append the created fields to the set of fields already present.",
      helpText =
          "Whether to append the created fields to the set of fields already present, outputting a union of both the new fields and the original fields for each record. Defaults to false.",
      example = "false")
  @Default.Boolean(false)
  Boolean getAppend();

  @TemplateParameter.Text(
      order = 13,
      name = "dropFields",
      optional = true,
      description = "List of fields from the original record to exclude when append is true.",
      helpText =
          "If append is true, enumerates a subset of fields from the original record that should not be kept.",
      example = "[\"field_to_drop_1\", \"field_to_drop_2\"]")
  String getDropFields();

  @TemplateParameter.Text(
      order = 14,
      name = "dependencies",
      optional = true,
      description = "Extra dependencies needed for user-defined functions.",
      helpText =
          "An optional list of extra dependencies that are needed for these UDFs. The interpretation of these strings is language-dependent.",
      example = "[\"pkg1==1.0.0\"]")
  String getDependencies();

  @TemplateParameter.Text(
      order = 15,
      name = "windowing",
      optional = false,
      description = "Windowing options",
      helpText =
          "Windowing options - see https://beam.apache.org/documentation/sdks/yaml/#windowing",
      example = "{\"type\": \"fixed\", \"size\": \"10s\"}")
  @Validation.Required
  String getWindowing();

  @TemplateParameter.Text(
      order = 16,
      name = "projectId",
      optional = false,
      description = "Bigtable project ID",
      helpText = "The Google Cloud project ID of the Bigtable instance.",
      example = "my-gcp-project")
  @Validation.Required
  String getProjectId();

  @TemplateParameter.Text(
      order = 17,
      name = "instanceId",
      optional = false,
      description = "Bigtable instance ID",
      helpText = "The Bigtable instance ID.",
      example = "my-bigtable-instance")
  @Validation.Required
  String getInstanceId();

  @TemplateParameter.Text(
      order = 18,
      name = "tableId",
      optional = false,
      description = "Bigtable output table",
      helpText = "Bigtable table ID to write the output to.",
      example = "my-bigtable-table")
  @Validation.Required
  String getTableId();

  @TemplateParameter.Text(
      order = 19,
      name = "errorPath",
      optional = false,
      description = "Output path for error records.",
      helpText = "The Cloud Storage path where failed records will be written in JSON format.",
      example = "gs://your-bucket/errors/error.json")
  @Validation.Required
  String getErrorPath();
}
