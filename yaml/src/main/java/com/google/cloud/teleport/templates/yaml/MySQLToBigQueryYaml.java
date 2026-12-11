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
    name = "MySQL_To_BigQuery_Yaml",
    category = TemplateCategory.BATCH,
    type = Template.TemplateType.YAML,
    displayName = "MySQL to BigQuery (YAML)",
    description =
        "The MySQL to BigQuery template is a batch pipeline that copies data from a MySQL table into an existing BigQuery table. This pipeline uses JDBC to connect to MySQL.",
    flexContainerName = "pipeline-yaml",
    yamlTemplateFile = "MySQLToBigQuery.yaml",
    filesToCopy = {
      "main.py",
      "requirements.txt",
      "options/mysql_options.yaml",
      "options/bigquery_options.yaml"
    },
    documentation = "",
    contactInformation = "https://cloud.google.com/support",
    requirements = {
      "The MySQL instance and table must exist and be accessible from Dataflow workers.",
      "The target BigQuery dataset and table must exist."
    },
    streaming = false,
    hidden = false)
public interface MySQLToBigQueryYaml {

  @TemplateParameter.Text(
      order = 1,
      name = "jdbcUrl",
      optional = false,
      description = "Connection URL for the JDBC source/sink.",
      helpText = "The JDBC connection URL.",
      example = "jdbc:mysql://your-host:3306/your-db")
  @Validation.Required
  String getJdbcUrl();

  @TemplateParameter.Text(
      order = 2,
      name = "username",
      optional = true,
      description = "Username for the JDBC connection.",
      helpText = "The database username.",
      example = "my_user")
  String getUsername();

  @TemplateParameter.Password(
      order = 3,
      name = "password",
      optional = true,
      description = "Password for the JDBC connection or Secret Manager JSON spec.",
      helpText =
          "The database password. Can be specified as a plain password when secretManager is unset, or as a Secret Manager JSON specification such as {\"name\": \"my-db-secret\", \"project\": \"my-project\"} when secretManager is set.",
      example = "my_secret_password")
  String getPassword();

  @TemplateParameter.Text(
      order = 4,
      name = "connectionProperties",
      optional = true,
      description = "JDBC connection properties.",
      helpText = "A semicolon-separated list of key-value pairs for the JDBC connection.",
      example = "key1=value1;key2=value2")
  String getConnectionProperties();

  @TemplateParameter.Text(
      order = 5,
      name = "connectionInitSql",
      optional = true,
      description = "A list of SQL statements to execute upon connection initialization.",
      helpText = "A list of SQL statements to execute when a new connection is established.",
      example = "[\"SET TIME ZONE UTC\"]")
  String getConnectionInitSql();

  @TemplateParameter.Text(
      order = 6,
      name = "secretManager",
      optional = true,
      description = "Secret manager to use for fetching secret values.",
      helpText =
          "Secret manager to use for fetching secret values. Available options: GoogleCloudSecretManager, GoogleCloudHsmGeneratedSecretManager. If unset, no secret manager is used and password is treated as a plain password.",
      example = "GoogleCloudSecretManager")
  String getSecretManager();

  @TemplateParameter.Text(
      order = 7,
      name = "location",
      optional = true,
      description = "The name of the table to read from.",
      helpText = "The name of the database table to read data from.",
      example = "public.my_table")
  String getLocation();

  @TemplateParameter.Text(
      order = 8,
      name = "readQuery",
      optional = true,
      description = "The SQL query to execute for reading data.",
      helpText = "The SQL query to execute on the source to extract data.",
      example = "SELECT * FROM my_table WHERE status = 'active'")
  String getReadQuery();

  @TemplateParameter.Text(
      order = 9,
      name = "partitionColumn",
      optional = true,
      description = "The name of a numeric column to be used for partitioning.",
      helpText = "The name of a numeric column that will be used for partitioning the data.",
      example = "id")
  String getPartitionColumn();

  @TemplateParameter.Integer(
      order = 10,
      name = "numPartitions",
      optional = true,
      description = "The number of partitions to divide the data into.",
      helpText = "The number of partitions to create for parallel reading.",
      example = "10")
  Integer getNumPartitions();

  @TemplateParameter.Integer(
      order = 11,
      name = "fetchSize",
      optional = true,
      description = "The number of rows to fetch from the database at a time.",
      helpText =
          "The number of rows to fetch per database call. It should ONLY be used if the default value throws memory errors.",
      example = "50000")
  Integer getFetchSize();

  @TemplateParameter.Boolean(
      order = 12,
      name = "disableAutoCommit",
      optional = true,
      description = "Whether to disable auto-commit on read.",
      helpText =
          "Whether to disable auto-commit on read. Required for some databases like Postgres.",
      example = "True")
  Boolean getDisableAutoCommit();

  @TemplateParameter.Boolean(
      order = 13,
      name = "outputParallelization",
      optional = true,
      description = "Whether to reshuffle the PCollection to distribute results to all workers.",
      helpText = "If true, the resulting PCollection will be reshuffled.",
      example = "True")
  Boolean getOutputParallelization();

  @TemplateParameter.Text(
      order = 14,
      name = "table",
      optional = false,
      description = "BigQuery table",
      helpText =
          "BigQuery table location to write the output to or read from. The name  should be in the format <project>:<dataset>.<table_name>. For write,  the table's schema must match input objects.",
      example = "my-project:my_dataset.my_table")
  @Validation.Required
  String getTable();

  @TemplateParameter.Text(
      order = 15,
      name = "createDisposition",
      optional = true,
      description = "How to create",
      helpText =
          "Specifies whether a table should be created if it does not exist.  Valid inputs are 'CREATE_NEVER' and 'CREATE_IF_NEEDED'.",
      example = "CREATE_NEVER")
  @Default.String("CREATE_NEVER")
  String getCreateDisposition();

  @TemplateParameter.Text(
      order = 16,
      name = "writeDisposition",
      optional = true,
      description = "How to write",
      helpText =
          "How to specify if a write should append to an existing table, replace the table, or verify that the table is empty. Note that the dataset being written to must already exist. Unbounded collections can only be written using 'WRITE_EMPTY' or 'WRITE_APPEND'.",
      example = "WRITE_APPEND")
  @Default.String("WRITE_APPEND")
  String getWriteDisposition();

  @TemplateParameter.Integer(
      order = 17,
      name = "numStreams",
      optional = true,
      description = "Number of streams for BigQuery Storage Write API",
      helpText =
          "Number of streams defines the parallelism of the BigQueryIO’s Write  transform and roughly corresponds to the number of Storage Write API’s  streams which will be used by the pipeline. See https://cloud.google.com/blog/products/data-analytics/streaming-data-into-bigquery-using-storage-write-api for the recommended values. The default value is 1.",
      example = "1")
  @Default.Integer(1)
  Integer getNumStreams();
}
