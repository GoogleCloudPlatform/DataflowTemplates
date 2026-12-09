
CSV files on Cloud Storage to AlloyDB Embeddings (YAML) template
---
The CSV files on Cloud Storage to AlloyDB Embeddings template is a batch pipeline
that reads text records from Cloud Storage CSV files, generates dense text
embeddings using SentenceTransformerEmbeddings in MLTransform, and writes
preserved source columns and pgvector embeddings to AlloyDB.



:bulb: This is a generated documentation based
on [Metadata Annotations](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/contributor-docs/code-contributions.md#metadata-annotations)
. Do not change this file directly.

## Parameters

### Required parameters

* **csvPath**: The Cloud Storage path or file pattern to the CSV file(s) to read. For example: gs://my-bucket/path/*.csv.
* **artifactLocation**: A fresh Cloud Storage directory path where MLTransform writes its artifacts (for example, attributes.json). Each run must use a fresh path because MLTransform fails if attributes.json already exists. For example, `gs://your-bucket/ml-artifacts/run-001`.
* **jdbcUrl**: The PostgreSQL JDBC connection URL for the target AlloyDB instance (reachable over VPC Private IP or via the AlloyDB Auth Proxy SocketFactory). For example, `jdbc:postgresql://your-alloydb-host:5432/your-db`.

### Optional parameters

* **delimiter**: A single character string used to separate fields, e.g. ',' or '	'. Defaults to ','.
* **comment**: A single character string indicating that the remainder of the line should not be parsed, e.g. '#'. For example, `#`.
* **filenameColumn**: If not None, the name of the column to add to each record, containing the filename of the source file. For example, `source_file`.
* **textColumn**: Name of the input column containing text to copy into the embedding column prior to MLTransform so the original text column is preserved. For example, `text_content`. Defaults to: text_content.
* **embeddingModelName**: The Hugging Face Hub model identifier compatible with sentence-transformers used to generate text embeddings. For example, `Qwen/Qwen3-Embedding-0.6B`. Defaults to: Qwen/Qwen3-Embedding-0.6B.
* **largeModel**: If true, shares a single loaded SentenceTransformer model across processes on each worker to reduce memory pressure for large models. For example, `True`.
* **username**: The database username for authenticating to AlloyDB. For example, `postgres`.
* **password**: Plain database password when secretManager is unset, or a Secret Manager JSON specification such as {"name": "my-db-secret", "project": "my-project"} when secretManager is set. For example, `{"name": "my-db-secret", "project": "my-project"}`.
* **secretManager**: Secret manager used to resolve the password secret specification. Available options: GoogleCloudSecretManager, GoogleCloudHsmGeneratedSecretManager. If unset, no secret manager is used and password is treated as a plain password. For example, `GoogleCloudSecretManager`.
* **query**: Parameterized INSERT statement writing source columns and pgvector embeddings into AlloyDB (using ?::vector to cast the embedding array into a pgvector column). Must contain one ? placeholder per input column, in schema order, with embedding last. For example, `INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)`. Defaults to: INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector).
* **connectionProperties**: A semicolon-separated list of key-value pairs for the JDBC connection. For example, `connectTimeout=30`.
* **batchSize**: The number of records to group together for each write. For example, `1000`. Defaults to: 1000.
* **autoSharding**: If true, a dynamic number of shards will be used for writing. For example, `False`.



## Getting Started

### Requirements

* Java 17
* Maven
* [gcloud CLI](https://cloud.google.com/sdk/gcloud), and execution of the
  following commands:
  * `gcloud auth login`
  * `gcloud auth application-default login`

:star2: Those dependencies are pre-installed if you use Google Cloud Shell!

[![Open in Cloud Shell](http://gstatic.com/cloudssh/images/open-btn.svg)](https://console.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https%3A%2F%2Fgithub.com%2FGoogleCloudPlatform%2FDataflowTemplates.git&cloudshell_open_in_editor=yaml/src/main/java/com/google/cloud/teleport/templates/yaml/GcsCsvToAlloyDBEmbeddingsYaml.java)

### Templates Plugin

This README provides instructions using
the [Templates Plugin](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/contributor-docs/code-contributions.md#templates-plugin).

#### Validating the Template

This template has a validation command that is used to check code quality.

```shell
mvn clean install -PtemplatesValidate \
-DskipTests -am \
-pl yaml
```

### Building Template

This template is a Flex Template, meaning that the pipeline code will be
containerized and the container will be executed on Dataflow. Please
check [Use Flex Templates](https://cloud.google.com/dataflow/docs/guides/templates/using-flex-templates)
and [Configure Flex Templates](https://cloud.google.com/dataflow/docs/guides/templates/configuring-flex-templates)
for more information.

#### Staging the Template

If the plan is to just stage the template (i.e., make it available to use) by
the `gcloud` command or Dataflow "Create job from template" UI,
the `-PtemplatesStage` profile should be used:

```shell
export PROJECT=<my-project>
export BUCKET_NAME=<bucket-name>
export ARTIFACT_REGISTRY_REPO=<region>-docker.pkg.dev/$PROJECT/<repo>

mvn clean package -PtemplatesStage  \
-DskipTests \
-DprojectId="$PROJECT" \
-DbucketName="$BUCKET_NAME" \
-DartifactRegistry="$ARTIFACT_REGISTRY_REPO" \
-DstagePrefix="templates" \
-DtemplateName="GCS_CSV_To_AlloyDB_Embeddings_Yaml" \
-f yaml
```

The `-DartifactRegistry` parameter can be specified to set the artifact registry repository of the Flex Templates image.
If not provided, it defaults to `gcr.io/<project>`.

The command should build and save the template to Google Cloud, and then print
the complete location on Cloud Storage:

```
Flex Template was staged! gs://<bucket-name>/templates/flex/GCS_CSV_To_AlloyDB_Embeddings_Yaml
```

The specific path should be copied as it will be used in the following steps.

#### Running the Template

**Using the staged template**:

You can use the path above run the template (or share with others for execution).

To start a job with the template at any time using `gcloud`, you are going to
need valid resources for the required parameters.

Provided that, the following command line can be used:

```shell
export PROJECT=<my-project>
export BUCKET_NAME=<bucket-name>
export REGION=us-central1
export TEMPLATE_SPEC_GCSPATH="gs://$BUCKET_NAME/templates/flex/GCS_CSV_To_AlloyDB_Embeddings_Yaml"

### Required
export CSV_PATH=<csvPath>
export ARTIFACT_LOCATION=<artifactLocation>
export JDBC_URL=<jdbcUrl>

### Optional
export DELIMITER=<delimiter>
export COMMENT=<comment>
export FILENAME_COLUMN=<filenameColumn>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=Qwen/Qwen3-Embedding-0.6B
export LARGE_MODEL=<largeModel>
export USERNAME=<username>
export PASSWORD=<password>
export SECRET_MANAGER=<secretManager>
export QUERY="INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)"
export CONNECTION_PROPERTIES=<connectionProperties>
export BATCH_SIZE=1000
export AUTO_SHARDING=<autoSharding>

gcloud dataflow flex-template run "gcs-csv-to-alloydb-embeddings-yaml-job" \
  --project "$PROJECT" \
  --region "$REGION" \
  --template-file-gcs-location "$TEMPLATE_SPEC_GCSPATH" \
  --parameters "csvPath=$CSV_PATH" \
  --parameters "delimiter=$DELIMITER" \
  --parameters "comment=$COMMENT" \
  --parameters "filenameColumn=$FILENAME_COLUMN" \
  --parameters "artifactLocation=$ARTIFACT_LOCATION" \
  --parameters "textColumn=$TEXT_COLUMN" \
  --parameters "embeddingModelName=$EMBEDDING_MODEL_NAME" \
  --parameters "largeModel=$LARGE_MODEL" \
  --parameters "jdbcUrl=$JDBC_URL" \
  --parameters "username=$USERNAME" \
  --parameters "password=$PASSWORD" \
  --parameters "secretManager=$SECRET_MANAGER" \
  --parameters "query=$QUERY" \
  --parameters "connectionProperties=$CONNECTION_PROPERTIES" \
  --parameters "batchSize=$BATCH_SIZE" \
  --parameters "autoSharding=$AUTO_SHARDING"
```

For more information about the command, please check:
https://cloud.google.com/sdk/gcloud/reference/dataflow/flex-template/run


**Using the plugin**:

Instead of just generating the template in the folder, it is possible to stage
and run the template in a single command. This may be useful for testing when
changing the templates.

```shell
export PROJECT=<my-project>
export BUCKET_NAME=<bucket-name>
export REGION=us-central1

### Required
export CSV_PATH=<csvPath>
export ARTIFACT_LOCATION=<artifactLocation>
export JDBC_URL=<jdbcUrl>

### Optional
export DELIMITER=<delimiter>
export COMMENT=<comment>
export FILENAME_COLUMN=<filenameColumn>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=Qwen/Qwen3-Embedding-0.6B
export LARGE_MODEL=<largeModel>
export USERNAME=<username>
export PASSWORD=<password>
export SECRET_MANAGER=<secretManager>
export QUERY="INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)"
export CONNECTION_PROPERTIES=<connectionProperties>
export BATCH_SIZE=1000
export AUTO_SHARDING=<autoSharding>

mvn clean package -PtemplatesRun \
-DskipTests \
-DprojectId="$PROJECT" \
-DbucketName="$BUCKET_NAME" \
-Dregion="$REGION" \
-DjobName="gcs-csv-to-alloydb-embeddings-yaml-job" \
-DtemplateName="GCS_CSV_To_AlloyDB_Embeddings_Yaml" \
-Dparameters="csvPath=$CSV_PATH,delimiter=$DELIMITER,comment=$COMMENT,filenameColumn=$FILENAME_COLUMN,artifactLocation=$ARTIFACT_LOCATION,textColumn=$TEXT_COLUMN,embeddingModelName=$EMBEDDING_MODEL_NAME,largeModel=$LARGE_MODEL,jdbcUrl=$JDBC_URL,username=$USERNAME,password=$PASSWORD,secretManager=$SECRET_MANAGER,query=$QUERY,connectionProperties=$CONNECTION_PROPERTIES,batchSize=$BATCH_SIZE,autoSharding=$AUTO_SHARDING" \
-f yaml
```

## Terraform

Dataflow supports the utilization of Terraform to manage template jobs,
see [dataflow_flex_template_job](https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/dataflow_flex_template_job).

Terraform modules have been generated for most templates in this repository. This includes the relevant parameters
specific to the template. If available, they may be used instead of
[dataflow_flex_template_job](https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/dataflow_flex_template_job)
directly.

To use the autogenerated module, execute the standard
[terraform workflow](https://developer.hashicorp.com/terraform/intro/core-workflow):

```shell
cd yaml/terraform/GCS_CSV_To_AlloyDB_Embeddings_Yaml
terraform init
terraform apply
```

To use
[dataflow_flex_template_job](https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/dataflow_flex_template_job)
directly:

```terraform
provider "google-beta" {
  project = var.project
}
variable "project" {
  default = "<my-project>"
}
variable "region" {
  default = "us-central1"
}

resource "google_dataflow_flex_template_job" "gcs_csv_to_alloydb_embeddings_yaml" {

  provider          = google-beta
  container_spec_gcs_path = "gs://dataflow-templates-${var.region}/latest/flex/GCS_CSV_To_AlloyDB_Embeddings_Yaml"
  name              = "gcs-csv-to-alloydb-embeddings-yaml"
  region            = var.region
  parameters        = {
    csvPath = "<csvPath>"
    artifactLocation = "<artifactLocation>"
    jdbcUrl = "<jdbcUrl>"
    # delimiter = "<delimiter>"
    # comment = "<comment>"
    # filenameColumn = "<filenameColumn>"
    # textColumn = "text_content"
    # embeddingModelName = "Qwen/Qwen3-Embedding-0.6B"
    # largeModel = "<largeModel>"
    # username = "<username>"
    # password = "<password>"
    # secretManager = "<secretManager>"
    # query = ""INSERT INTO document_embeddings (text_content, embedding) VALUES (?, ?::vector)""
    # connectionProperties = "<connectionProperties>"
    # batchSize = "1000"
    # autoSharding = "<autoSharding>"
  }
}
```
