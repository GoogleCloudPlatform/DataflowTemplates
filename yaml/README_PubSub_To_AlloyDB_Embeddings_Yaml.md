
Pub/Sub to AlloyDB Embeddings (YAML) template
---
The Pub/Sub to AlloyDB Embeddings template is a streaming pipeline that reads
JSON messages from a Pub/Sub subscription, generates text embeddings in real time
using Vertex AI MLTransform, and writes preserved source columns and pgvector
embeddings to AlloyDB while routing Pub/Sub parse errors to an AlloyDB
dead-letter table.



:bulb: This is a generated documentation based
on [Metadata Annotations](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/contributor-docs/code-contributions.md#metadata-annotations)
. Do not change this file directly.

## Parameters

### Required parameters

* **subscription**: Pub/Sub subscription to read the input from. For example, `projects/your-project-id/subscriptions/your-subscription-name`.
* **artifactLocation**: A fresh Cloud Storage directory path where MLTransform writes its artifacts (for example, attributes.json). Each run must use a fresh path because MLTransform fails if attributes.json already exists. For example, `gs://your-bucket/ml-artifacts/run-001`.
* **jdbcUrl**: The PostgreSQL JDBC connection URL for the target AlloyDB instance (reachable over VPC Private IP or via the AlloyDB Auth Proxy SocketFactory). For example, `jdbc:postgresql://your-alloydb-host:5432/your-db`.
* **alloydbErrorTable**: The AlloyDB table receiving flattened Pub/Sub parsing errors with columns raw_payload, error_message, and stack_trace. For example, `streaming_embeddings_errors`.

### Optional parameters

* **format**: The message format. One of: AVRO, JSON, PROTO, RAW, or STRING. For example, `JSON`. Defaults to: JSON.
* **schema**: A schema is required if data format is JSON, AVRO or PROTO. For JSON, this is a JSON schema. For AVRO and PROTO, this is the full schema definition. For example, `{"type": "object", "properties": {"field1": {"type": "string"}}}`.
* **attributes**: List of attribute keys whose values will be flattened into the output message as additional fields. For example, if the format is `raw` and attributes is `[a, b]` then this read will produce elements of the form `Row(payload=..., a=..., b=...)`. For example, `["attr1", "attr2"]`.
* **attributesMap**: Name of a field in which to store the full set of attributes associated with this message. For example, if the format is `raw` and `attributes_map` is set to `attrs` then this read will produce elements of the form `Row(payload=..., attrs=...)` where `attrs` is a Map type of string to string. If both `attributes` and `attributes_map` are set, the overlapping attribute values will be present in both the flattened structure and the attribute map. For example, `attrs`.
* **idAttribute**: The attribute on incoming Pub/Sub messages to use as a unique record identifier. When specified, the value of this attribute (which can be any string that uniquely identifies the record) will be used for deduplication of messages. If not provided, we cannot guarantee that no duplicate data will be delivered on the Pub/Sub stream. In this case, deduplication of the stream will be strictly best effort. For example, `id`.
* **timestampAttribute**: Message value to use as element timestamp. If None, uses message  publishing time as the timestamp. Timestamp values should be in one of two formats: 1). A numerical value representing the number of milliseconds since the Unix epoch. 2). A string in RFC 3339 format, UTC timezone. Example: ``2015-10-29T23:41:41.123Z``. The sub-second component of the timestamp is optional, and digits beyond the first three (i.e., time units smaller than milliseconds) may be ignored. For example, `timestamp`.
* **publishTimeField**: Field to add to output messages with the Pub/Sub message publish time. If None, no such field is added. For example, `publish_time`.
* **textColumn**: Name of the input column containing text to copy into the embedding column prior to MLTransform so the original text column is preserved. For example, `text_content`. Defaults to: text_content.
* **embeddingModelName**: The pretrained Vertex AI text embedding model name used to generate dense text embeddings. For example, `text-embedding-005`. Defaults to: text-embedding-005.
* **taskType**: The downstream task the Vertex AI text embeddings are optimized for. Valid values include RETRIEVAL_DOCUMENT, RETRIEVAL_QUERY, SEMANTIC_SIMILARITY, CLASSIFICATION, and CLUSTERING. For example, `RETRIEVAL_DOCUMENT`. Defaults to: RETRIEVAL_DOCUMENT.
* **gcpProject**: The Google Cloud project ID used to invoke the Vertex AI Embeddings API. Defaults to the pipeline project if omitted. For example, `my-gcp-project`.
* **gcpLocation**: The Vertex AI region used for embedding generation, such as us-central1. For example, `us-central1`. Defaults to: us-central1.
* **username**: The database username for authenticating to AlloyDB. For example, `postgres`.
* **password**: Plain database password when secretManager is unset, or a Secret Manager JSON specification such as {"name": "my-db-secret", "project": "my-project"} when secretManager is set. For example, `{"name": "my-db-secret", "project": "my-project"}`.
* **secretManager**: Secret manager used to resolve the password secret specification. Available options: GoogleCloudSecretManager, GoogleCloudHsmGeneratedSecretManager. If unset, no secret manager is used and password is treated as a plain password. For example, `GoogleCloudSecretManager`.
* **query**: Parameterized INSERT statement writing source columns and pgvector embeddings into AlloyDB (using ?::vector to cast the embedding array into a pgvector column). Must contain one ? placeholder per input column, in schema order, with embedding last. For example, `INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)`. Defaults to: INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector).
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

[![Open in Cloud Shell](http://gstatic.com/cloudssh/images/open-btn.svg)](https://console.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https%3A%2F%2Fgithub.com%2FGoogleCloudPlatform%2FDataflowTemplates.git&cloudshell_open_in_editor=yaml/src/main/java/com/google/cloud/teleport/templates/yaml/PubSubToAlloyDBEmbeddingsYaml.java)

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
-DtemplateName="PubSub_To_AlloyDB_Embeddings_Yaml" \
-f yaml
```

The `-DartifactRegistry` parameter can be specified to set the artifact registry repository of the Flex Templates image.
If not provided, it defaults to `gcr.io/<project>`.

The command should build and save the template to Google Cloud, and then print
the complete location on Cloud Storage:

```
Flex Template was staged! gs://<bucket-name>/templates/flex/PubSub_To_AlloyDB_Embeddings_Yaml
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
export TEMPLATE_SPEC_GCSPATH="gs://$BUCKET_NAME/templates/flex/PubSub_To_AlloyDB_Embeddings_Yaml"

### Required
export SUBSCRIPTION=<subscription>
export ARTIFACT_LOCATION=<artifactLocation>
export JDBC_URL=<jdbcUrl>
export ALLOYDB_ERROR_TABLE=<alloydbErrorTable>

### Optional
export FORMAT=JSON
export SCHEMA=<schema>
export ATTRIBUTES=<attributes>
export ATTRIBUTES_MAP=<attributesMap>
export ID_ATTRIBUTE=<idAttribute>
export TIMESTAMP_ATTRIBUTE=<timestampAttribute>
export PUBLISH_TIME_FIELD=<publishTimeField>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=text-embedding-005
export TASK_TYPE=RETRIEVAL_DOCUMENT
export GCP_PROJECT=<gcpProject>
export GCP_LOCATION=us-central1
export USERNAME=<username>
export PASSWORD=<password>
export SECRET_MANAGER=<secretManager>
export QUERY="INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)"
export CONNECTION_PROPERTIES=<connectionProperties>
export BATCH_SIZE=1000
export AUTO_SHARDING=<autoSharding>

gcloud dataflow flex-template run "pubsub-to-alloydb-embeddings-yaml-job" \
  --project "$PROJECT" \
  --region "$REGION" \
  --template-file-gcs-location "$TEMPLATE_SPEC_GCSPATH" \
  --parameters "subscription=$SUBSCRIPTION" \
  --parameters "format=$FORMAT" \
  --parameters "schema=$SCHEMA" \
  --parameters "attributes=$ATTRIBUTES" \
  --parameters "attributesMap=$ATTRIBUTES_MAP" \
  --parameters "idAttribute=$ID_ATTRIBUTE" \
  --parameters "timestampAttribute=$TIMESTAMP_ATTRIBUTE" \
  --parameters "publishTimeField=$PUBLISH_TIME_FIELD" \
  --parameters "artifactLocation=$ARTIFACT_LOCATION" \
  --parameters "textColumn=$TEXT_COLUMN" \
  --parameters "embeddingModelName=$EMBEDDING_MODEL_NAME" \
  --parameters "taskType=$TASK_TYPE" \
  --parameters "gcpProject=$GCP_PROJECT" \
  --parameters "gcpLocation=$GCP_LOCATION" \
  --parameters "jdbcUrl=$JDBC_URL" \
  --parameters "username=$USERNAME" \
  --parameters "password=$PASSWORD" \
  --parameters "secretManager=$SECRET_MANAGER" \
  --parameters "query=$QUERY" \
  --parameters "alloydbErrorTable=$ALLOYDB_ERROR_TABLE" \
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
export SUBSCRIPTION=<subscription>
export ARTIFACT_LOCATION=<artifactLocation>
export JDBC_URL=<jdbcUrl>
export ALLOYDB_ERROR_TABLE=<alloydbErrorTable>

### Optional
export FORMAT=JSON
export SCHEMA=<schema>
export ATTRIBUTES=<attributes>
export ATTRIBUTES_MAP=<attributesMap>
export ID_ATTRIBUTE=<idAttribute>
export TIMESTAMP_ATTRIBUTE=<timestampAttribute>
export PUBLISH_TIME_FIELD=<publishTimeField>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=text-embedding-005
export TASK_TYPE=RETRIEVAL_DOCUMENT
export GCP_PROJECT=<gcpProject>
export GCP_LOCATION=us-central1
export USERNAME=<username>
export PASSWORD=<password>
export SECRET_MANAGER=<secretManager>
export QUERY="INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)"
export CONNECTION_PROPERTIES=<connectionProperties>
export BATCH_SIZE=1000
export AUTO_SHARDING=<autoSharding>

mvn clean package -PtemplatesRun \
-DskipTests \
-DprojectId="$PROJECT" \
-DbucketName="$BUCKET_NAME" \
-Dregion="$REGION" \
-DjobName="pubsub-to-alloydb-embeddings-yaml-job" \
-DtemplateName="PubSub_To_AlloyDB_Embeddings_Yaml" \
-Dparameters="subscription=$SUBSCRIPTION,format=$FORMAT,schema=$SCHEMA,attributes=$ATTRIBUTES,attributesMap=$ATTRIBUTES_MAP,idAttribute=$ID_ATTRIBUTE,timestampAttribute=$TIMESTAMP_ATTRIBUTE,publishTimeField=$PUBLISH_TIME_FIELD,artifactLocation=$ARTIFACT_LOCATION,textColumn=$TEXT_COLUMN,embeddingModelName=$EMBEDDING_MODEL_NAME,taskType=$TASK_TYPE,gcpProject=$GCP_PROJECT,gcpLocation=$GCP_LOCATION,jdbcUrl=$JDBC_URL,username=$USERNAME,password=$PASSWORD,secretManager=$SECRET_MANAGER,query=$QUERY,alloydbErrorTable=$ALLOYDB_ERROR_TABLE,connectionProperties=$CONNECTION_PROPERTIES,batchSize=$BATCH_SIZE,autoSharding=$AUTO_SHARDING" \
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
cd yaml/terraform/PubSub_To_AlloyDB_Embeddings_Yaml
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

resource "google_dataflow_flex_template_job" "pubsub_to_alloydb_embeddings_yaml" {

  provider          = google-beta
  container_spec_gcs_path = "gs://dataflow-templates-${var.region}/latest/flex/PubSub_To_AlloyDB_Embeddings_Yaml"
  name              = "pubsub-to-alloydb-embeddings-yaml"
  region            = var.region
  parameters        = {
    subscription = "<subscription>"
    artifactLocation = "<artifactLocation>"
    jdbcUrl = "<jdbcUrl>"
    alloydbErrorTable = "<alloydbErrorTable>"
    # format = "JSON"
    # schema = "<schema>"
    # attributes = "<attributes>"
    # attributesMap = "<attributesMap>"
    # idAttribute = "<idAttribute>"
    # timestampAttribute = "<timestampAttribute>"
    # publishTimeField = "<publishTimeField>"
    # textColumn = "text_content"
    # embeddingModelName = "text-embedding-005"
    # taskType = "RETRIEVAL_DOCUMENT"
    # gcpProject = "<gcpProject>"
    # gcpLocation = "us-central1"
    # username = "<username>"
    # password = "<password>"
    # secretManager = "<secretManager>"
    # query = ""INSERT INTO streaming_embeddings (message_id, text_content, embedding) VALUES (?, ?, ?::vector)""
    # connectionProperties = "<connectionProperties>"
    # batchSize = "1000"
    # autoSharding = "<autoSharding>"
  }
}
```
