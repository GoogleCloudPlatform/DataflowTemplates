
Kafka to Iceberg Embeddings (YAML) template
---
The Kafka to Iceberg Embeddings template is a streaming pipeline that reads JSON
messages from Apache Kafka, generates text embeddings in real time using
SentenceTransformerEmbeddings in MLTransform, and writes enriched records to an
Apache Iceberg table while routing Kafka read and Iceberg write errors to
dead-letter Iceberg tables.



:bulb: This is a generated documentation based
on [Metadata Annotations](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/contributor-docs/code-contributions.md#metadata-annotations)
. Do not change this file directly.

## Parameters

### Required parameters

* **bootstrapServers**: A list of host/port pairs to use for establishing the initial connection to the Kafka cluster. For example: host1:port1,host2:port2 For example, `host1:port1,host2:port2,localhost:9092,127.0.0.1:9093`.
* **topic**: Kafka topic to read from. For example: my_topic For example, `my_topic`.
* **artifactLocation**: A fresh Cloud Storage directory path where MLTransform writes its artifacts (for example, attributes.json). Each run must use a fresh path because MLTransform fails if attributes.json already exists. For example, `gs://your-bucket/ml-artifacts/run-001`.
* **table**: A fully-qualified table identifier, e.g., my_dataset.my_table. For example, `my_dataset.my_table`.
* **catalogName**: The name of the Iceberg catalog that contains the table. For example, `my_hadoop_catalog`.
* **catalogProperties**: A map of properties for setting up the Iceberg catalog. For example, `{"type": "hadoop", "warehouse": "gs://your-bucket/warehouse"}`.
* **triggeringFrequencySeconds**: The frequency in seconds for producing snapshots in a streaming pipeline. For example, `60`.
* **kafkaReadErrorTable**: Fully-qualified Iceberg table identifier (namespace.table) to receive records that failed parsing in ReadFromKafka. For example, `my_dataset.kafka_read_errors`.
* **icebergErrorTable**: Fully-qualified Iceberg table identifier (namespace.table) to receive records that failed writing to the main Iceberg table. For example, `my_dataset.iceberg_write_errors`.

### Optional parameters

* **autoOffsetResetConfig**: What to do when there is no initial offset in Kafka or if the current offset does not exist any more on the server. (1) earliest: automatically reset the offset to the earliest offset. (2) latest: automatically reset the offset to the latest offset (3) none: throw exception to the consumer if no previous offset is found for the consumer's group. For example: earliest For example, `earliest`. Defaults to: earliest.
* **confluentSchemaRegistrySubject**: The subject name for the Confluent Schema Registry. For example: my_subject For example, `my_subject`.
* **confluentSchemaRegistryUrl**: The URL for the Confluent Schema Registry. For example: http://schema-registry:8081 For example, `http://schema-registry:8081`.
* **consumerConfigUpdates**: A list of key-value pairs that act as configuration parameters for Kafka consumers. For example: {'group.id': 'my_group'} For example, `{"group.id": "my_group"}`.
* **fileDescriptorPath**: The path to the Protocol Buffer File Descriptor Set file. For example: gs://bucket/path/to/descriptor.pb For example, `gs://bucket/path/to/descriptor.pb`.
* **format**: The encoding format for the data stored in Kafka. Valid options are: RAW,STRING,AVRO,JSON,PROTO. For example: JSON For example, `JSON`. Defaults to: JSON.
* **maxReadTimeSeconds**: Upper bound of how long to read from Kafka in seconds. For example: 60 For example, `60`.
* **messageName**: The name of the Protocol Buffer message to be used for schema extraction and data conversion. For example: MyMessage For example, `MyMessage`.
* **schema**: The schema in which the data is encoded in the Kafka topic.  For example: {'type': 'record', 'name': 'User', 'fields': [{'name': 'name', 'type': 'string'}]}. A schema is required if data format is JSON, AVRO or PROTO. For example, `{"type": "record", "name": "User", "fields": [{"name": "name", "type": "string"}]}`.
* **textColumn**: Name of the input column containing text to copy into the embedding column prior to MLTransform so the original text column is preserved. For example, `text_content`. Defaults to: text_content.
* **embeddingModelName**: The Hugging Face Hub model identifier compatible with sentence-transformers used to generate text embeddings. For example, `Qwen/Qwen3-Embedding-0.6B`. Defaults to: Qwen/Qwen3-Embedding-0.6B.
* **largeModel**: If true, shares a single loaded SentenceTransformer model across processes on each worker to reduce memory pressure for large models. For example, `True`.
* **configProperties**: A map of properties to pass to the Hadoop Configuration. For example, `{"fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"}`.
* **drop**: A list of field names to drop. Mutually exclusive with 'keep' and 'only'. For example, `["field_to_drop_1", "field_to_drop_2"]`.
* **keep**: A list of field names to keep. Mutually exclusive with 'drop' and 'only'. For example, `["field_to_keep_1", "field_to_keep_2"]`.
* **only**: The name of a single field to write. Mutually exclusive with 'keep' and 'drop'. For example, `my_record_field`.
* **partitionFields**: A list of fields and transforms for partitioning, e.g., ['day(ts)', 'category']. For example, `["day(ts)", "bucket(id, 4)"]`.
* **tableProperties**: A map of Iceberg table properties to set when the table is created. For example, `{"commit.retry.num-retries": "2"}`.
* **equalityColumns**: A list of field names used as equality columns for merge-on-read writes. Leave unset to use the sink table's identifier fields. Required when the pipeline creates the sink table and that table has no identifier fields. For example, `["id"]`.
* **sdfCheckpointAfterDuration**: Duration after which to checkpoint stateful DoFns. For example: 30s. For example, `30s`. Defaults to: 30s.
* **sdfCheckpointAfterOutputBytes**: Output bytes after which to checkpoint stateful DoFns. For example: 536870912. For example, `536870912`. Defaults to: 536870912.



## Getting Started

### Requirements

* Java 17
* Maven
* [gcloud CLI](https://cloud.google.com/sdk/gcloud), and execution of the
  following commands:
  * `gcloud auth login`
  * `gcloud auth application-default login`

:star2: Those dependencies are pre-installed if you use Google Cloud Shell!

[![Open in Cloud Shell](http://gstatic.com/cloudssh/images/open-btn.svg)](https://console.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https%3A%2F%2Fgithub.com%2FGoogleCloudPlatform%2FDataflowTemplates.git&cloudshell_open_in_editor=yaml/src/main/java/com/google/cloud/teleport/templates/yaml/KafkaToIcebergEmbeddingsYaml.java)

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
-DtemplateName="Kafka_To_Iceberg_Embeddings_Yaml" \
-f yaml
```

The `-DartifactRegistry` parameter can be specified to set the artifact registry repository of the Flex Templates image.
If not provided, it defaults to `gcr.io/<project>`.

The command should build and save the template to Google Cloud, and then print
the complete location on Cloud Storage:

```
Flex Template was staged! gs://<bucket-name>/templates/flex/Kafka_To_Iceberg_Embeddings_Yaml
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
export TEMPLATE_SPEC_GCSPATH="gs://$BUCKET_NAME/templates/flex/Kafka_To_Iceberg_Embeddings_Yaml"

### Required
export BOOTSTRAP_SERVERS=<bootstrapServers>
export TOPIC=<topic>
export ARTIFACT_LOCATION=<artifactLocation>
export TABLE=<table>
export CATALOG_NAME=<catalogName>
export CATALOG_PROPERTIES=<catalogProperties>
export TRIGGERING_FREQUENCY_SECONDS=<triggeringFrequencySeconds>
export KAFKA_READ_ERROR_TABLE=<kafkaReadErrorTable>
export ICEBERG_ERROR_TABLE=<icebergErrorTable>

### Optional
export AUTO_OFFSET_RESET_CONFIG=earliest
export CONFLUENT_SCHEMA_REGISTRY_SUBJECT=<confluentSchemaRegistrySubject>
export CONFLUENT_SCHEMA_REGISTRY_URL=<confluentSchemaRegistryUrl>
export CONSUMER_CONFIG_UPDATES=<consumerConfigUpdates>
export FILE_DESCRIPTOR_PATH=<fileDescriptorPath>
export FORMAT=JSON
export MAX_READ_TIME_SECONDS=<maxReadTimeSeconds>
export MESSAGE_NAME=<messageName>
export SCHEMA=<schema>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=Qwen/Qwen3-Embedding-0.6B
export LARGE_MODEL=<largeModel>
export CONFIG_PROPERTIES=<configProperties>
export DROP=<drop>
export KEEP=<keep>
export ONLY=<only>
export PARTITION_FIELDS=<partitionFields>
export TABLE_PROPERTIES=<tableProperties>
export EQUALITY_COLUMNS=<equalityColumns>
export SDF_CHECKPOINT_AFTER_DURATION=30s
export SDF_CHECKPOINT_AFTER_OUTPUT_BYTES=536870912

gcloud dataflow flex-template run "kafka-to-iceberg-embeddings-yaml-job" \
  --project "$PROJECT" \
  --region "$REGION" \
  --template-file-gcs-location "$TEMPLATE_SPEC_GCSPATH" \
  --parameters "bootstrapServers=$BOOTSTRAP_SERVERS" \
  --parameters "topic=$TOPIC" \
  --parameters "autoOffsetResetConfig=$AUTO_OFFSET_RESET_CONFIG" \
  --parameters "confluentSchemaRegistrySubject=$CONFLUENT_SCHEMA_REGISTRY_SUBJECT" \
  --parameters "confluentSchemaRegistryUrl=$CONFLUENT_SCHEMA_REGISTRY_URL" \
  --parameters "consumerConfigUpdates=$CONSUMER_CONFIG_UPDATES" \
  --parameters "fileDescriptorPath=$FILE_DESCRIPTOR_PATH" \
  --parameters "format=$FORMAT" \
  --parameters "maxReadTimeSeconds=$MAX_READ_TIME_SECONDS" \
  --parameters "messageName=$MESSAGE_NAME" \
  --parameters "schema=$SCHEMA" \
  --parameters "artifactLocation=$ARTIFACT_LOCATION" \
  --parameters "textColumn=$TEXT_COLUMN" \
  --parameters "embeddingModelName=$EMBEDDING_MODEL_NAME" \
  --parameters "largeModel=$LARGE_MODEL" \
  --parameters "table=$TABLE" \
  --parameters "catalogName=$CATALOG_NAME" \
  --parameters "catalogProperties=$CATALOG_PROPERTIES" \
  --parameters "configProperties=$CONFIG_PROPERTIES" \
  --parameters "drop=$DROP" \
  --parameters "keep=$KEEP" \
  --parameters "only=$ONLY" \
  --parameters "partitionFields=$PARTITION_FIELDS" \
  --parameters "tableProperties=$TABLE_PROPERTIES" \
  --parameters "equalityColumns=$EQUALITY_COLUMNS" \
  --parameters "triggeringFrequencySeconds=$TRIGGERING_FREQUENCY_SECONDS" \
  --parameters "kafkaReadErrorTable=$KAFKA_READ_ERROR_TABLE" \
  --parameters "icebergErrorTable=$ICEBERG_ERROR_TABLE" \
  --parameters "sdfCheckpointAfterDuration=$SDF_CHECKPOINT_AFTER_DURATION" \
  --parameters "sdfCheckpointAfterOutputBytes=$SDF_CHECKPOINT_AFTER_OUTPUT_BYTES"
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
export BOOTSTRAP_SERVERS=<bootstrapServers>
export TOPIC=<topic>
export ARTIFACT_LOCATION=<artifactLocation>
export TABLE=<table>
export CATALOG_NAME=<catalogName>
export CATALOG_PROPERTIES=<catalogProperties>
export TRIGGERING_FREQUENCY_SECONDS=<triggeringFrequencySeconds>
export KAFKA_READ_ERROR_TABLE=<kafkaReadErrorTable>
export ICEBERG_ERROR_TABLE=<icebergErrorTable>

### Optional
export AUTO_OFFSET_RESET_CONFIG=earliest
export CONFLUENT_SCHEMA_REGISTRY_SUBJECT=<confluentSchemaRegistrySubject>
export CONFLUENT_SCHEMA_REGISTRY_URL=<confluentSchemaRegistryUrl>
export CONSUMER_CONFIG_UPDATES=<consumerConfigUpdates>
export FILE_DESCRIPTOR_PATH=<fileDescriptorPath>
export FORMAT=JSON
export MAX_READ_TIME_SECONDS=<maxReadTimeSeconds>
export MESSAGE_NAME=<messageName>
export SCHEMA=<schema>
export TEXT_COLUMN=text_content
export EMBEDDING_MODEL_NAME=Qwen/Qwen3-Embedding-0.6B
export LARGE_MODEL=<largeModel>
export CONFIG_PROPERTIES=<configProperties>
export DROP=<drop>
export KEEP=<keep>
export ONLY=<only>
export PARTITION_FIELDS=<partitionFields>
export TABLE_PROPERTIES=<tableProperties>
export EQUALITY_COLUMNS=<equalityColumns>
export SDF_CHECKPOINT_AFTER_DURATION=30s
export SDF_CHECKPOINT_AFTER_OUTPUT_BYTES=536870912

mvn clean package -PtemplatesRun \
-DskipTests \
-DprojectId="$PROJECT" \
-DbucketName="$BUCKET_NAME" \
-Dregion="$REGION" \
-DjobName="kafka-to-iceberg-embeddings-yaml-job" \
-DtemplateName="Kafka_To_Iceberg_Embeddings_Yaml" \
-Dparameters="bootstrapServers=$BOOTSTRAP_SERVERS,topic=$TOPIC,autoOffsetResetConfig=$AUTO_OFFSET_RESET_CONFIG,confluentSchemaRegistrySubject=$CONFLUENT_SCHEMA_REGISTRY_SUBJECT,confluentSchemaRegistryUrl=$CONFLUENT_SCHEMA_REGISTRY_URL,consumerConfigUpdates=$CONSUMER_CONFIG_UPDATES,fileDescriptorPath=$FILE_DESCRIPTOR_PATH,format=$FORMAT,maxReadTimeSeconds=$MAX_READ_TIME_SECONDS,messageName=$MESSAGE_NAME,schema=$SCHEMA,artifactLocation=$ARTIFACT_LOCATION,textColumn=$TEXT_COLUMN,embeddingModelName=$EMBEDDING_MODEL_NAME,largeModel=$LARGE_MODEL,table=$TABLE,catalogName=$CATALOG_NAME,catalogProperties=$CATALOG_PROPERTIES,configProperties=$CONFIG_PROPERTIES,drop=$DROP,keep=$KEEP,only=$ONLY,partitionFields=$PARTITION_FIELDS,tableProperties=$TABLE_PROPERTIES,equalityColumns=$EQUALITY_COLUMNS,triggeringFrequencySeconds=$TRIGGERING_FREQUENCY_SECONDS,kafkaReadErrorTable=$KAFKA_READ_ERROR_TABLE,icebergErrorTable=$ICEBERG_ERROR_TABLE,sdfCheckpointAfterDuration=$SDF_CHECKPOINT_AFTER_DURATION,sdfCheckpointAfterOutputBytes=$SDF_CHECKPOINT_AFTER_OUTPUT_BYTES" \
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
cd yaml/terraform/Kafka_To_Iceberg_Embeddings_Yaml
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

resource "google_dataflow_flex_template_job" "kafka_to_iceberg_embeddings_yaml" {

  provider          = google-beta
  container_spec_gcs_path = "gs://dataflow-templates-${var.region}/latest/flex/Kafka_To_Iceberg_Embeddings_Yaml"
  name              = "kafka-to-iceberg-embeddings-yaml"
  region            = var.region
  parameters        = {
    bootstrapServers = "<bootstrapServers>"
    topic = "<topic>"
    artifactLocation = "<artifactLocation>"
    table = "<table>"
    catalogName = "<catalogName>"
    catalogProperties = "<catalogProperties>"
    triggeringFrequencySeconds = "<triggeringFrequencySeconds>"
    kafkaReadErrorTable = "<kafkaReadErrorTable>"
    icebergErrorTable = "<icebergErrorTable>"
    # autoOffsetResetConfig = "earliest"
    # confluentSchemaRegistrySubject = "<confluentSchemaRegistrySubject>"
    # confluentSchemaRegistryUrl = "<confluentSchemaRegistryUrl>"
    # consumerConfigUpdates = "<consumerConfigUpdates>"
    # fileDescriptorPath = "<fileDescriptorPath>"
    # format = "JSON"
    # maxReadTimeSeconds = "<maxReadTimeSeconds>"
    # messageName = "<messageName>"
    # schema = "<schema>"
    # textColumn = "text_content"
    # embeddingModelName = "Qwen/Qwen3-Embedding-0.6B"
    # largeModel = "<largeModel>"
    # configProperties = "<configProperties>"
    # drop = "<drop>"
    # keep = "<keep>"
    # only = "<only>"
    # partitionFields = "<partitionFields>"
    # tableProperties = "<tableProperties>"
    # equalityColumns = "<equalityColumns>"
    # sdfCheckpointAfterDuration = "30s"
    # sdfCheckpointAfterOutputBytes = "536870912"
  }
}
```
