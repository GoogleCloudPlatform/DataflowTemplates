# Cloud Spanner Reverse Replication User Guide

## Overview

### Background

Migrating a database is a complex affair, involving changes to the schema, converting the application, tuning for performance, ensuring minimal downtime and completeness during data migration. It is possible that after migration and cutover, issues/inconsistent performance are encountered on the target (Cloud Spanner) requiring a fallback to the original source database with minimal disruption to the service. Reverse replication enables this fallback by replicating data written on Cloud Spanner back to the source database.This allows the application to point to the source and continue serving requests correctly.

Reverse replication could also be used to replicate the Cloud Spanner writes to a different database, other than the source database, for performing reconciliation, validations and reporting.

### How it works

Reverse replication flow involves below steps:

1. Reading the changes that happened on Cloud Spanner using [Cloud Spanner change streams](https://cloud.google.com/spanner/docs/change-streams)
2. Filtering forward migrated changes ( if configured to filter )
3. Transforming Cloud Spanner data to source database schema
4. Verifying whether the source database already contains more recent data for the specified primary key.
5. Writing to source database

These steps are achieved by the Spanner to SourceDb dataflow template.

![Architecture](https://services.google.com/fh/files/misc/revreplpko.png)

#### Consistency guarantees

The pipeline guarantees consistency at a primary key level. The pipeline creates shadow tables in Cloud Spanner, which contain the Spanner commit timestamp of the latest record that was successfully written on the shard for that table. The writes are guaranteed to be consistent up-to this commit timestamp for the given primary key.

However, there is no order maintained across tables or even across various primary keys in the same table. This helps achieve faster replication.

The reverse replication is eventually consistent. Meaning once there are no retryable or severe errors and all records from Spanner have been successfully replicated, the source database reaches consistent state.

#### Run modes

The Dataflow job that handles reverse replication runs in two modes:

- **regular**: This is the default mode, where the events streamed by Spanner change streams are picked up and converted to source compatible data types and applied to source database. It also does automatic retry of retryable errors and once the retry is exhausted, moves them to the `severe` folder of the dead letter queue (DLQ) directory in GCS. Permanent errors are also moved to the `severe` folder of dead letter queue.

- **retryDLQ**: This mode looks exclusively at the `severe` folder of the DLQ and retries the events once. This mode explores errors identified as permanent or exhausted, making it ideal to safely run **concurrently** alongside `regular` mode to clear out permanent errors once a bug is fixed or schema is updated. This mode only reads from DLQ and not from Spanner change streams. Any newly generated retryable errors spill automatically into the `retry` directory to be handled safely by the `regular` pipeline.

- **retryAllDLQ**: This mode looks at both the `severe` and `retry` folders of the DLQ and retries the events. This mode is meant to be run ONLY when `regular` mode is offline, otherwise it will conflict with its readers on the `retry/` directory. This mode only reads from DLQ and not from Spanner change streams. If the records processed from `severe` directory go into `retry` directory - they are retried again continuously.

#### Current error scenarios

The following error scenarios are possible currently:

1. If there is a foreign key constraint on a table - and due to unordered processing by Dataflow - the child table record comes before the parent table record and it fails with foreign key constraint violation in case of insertion or parent record get processed before the child record in case of deletion.
2. Intermittent connection error when communicating with the source database.
3. There could also be some intermittent errors from Spanner like deadline exceeded due a temporary resource unavailability .
4. Other SpannerExceptions - which are marked for retry
5. In addition, there is a possibility of severe errors that would require manual intervention.Example a manual schema change.

Points 1 to 4 above are retryable errors - the Dataflow job automatically retries default of 500 times. In most cases,  should be good enough for the retryable records to succeed, however, even if after exhausting all the retries, these are not successful - then these records are marked as ‘severe' error category. Such ‘severe' errors can be retried later with a ‘retryDLQ' mode of the Dataflow job.

Alternatively, if running in `regular` mode, you can manually move severe errors from the `severe` directory back to the `retry` directory and the pipeline will automatically pick them up and retry them.


## Before you begin

A few prerequisites must be considered before starting with reverse replication.

1. Source Setup
    - **For MySQL:**
        - Ensure network connectivity between the MySQL database and your GCP project, where your Dataflow jobs will run.
        - Allowlist Dataflow worker IPs on the MySQL instance so that they can access the MySQL IPs.
        - Check that the MySQL credentials are correctly specified in the [source shards file](#sample-source-shards-file-for-mysql-and-postgresql).
        - Check that the MySQL server is up.
        - The MySQL user configured in the [source shards file](#sample-source-shards-file-for-mysql-and-postgresql) should have [INSERT](https://dev.mysql.com/doc/refman/8.0/en/privileges-provided.html#priv_insert), [UPDATE](https://dev.mysql.com/doc/refman/8.0/en/privileges-provided.html#priv_update) and [DELETE](https://dev.mysql.com/doc/refman/8.0/en/privileges-provided.html#priv_delete) privileges on the database.
    - **For PostgreSQL:**
        - Ensure network connectivity between the PostgreSQL database and your GCP project, where your Dataflow jobs will run.
        - Allowlist Dataflow worker IPs on the PostgreSQL instance so that they can access the PostgreSQL IPs.
        - Check that the PostgreSQL credentials are correctly specified in the [source shards file](#sample-source-shards-file-for-mysql-and-postgresql).
        - Check that the PostgreSQL server is up.
        - The PostgreSQL user configured in the [source shards file](#sample-source-shards-file-for-mysql-and-postgresql) should have INSERT, UPDATE and DELETE privileges on the database.
    - **For Cassandra:**
        - Ensure network connectivity between the Cassandra database and your GCP project, where your Dataflow jobs will run.
        - Allowlist Dataflow worker IPs on the Cassandra instance so that they can access the Cassandra nodes.
        - Check that the Cassandra credentials are correctly specified in the [source file](#Sample-source-File-for-Cassandra).
        - Check that the Cassandra server is up.
        - The Cassandra user configured in the [source file](#Sample-source-File-for-Cassandra) should be granted the necessary permissions to perform insert,update and delete operations, as a part of [Cassandra Role Management](https://cassandra.apache.org/doc/stable/cassandra/cql/security.html#create-role-statement).
    - **For Spanner:**
        - Ensure appropriate IAM permissions are granted on the destination Cloud Spanner database
        - Check that the destination Spanner project, instance, and database are correctly specified in the [source shards file](#sample-source-shards-file-for-spanner).
        - Ensure that the destination Spanner instance and database exist and the target schema is created.
        - The Dataflow worker service account must have `roles/spanner.databaseUser` permissions on the destination database to perform reads, inserts, updates, and deletes.
2. Ensure that Dataflow permissions are present.[Basic permissions](https://cloud.google.com/dataflow/docs/guides/templates/using-flex-templates#before_you_begin:~:text=Grant%20roles%20to%20your%20Compute%20Engine%20default%20service%20account.%20Run%20the%20following%20command%20once%20for%20each%20of%20the%20following%20IAM%20roles%3A%20roles/dataflow.admin%2C%20roles/dataflow.worker%2C%20roles/bigquery.dataEditor%2C%20roles/pubsub.editor%2C%20roles/storage.objectAdmin%2C%20and%20roles/artifactregistry.reader) and [Flex template permissions](https://cloud.google.com/dataflow/docs/guides/templates/configuring-flex-templates#permissions).
3. Ensure that the port 12345 is open for communication among the Dataflow worker VMs.Please refer the Dataflow firewall [documentation](https://cloud.google.com/dataflow/docs/guides/routes-firewall#firewall_rules) for more.
4. Ensure the compute engine service account has the following permission:
    - roles/spanner.databaseUser (on source, metadata, and destination Spanner databases; note that the destination database may reside in a separate GCP project)
    - roles/secretManager.secretAccessor (required for MySQL, PostgreSQL, and Cassandra credentials)
    - roles/secretmanager.viewer (required for MySQL, PostgreSQL, and Cassandra credentials)
5. Ensure the authenticated user launching reverse replication has the following permissions: (this is the user account authenticated for the Spanner Migration Tool and not the service account)
    - roles/spanner.databaseUser
    - roles/dataflow.developer
6. Ensure that gcloud authentication is done,refer [here](https://cloud.google.com/spanner/docs/getting-started/set-up#set_up_authentication_and_authorization).
7. Ensure that the target Spanner instance is ready.
8. Schema Mapping and Session File:
    - **For MySQL, PostgreSQL, and Cassandra:** Ensure that the [session file](https://googlecloudplatform.github.io/spanner-migration-tool/reports.html#session-file-ending-in-sessionjson) is uploaded to GCS (this requires a schema conversion to be done via Spanner Migration Tool).
    - **For Spanner:** A session file is optional. If table and column names match 1:1 between the source and destination databases, the pipeline defaults to identity mapping. If table or column renames are needed, specify schema overrides (`tableOverrides`, `columnOverrides`, `schemaOverridesFilePath`) or a `sessionFilePath`.
9. Configuration Files Upload
    - **For MySQL and PostgreSQL:**
      [Source shards file](#sample-source-shards-file-for-mysql-and-postgresql) already uploaded to GCS.
    - **For Cassandra:**
      [Source file](#sample-source-file-for-Cassandra) already uploaded to GCS.
    - **For Spanner:**
      [Source shards file](#sample-source-shards-file-for-spanner) already uploaded to GCS.
10. Resources needed for reverse replication incur cost. Make sure to read [cost](#cost).
11. Reverse replication uses shard identifier column per table to route the Spanner records to a given source shard. The column identified as the sharding column needs to be selected via Spanner Migration Tool when performing migration. The value of this column should be the logicalShardId value specified in the [source shard file](#sample-source-shards-file-for-mysql-and-postgresql). In the event that the shard identifier column is not an existing column, the application code needs to be changed to populate this shard identifier column when writing to Spanner. Or use a custom shard identifier plugin to supply the shard identifier. In case of single shard migrations (including all Spanner targets), this step is skipped.
12. The reverse replication pipeline uses GCS for dead letter queue handling. Ensure that the DLQ directory exists in GCS.
13. Create PubSub notification on the 'retry' folder of the DLQ directory. For this, create a [PubSub topic](https://cloud.google.com/pubsub/docs/create-topic), create a [PubSub subscription](https://cloud.google.com/pubsub/docs/create-subscription) for that topic. Configure [GCS notification](https://cloud.google.com/storage/docs/reporting-changes#command-line). The resulting subscription should be supplied as the dlqGcsPubSubSubscription Dataflow input parameter.

For example:

  ```
  If the GCS DLQ bucket is : gs://rr-dlq
  PubSub Topic is : projects/<my-project>/topics/rr-dlq-topic
  Pubsub Subscription is : projects/<my-porject>/subscriptions/rr-dlq-subs

  Then configure the notification like:


  gcloud storage buckets notifications create --event-types=OBJECT_FINALIZE
  --object-prefix=retry/ gs://rr-dlq --topic=projects/<my-project>/topics/rr-dlq-topic
  ```
14. Create change stream, the below example tracks all tables. When creating a change stream, use the NEW_ROW option, sample command below :

  ```
  CREATE CHANGE STREAM allstream
  FOR ALL OPTIONS (
  retention_period = '7d',
  value_capture_type = 'NEW_ROW',
  allow_txn_exclusion = true
  );
  ```
15. The Dataflow template creates a pool of database connections per Dataflow worker. The maxShardConnections template parameter, defaulting to 10,000 represents the maximum connections allowed for a given database. The maxWorkers Dataflow configuration should not exceed the maxShardConnections value, else the template launch will fail as we do not want to overload the database.

16. Please refer dataflow [documentation](https://cloud.google.com/dataflow/docs/guides/routes-firewall#internet_access_for) on network options.

When disabling the public IP for Dataflow, the option below should be added to the command line:

  ```
  --disable-public-ips
  ```

When providing subnetwork, give the option like so:

  ```
  --subnetwork=https://www.googleapis.com/compute/v1/projects/<project name>/regions/<region name>/subnetworks/<subnetwork name>
  ```


### Sample source shards file for MySQL and PostgreSQL

This file contains meta data regarding the source MySQL or PostgreSQL shards, which is used to connect to them. This should be present even if there is a single source database shard.
The database user password should be kept in [Secret Manager](#https://cloud.google.com/security/products/secret-manager) and it's URI needs to be specified in the file.
The file should be a list of JSONs as:

```json
{
   "shardConfigs": [
     {
       "logicalShardId": "shard1",
       "host": "10.11.12.13",
       "user": "root",
       "secretManagerUri": "projects/123/secrets/rev-cmek-cred-shard1/versions/latest",
       "port": "3306",
       "dbName": "db1",
       "connectionProperties": "useSSL=true&requireSSL=true"
     },
     {
       "logicalShardId": "shard2",
       "host": "10.11.12.14",
       "user": "root",
       "secretManagerUri": "projects/123/secrets/rev-cmek-cred-shard2/versions/latest",
       "port": "3306",
       "dbName": "db2"
     }
   ]
}
```

You can optionally specify `"connectionProperties"` to configure the JDBC connection (e.g. for SSL). The properties can be separated by `&` or `;` and the keys/values can be URL-encoded if they contain special characters.

#### Referencing SSL Certificates
To connect to a source database using a custom SSL certificate (e.g. a truststore), you must first make the certificate file available to the Dataflow workers:
1. Upload your certificate file (e.g., `truststore.jks`) to a Google Cloud Storage bucket.
2. When launching the Dataflow template, provide the GCS path to the `--extraFilesToStage` parameter (e.g. `--extraFilesToStage="gs://<BUCKET_NAME>/truststore.jks"`). The file will be downloaded to the `/extra_files` directory on each worker.
3. In your shards JSON configuration, set the `"connectionProperties"` to reference this local file path. For example, for MySQL you would specify the `trustCertificateKeyStoreUrl` and password:
   `"connectionProperties": "useSSL=true&requireSSL=true&trustCertificateKeyStoreUrl=file:/extra_files/truststore.jks&trustCertificateKeyStorePassword=my_password"`


### Sample source file for Cassandra

This file includes metadata about the source Cassandra cluster, which is essential for establishing a connection. It must be present.
The file format should be as below:

```hocon
  # Configuration for the DataStax Java driver for Apache Cassandra®.
  # This file is in HOCON format, see https://github.com/typesafehub/config/blob/master/HOCON.md.
  datastax-java-driver {
        basic.contact-points = ["10.244.21.233:9042"]
        basic.session-keyspace = "keyspace_name"
      basic.load-balancing-policy {
        local-datacenter = "datacenter1"
      }
      advanced.auth-provider {
      class = PlainTextAuthProvider
        username = "root"
        password = "admin"
      }
    }
```

### Sample source shards file for Spanner

This file contains metadata regarding the destination Cloud Spanner database. For Spanner targets, exactly 1 shard must be specified in the configuration file (multi-database sharding across Spanner targets is not supported). Authentication is handled natively through Google Cloud IAM (using Dataflow worker credentials), so no database passwords or Secret Manager references are required.

The file must be a JSON array containing a single object specifying `projectId`, `instanceId`, and `databaseId`:

```json
[
  {
    "projectId": "my-destination-spanner-project",
    "instanceId": "my-destination-spanner-instance",
    "databaseId": "my-destination-spanner-database"
  }
]
```

## Launching reverse replication

Currently, the reverse replication flow is launched manually. Please refer the Dataflow template [readme](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/v2/spanner-to-sourcedb/README_Spanner_to_SourceDb.md).

Specify the destination database type using the `--parameters sourceType=<mysql|postgresql|cassandra|spanner>` option (defaults to `mysql`).

#### Example: Launching Spanner to Spanner Replication

```shell
export PROJECT=<my-project>
export REGION=us-central1
export BUCKET_NAME=<my-bucket>
export TEMPLATE_SPEC_GCSPATH="gs://$BUCKET_NAME/templates/flex/Spanner_to_SourceDb"

gcloud dataflow flex-template run "spanner-to-spanner-replication" \
  --project "$PROJECT" \
  --region "$REGION" \
  --template-file-gcs-location "$TEMPLATE_SPEC_GCSPATH" \
  --parameters "changeStreamName=<changestream-name>" \
  --parameters "instanceId=<source-spanner-instance>" \
  --parameters "databaseId=<source-spanner-database>" \
  --parameters "spannerProjectId=$PROJECT" \
  --parameters "metadataInstance=<metadata-spanner-instance>" \
  --parameters "metadataDatabase=<metadata-spanner-database>" \
  --parameters "sourceType=spanner" \
  --parameters "sourceShardsFilePath=gs://$BUCKET_NAME/config/spanner-shard.json" \
  --parameters "dlqGcsPubSubSubscription=projects/$PROJECT/subscriptions/rr-dlq-subs" \
  --parameters "runMode=regular"
```

## Observe, tune and troubleshoot

### Tracking progress

There are various progress points in the pipeline. Below sections detail how to track progress at each of them.

#### Verify that change stream has data

Unless there is change stream data to stream from Spanner, nothing will be reverse replicated. The first step is to verify that change stream has data. Refer [here](https://cloud.google.com/spanner/docs/change-streams/details#query) on how to check this.


#### Metrics for Dataflow job

The progress of the Dataflow jobs can be tracked via the Dataflow UI. Refer the Dataflow [guide](https://cloud.google.com/dataflow/docs/guides/troubleshooting-your-pipeline) for troubleshooting and [tracking progress](https://cloud.google.com/dataflow/docs/guides/troubleshoot-streaming-stragglers).



In addition, there are following application metrics exposed by the job:


| Metric Name                                       | Description                                                                                                                                              |
|---------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| custom_shard_id_impl_latency_ms                   | Time taken for the execution of custom shard identifier logic.                                                                                           |
| data_record_count                                 | The number of change stream transactions read.                                                                                                           |
| total_spanner_writes                              | The number of change stream records read.                                                                                                                |
| element_requeued_for_retry_count                  | Relevant for retryDLQ run mode, when the record gets enqueded back to severe folder for retry.                                                           |
| elementsReconsumedFromDeadLetterQueue             | The number of records read from the retry folder of DLQ directory.                                                                                       |
| records_written_to_source_\<logical shard name\>  | Number of records successfully written for the shard.                                                                                                    |
| replication_lag_in_seconds_\<logical shard name\> | Replication lag min,max and count value for the shard.                                                                                                   |
| fwd_migration_filtered_record_count               | The number of records filtered during reverse replication due to forward transaction tag.                                                                |
| retryable_record_count                            | The number of records that are up for retry.                                                                                                             |
| severe_error_count                                | The number of permanent errors.                                                                                                                          |
| skipped_record_count                              | The count of records that were skipped from reverse replication.                                                                                         |
| success_record_count	                             | The number of successfully processed records. This also accounts for the records that were not written to source if the source already had updated data. |
| custom_transformation_exception                   | Number of exception encountered in the custom transformation jar                                                                                         |
| filtered_events_\<logical shard name\>            | Number of events filtered via custom transformation per shard                                                                                            |
| apply_custom_transformation_impl_latency_ms       | Time taken for the execution of custom transformation logic.                                                                                             |


These can be used to track the pipeline progress.
However, there is a limit of 100 on the total number of metrics per project. So if this limit is exhausted, the Dataflow job will give a message like so:

![ExhaustedMetrics](https://services.google.com/fh/files/misc/metricexhausted.png)

In such cases, the metrics can be viewed on the [Cloud Monitoring](https://cloud.google.com/monitoring/docs/monitoring-overview) console by writing a query:

![MQL](https://services.google.com/fh/files/misc/monitoringql.png)

Sample query

```code
fetch dataflow_job
| metric
'dataflow.googleapis.com/job/user_counter'
| filter
(resource.job_name == 'rr-demo-tosql')
| group_by 1m , [ value_user_counter_mean:
mean(value.user_counter)]
| every 1m
```

Metrics visible on Dataflow UI  can also be queried via REST,official document [here](https://cloud.google.com/dataflow/docs/reference/rest/v1b3/projects.locations.jobs/getMetrics?apix_params=%7B%22projectId%22%3A%22span-cloud-testing%22%2C%22location%22%3A%22us-east1%22%2C%22jobId%22%3A%222023-06-06_05_20_27-10999367971891038895%22%7D).

**Note** : Dataflow metrics are approximate. In the event that there is Dataflow worker restart, the same set of events might be reprocessed and the counters may reflect excess/lower values. In such scenarios, it is possible that counters like *records_written_to_source* might have values greater than the number of records written to source.Similarly, it is possible that the *retryable_record_count* is negative since the same retry record got successfully processed by different workers.

#### Verifying the data in the source database

To confirm that the records have indeed been written to the source database, best approach is to check the record count on the source database, if that matches the expected value. Note that verifying data takes more than just record count matching. The suggested tool for the same is [here](https://github.com/GoogleCloudPlatform/professional-services-data-validator).


### Troubleshooting

Following are some scenarios and how to handle them.

#### Dataflow job does not start

1. Check that permission as listed in [prerequisites](#before-you-begin) section are present.
2. Check the DataFlow logs, since they are an excellent way to understand if something is not working as expected.
   If you observe that the pipeline is not making expected progress, check the Dataflow logs for any errors.For Dataflow related errors, please refer [here](https://cloud.google.com/dataflow/docs/guides/troubleshooting-your-pipeline) for troubleshooting. Note that sometimes logs are not visible in Dataflow, in such cases, follow these suggestions.

![DataflowLog](https://services.google.com/fh/files/misc/dataflowlog.png)



#### Records are not getting reverse replicated

In this case, check if you observe the following:

Records of below nature are dropped from reverse replication. Check the Dataflow logs to see if they are dropped:

1. Records which are forward migrated.
2. Shard Id based routing could not be performed since the shard id value could not be determined.
3. The record was deleted on Cloud Spanner and the deleted record was removed from Cloud Spanner due to lapse of retention period by the time the record was to be reverse replicated.
4. Check for issues in the dataflow job. This can include scaling issues, CPU utilization being more than 70% consistently. This can be checked via [CPU utilization](https://cloud.google.com/dataflow/docs/guides/using-monitoring-intf#cpu-use) section on the Dataflow job UI.Check for any errors in the jobor worker logs which could indicate restarts. Sometimes a worker might restart causing a delay in record processing. The CPU utilization would show multiple workers during the restart period. The number of workers could also be viewed via [here](https://cloud.google.com/dataflow/docs/guides/using-monitoring-intf#autoscaling).
5. When working with session file based shard identification logic, if the table of the change record does not exist in the session file, such records are written to skip directory and not reverse replicated.

Check the Dataflow logs to see if records are being dropped. This can happen for records for which primary key cannot be determined on the source database. This can happen when:

1. The source database table does not have a primary key
2. The primary key value was not present in the change stream data


#### There is higher load than the expected QPS on  spanner instance post cutover

1. Change steams query incurs load on spanner instance, consider scaling up if it becomes a bottleneck.


2. If the forward migration is still running post cutover, the incoming writes on Spanner that are reverse-replicated to the source get forward migrated again. This can cause the load on Spanner to be almost double the expected QPS, as each write will get reflected twice. Also, it could lead to transient inconsistencies in data under certain cases. To avoid this, stop/delete the forward migration pipeline post cutover. If the forward pipeline is required, add custom filtration rules and build a custom forward migration dataflow template.



### Ignorable errors

Dataflow retries most of the errors. Following errors if shown up in the Dataflow UI can be ignored.


1. File not found exception like below. These are thrown at the time Dataflow workers auto-scale and the work gets reassigned among the workers.

```
java.io.FileNotFoundException: Rewrite from <GCS bucket name>/.temp-beam/<file name> to <GCS file path> has failed
```

2. Spanner DEADLINE_EXCEEDED exception.

3. GC thrashing exception like below

```
Shutting down JVM after 8 consecutive periods of measured GC thrashing.
```

4. Large amount of logging can result in below. This does not halt the Dataflow job from processing.

```
Throttling logger worker. It used up its 30s quota for logs in only 17.465s
```

5. Ephemeral network glitches results in below ignorable error.

```
StatusRuntimeException: UNAVAILABLE: ping timeout
```


### Retry of Reverse Replication DLQ

When running to reprocess the DLQ directory, you can run the Dataflow job in one of two retry modes depending on your pipeline state:
*   **`retryDLQ`**: Use this mode if the regular pipeline is concurrently running and pointing to the same DLQ directory. `retryDLQ` consumes only severe errors.
*   **`retryAllDLQ`**: Use this mode only if the regular pipeline is stopped. `retryAllDLQ` consumes errors from both the `retry` and `severe` buckets. **WARNING:** Do NOT run `retryAllDLQ` concurrently with an active regular pipeline as they will conflict.

#### End State Monitoring

`retryDLQ` operates batch pipeline and will automatically consume all isolated DLQ files in the `severe` bucket natively and self-terminate with a status of `SUCCEEDED` when it completes.

However, because the continuous reader watches the `retry/` directory indefinitely in `regular` and `retryAllDLQ` modes, the job graph will remain RUNNING indefinitely for those modes. To know when all errors have finished their retry cycles:
* **Dataflow Counters and Throughput Graph Check:** Flatlined counters (e.g., successful events, elementsReconsumedFromDeadLetterQueue, Event retries_COUNT) staying fixed for several minutes indicate there is no throughput in flight.
* **GCS Bucket Check:** When the `retry/` folder sits completely empty for a cooldown period (e.g., 5 minutes), it is safe to stop the job.

## Reverse Replication Limitations

The following sections list the known limitations that exist currently with the Reverse Replication flows:

1. Currently MySQL, PostgreSQL, Cassandra, and Cloud Spanner destination databases are supported (selected via the `sourceType` parameter: `mysql`, `postgresql`, `cassandra`, `spanner`).
    - For Cloud Spanner targets, only single-destination replication is supported (multi-database sharding across Spanner targets is not supported).
2. If forward migration and reverse replication are running in parallel, there is no mechanism to prevent the forward migration of data that was written to source via the reverse replication flow. The impact of this is unnecessary processing of redundant data. The best practice is to start reverse replication post cutover when forward migration has ended.
3. Schema changes are not supported.
4. Session file modifications to add backticks in table or column names is not supported.
5. Certain transformations are not supported, below section lists those:

### Reverse transformations
Reverse transformation can not be supported for following scenarios out of the box:

1. The table in original database has single column while in Spanner it’s split into multiple - example POINT to X,Y coordinates
2. Adding column in Spanner that does not exist in source - in this case the column cannot be replicated
3. Deleting column in Spanner that is mandatory in source
4. Spanner PK is UUID while source PK is auto-increment key
5. Spanner table has more columns as part of PK than the source - in this case the source records having the same values as the partial primary keys are updated
6. Spanner columns have greater length of string columns than source
7. Spanner columns have different data type than source
8. CLOB will not be read from GCS and put in source
9. DELETES on Spanner that have Primary key columns different from the Source database column - such records will be dropped
10. Primary key of the source table cannot be determined - such records will be dropped
11. **PostgreSQL:** Replicating array columns to native PostgreSQL array types (e.g., `varchar[]`) is not fully supported and is converted to comma-separated strings instead.
12. **PostgreSQL:** Writing to non-default schemas (namespaces) is not supported; records will be written to the default schema of the connected user.

In the above cases, custom code will need to be written to perform reverse transformation.Refer the [customization](#customize) section for the source code to extend and write these custom transforms.

## When to perform cut-back

In the event that cut-back is needed to start serving from the original database instead for Spanner, following should be taken care:

1. Ensure that there is a validation solution to place to validate the Spanner and source database records.
2. There should bo no severe errors.
3. There should be no retryable errors.
4. The success_record_count should ideally match the value of total_spanner_writes minus fwd_migration_filtered_record_count. This indicates that the total number of successful records aligns with the data records read by SpannerIO, less any records filtered due to a forward migration transaction tag.

It's important to note that these metrics are approximate and should be treated as indicators, not absolute guarantees of 100% accuracy.

**Important Considerations for Metric Reliability**

For these metrics to be reliable, ensure there are no Dataflow worker restarts. If workers restart, there's a chance the same record might be re-processed by a specific stage, skewing your counts. You can check for worker restarts in the Dataflow UI by navigating to Job metrics -> CPU utilization.

Additionally, to determine an approximate downtime during cutover, rely on the replication_lag_in_seconds metric.

### What to do when there are worker restarts or the metrics do not match

1. Count the number of rows in Spanner and source databae - this may take long, but is it the only definitive way. If the reverse replication is still going on - the counts would not match due to replication lag - and an acceptable RPO should be considered to cut-back.

2. If the count of records is not possible - check the DataWatermark of the Write to SourceDb stage. This gives a rough estimate of the lag between Spanner and Source. Consider taking some buffer - say 5 minutes and add this to the lag. If this lag is acceptable - perform the cutback else wait for the pipeline to catchup. In addition to the DataWatermark, also check the DataFreshness and the mean replication lag for the shards, and once it is under acceptable RPO, cut-back can be done. Querying these metrics is listed in the [metrics](#metrics-for-dataflow-job) section.
   Also, [alerts](https://cloud.google.com/monitoring/alerts) can be set up when the replciation lag, DataFreshness or DataWatermarks cross a threshold to take debugging actions.

### What to do in case of pause and resume scenarios

While it should be rare to pause a running template and start it again, in case a need arises, follow these instructions:

1. Always give a startTimestamp when launching the template in regular mode. Use the same startTimestamp when re-running the template. This will ensure no change stream records are lost and de-duplication is handled by checking the shadow tables.
2. In case of re-run, use the same metadata database so the shadow tables are present with data of committed timestamps.
3. The change streams only have 7 days of maximum retention, ensure that the rerun does not cross this retention period. Meaning, the startTimestamp should not be less that the retention period.
4. Due to a current Beam bug, ensure that the change stream metadata table is deleted from the metadata database before re-run. This table will be of naming format ```Metadata_<metadata database name>_<uuid>```
5. The template does not Drain due to change stream constant polling, hence it will need to be forcefully cancelled. However, upon re-run, since the startTimestamp is the same, it would re-read the change streams and there will not be data-loss.

#### What to do when job has been running for duration longer than change stream retention
If the job has been running for longer than the change stream retention period, then:
1. Set the startTimestamp to current date - change stream retention period.
2. To avoid data-loss, ensure that the DataFreshness for the Write to SourceDb stage has not crossed the change stream retention period, meaning it should not cross 7 days - this would be an unlikey event and if alerts are set-up, it should be caught early on.
3. If there are any records on the retry directory, do the below:
- Before pausing the job,remove the [GCS notification](https://cloud.google.com/storage/docs/reporting-changes#removing)
- Stop the job
- Recursively [copy](https://cloud.google.com/sdk/gcloud/reference/storage/cp) the retry files to a different bucket
- Delete and re-create the retry directory in GCS
- [Create](https://cloud.google.com/storage/docs/reporting-changes#enabling) the notification again on the retry directory
- Recursively copy the files back to the retry directory - from the bucket it was copied to in earlier step. This step will create PubSub notifications for the retry files which the re-run job will process. This ensures that any retry records, even with commit timestamp less than the change stream retntion - will be preserved for re-run.


## Best practices

1. Set the change stream retention period to maximum value of 7 days to avoid any data loss.

2. The metrics give good indication of the progress of the pipeline, it is good to setup [dashboards](https://cloud.google.com/monitoring/charts/dashboards) to monitor the progress.

3. Use a different database for the metadata tables than the Spanner database to avoid load.


8. Reverse replication should start once the forward migration has ended and not in parallel to forward migration. This is to avoid reverse replicated writes to source flowing back to forward migration jobs.

## Customize

The Dataflow jobs can be customized. Some use cases could be:

1. To customize the logic to filter records from reverse replication.
2. To handle some custom reverse transformation scenarios.
3. To customize shard level routing.

To customize, checkout the open source template, add the custom logic, build and launch the open source template.

Refer to [Spanner to SourceDb template](https://github.com/GoogleCloudPlatform/DataflowTemplates/tree/main/v2/spanner-to-sourcedb) on how to build and customize this.


### Shard routing customization

In order to make it easier for users to customize the shard routing logic, the template accepts a GCS path that points to a custom jar and another input parameter that accepts the custom class name, which are used to invoke custom logic to perform shard identification.

Steps to perfrom customization:
1. Write custom shard id fetcher logic [CustomShardIdFetcher.java](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/v2/spanner-custom-shard/src/main/java/com/custom/CustomShardIdFetcher.java). Details of the ShardIdRequest class can be found [here](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/v2/spanner-migrations-sdk/src/main/java/com/google/cloud/teleport/v2/spanner/utils/ShardIdRequest.java).
2. Build the [JAR](https://github.com/GoogleCloudPlatform/DataflowTemplates/tree/main/v2/spanner-custom-shard) and upload the jar to GCS
3. Invoke the reverse replication flow by passing the custom jar path and custom class path.
4. If any custom parameters are needed in the custom shard identification logic, they can be passed via the *shardingCustomParameters* input to the runner. These parameters will be passed to the *init* method of the custom class. The *init* method is invoked once per worker setup.

### Reverse transformation customization

In order to make it easier for users to provide custom reverse transformation logic, the template accepts a GCS path that points to a custom jar, the custom class name and a GCS path for writing the filtered records. These parameters are used to invoke custom logic to perform reverse transformation.

Steps to perform customization:
1. Write custom transformation logic [CustomTransformationFetcher.java](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/v2/spanner-custom-shard/src/main/java/com/custom/CustomTransformationFetcher.java). Details of the MigrationTransformationRequest class can be found [here](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/v2/spanner-migrations-sdk/src/main/java/com/google/cloud/teleport/v2/spanner/utils/MigrationTransformationRequest.java).
2. Build the [JAR](https://github.com/GoogleCloudPlatform/DataflowTemplates/tree/main/v2/spanner-custom-shard) and upload the jar to GCS
3. Invoke the reverse replication flow by passing the custom jar path and the custom class path.
4. If any events are filtered/skipped during the reverse transformation they can be written to a GCS directory by passing the GCS path via the *filterEventsDirectoryName* input to the runner.
5. If any custom parameters are needed in the custom transformation logic, they can be passed via the *transformationCustomParameters* input to the runner. These parameters will be passed to the *init* method of the custom class. The *init* method is invoked once per worker setup.

> **Note:** `toSourceRow()` output values are bound strictly as query parameters (raw data), never as SQL fragments. Do **not** wrap string values in single quotes (`'abc'`) or return SQL expressions (such as `now()` or `decode(...)`), as quotes and function calls will be stored literally or rejected by the database.
>
> For SQL Server, return a `byte[]` (or hexadecimal text such as `0x4142`) for `binary`, `varbinary` and `image` columns, since SQL Server does not convert other strings to binary values.

## Cost

1. Cloud Spanner change stream incur additional storage requirement, refer [here](https://cloud.google.com/spanner/docs/change-streams#data-retention).
2. For Dataflow pricing, refer [here](https://cloud.google.com/dataflow/pricing)
3. For GCS pricing, refer [here](https://cloud.google.com/storage/pricing).
4. For PubSub pricing, refer [here](https://cloud.google.com/pubsub/pricing).

## Contact us

Have a question? We are [here](https://cloud.google.com/support).
