/*
 * Copyright (C) 2020 Google LLC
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
package com.google.cloud.teleport.v2.datastream.transforms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.teleport.v2.coders.FailsafeElementCoder;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Map;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for FormatDatastreamRecordToJson function. These check appropriate Avro-to-Json conv. */
@RunWith(JUnit4.class)
public class FormatDatastreamJsonToJsonTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static final String EXAMPLE_DATASTREAM_JSON =
      "{\"uuid\":\"00c32134-f50e-4460-a6c0-399900010010\",\"read_timestamp\":\"2021-12-25"
          + " 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\",\"object\":\"HR_JOBS\",\"read_method\":\"oracle-backfill\",\"stream_name\":\"projects/402074789819/locations/us-central1/streams/destroy\",\"schema_key\":\"ebdb5545a7610cee7b1caae4a45dec7fd3b46fdc\",\"sort_keys\":[1640410924408,1706664,\"\",0],\"source_metadata\":{\"schema\":\"HR\",\"table\":\"JOBS\",\"database\":\"XE\",\"row_id\":\"AAAEARAAEAAAAC9AAS\",\"scn\":1706664,\"is_deleted\":false,\"change_type\":\"INSERT\",\"ssn\":0,\"rs_id\":\"\",\"tx_id\":null,\"log_file\":\"\",\"primary_keys\":[\"JOB_ID\"]},\"payload\":{\"JOB_ID\":\"PR_REP\",\"JOB_TITLE\":\"Public"
          + " Relations Representative\",\"MIN_SALARY\":4500,\"MAX_SALARY\":10500}}";

  private static final String EXAMPLE_DATASTREAM_RECORD =
      "{\"_metadata_stream\":\"my-stream\",\"_metadata_timestamp\":1640410924,\"_metadata_read_timestamp\":1640410924,\"_metadata_read_method\":\"oracle-backfill\",\"_metadata_source_type\":\"oracle\",\"_metadata_deleted\":false,\"_metadata_database\":\"XE\",\"_metadata_schema\":\"HR\",\"_metadata_table\":\"JOBS\",\"_metadata_change_type\":\"INSERT\",\"_metadata_primary_keys\":[\"JOB_ID\"],\"_metadata_uuid\":\"00c32134-f50e-4460-a6c0-399900010010\",\"_metadata_row_id\":\"AAAEARAAEAAAAC9AAS\",\"_metadata_scn\":1706664,\"_metadata_ssn\":0,\"_metadata_rs_id\":\"\",\"_metadata_tx_id\":null,\"JOB_ID\":\"PR_REP\",\"JOB_TITLE\":\"Public"
          + " Relations"
          + " Representative\",\"MIN_SALARY\":4500,\"MAX_SALARY\":10500,\"rowid\":\"AAAEARAAEAAAAC9AAS\",\"_metadata_source\":{\"schema\":\"HR\",\"table\":\"JOBS\",\"database\":\"XE\",\"row_id\":\"AAAEARAAEAAAAC9AAS\",\"scn\":1706664,\"is_deleted\":false,\"change_type\":\"INSERT\",\"ssn\":0,\"rs_id\":\"\",\"tx_id\":null,\"log_file\":\"\",\"primary_keys\":[\"JOB_ID\"]}}";

  private static final String EXAMPLE_SQLSERVER_JSON =
      "{\"uuid\":\"00c32134-f50e-4460-a6c0-399900010011\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"dbo_EMPLOYEES\","
          + "\"read_method\":\"sqlserver-cdc\","
          + "\"stream_name\":\"projects/123456/locations/us-central1/streams/sqlserver-stream\","
          + "\"schema_key\":\"abc123\","
          + "\"sort_keys\":[1640410924408],"
          + "\"source_metadata\":{"
          + "\"schema\":\"dbo\","
          + "\"table\":\"EMPLOYEES\","
          + "\"database\":\"mydb\","
          + "\"lsn\":\"00000025:00000728:0003\","
          + "\"tx_id\":\"1234\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"primary_keys\":[\"EMPLOYEE_ID\"]},"
          + "\"payload\":{\"EMPLOYEE_ID\":101,\"FIRST_NAME\":\"John\",\"LAST_NAME\":\"Doe\"}}";

  // MySQL sort_keys hold strings; the null element checks that nulls are kept.
  private static final String EXAMPLE_MYSQL_JSON =
      "{\"uuid\":\"00c32134-f50e-4460-a6c0-399900010012\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"mydb_EMPLOYEES\","
          + "\"read_method\":\"mysql-cdc-binlog\","
          + "\"stream_name\":\"projects/123456/locations/us-central1/streams/mysql-stream\","
          + "\"schema_key\":\"abc123\","
          + "\"sort_keys\":[1640410924408,\"mysql-bin.000001\",4,null],"
          + "\"source_metadata\":{"
          + "\"table\":\"EMPLOYEES\","
          + "\"database\":\"mydb\","
          + "\"log_file\":\"mysql-bin.000001\","
          + "\"log_position\":4,"
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"primary_keys\":[\"EMPLOYEE_ID\"]},"
          + "\"payload\":{\"EMPLOYEE_ID\":102,\"FIRST_NAME\":\"Jane\"}}";

  private static final String JSON_WITHOUT_SORT_KEYS =
      "{\"uuid\":\"00c32134-f50e-4460-a6c0-399900010013\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"dbo_EMPLOYEES\","
          + "\"read_method\":\"sqlserver-cdc\","
          + "\"stream_name\":\"projects/123456/locations/us-central1/streams/sqlserver-stream\","
          + "\"schema_key\":\"abc123\","
          + "\"source_metadata\":{"
          + "\"schema\":\"dbo\","
          + "\"table\":\"EMPLOYEES\","
          + "\"database\":\"mydb\","
          + "\"lsn\":\"00000025:00000728:0004\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"primary_keys\":[\"EMPLOYEE_ID\"]},"
          + "\"payload\":{\"EMPLOYEE_ID\":103}}";

  private static final String EXPECTED_SQLSERVER_RECORD =
      "{\"_metadata_stream\":\"my-stream\","
          + "\"_metadata_timestamp\":1640410924,"
          + "\"_metadata_read_timestamp\":1640410924,"
          + "\"_metadata_read_method\":\"sqlserver-cdc\","
          + "\"_metadata_source_type\":\"sqlserver\","
          + "\"_metadata_deleted\":false,"
          + "\"_metadata_database\":\"mydb\","
          + "\"_metadata_schema\":\"dbo\","
          + "\"_metadata_table\":\"EMPLOYEES\","
          + "\"_metadata_change_type\":\"INSERT\","
          + "\"_metadata_primary_keys\":[\"EMPLOYEE_ID\"],"
          + "\"_metadata_uuid\":\"00c32134-f50e-4460-a6c0-399900010011\","
          + "\"_metadata_lsn\":\"00000025:00000728:0003\","
          + "\"_metadata_tx_id\":\"1234\","
          + "\"EMPLOYEE_ID\":101,"
          + "\"FIRST_NAME\":\"John\","
          + "\"LAST_NAME\":\"Doe\","
          + "\"_metadata_source\":{"
          + "\"schema\":\"dbo\","
          + "\"table\":\"EMPLOYEES\","
          + "\"database\":\"mydb\","
          + "\"lsn\":\"00000025:00000728:0003\","
          + "\"tx_id\":\"1234\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"primary_keys\":[\"EMPLOYEE_ID\"]}}";

  private static final String EXAMPLE_DATASTREAM_RECORD_WITH_HASH_ROWID =
      "{\"_metadata_stream\":\"my-stream\",\"_metadata_timestamp\":1640410924,\"_metadata_read_timestamp\":1640410924,\"_metadata_read_method\":\"oracle-backfill\",\"_metadata_source_type\":\"oracle\",\"_metadata_deleted\":false,\"_metadata_database\":\"XE\",\"_metadata_schema\":\"HR\",\"_metadata_table\":\"JOBS\",\"_metadata_change_type\":\"INSERT\",\"_metadata_primary_keys\":[\"JOB_ID\"],\"_metadata_uuid\":\"00c32134-f50e-4460-a6c0-399900010010\",\"_metadata_row_id\":1019670290924988842,\"_metadata_scn\":1706664,\"_metadata_ssn\":0,\"_metadata_rs_id\":\"\",\"_metadata_tx_id\":null,\"JOB_ID\":\"PR_REP\",\"JOB_TITLE\":\"Public"
          + " Relations"
          + " Representative\",\"MIN_SALARY\":4500,\"MAX_SALARY\":10500,\"rowid\":1019670290924988842,\"_metadata_source\":{\"schema\":\"HR\",\"table\":\"JOBS\",\"database\":\"XE\",\"row_id\":\"AAAEARAAEAAAAC9AAS\",\"scn\":1706664,\"is_deleted\":false,\"change_type\":\"INSERT\",\"ssn\":0,\"rs_id\":\"\",\"tx_id\":null,\"log_file\":\"\",\"primary_keys\":[\"JOB_ID\"]}}";

  private static final String SQLSERVER_JSON_WITH_REPLICATION_INDEX =
      "{\"uuid\":\"test-uuid-ri\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"dbo_ORDERS\","
          + "\"read_method\":\"sqlserver-cdc\","
          + "\"stream_name\":\"projects/123/locations/us-central1/streams/s\","
          + "\"source_metadata\":{"
          + "\"schema\":\"dbo\","
          + "\"table\":\"ORDERS\","
          + "\"database\":\"mydb\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"replication_index\":[\"order_id\"]},"
          + "\"payload\":{\"ORDER_ID\":1}}";

  private static final String ORACLE_JSON_WITH_NO_KEYS =
      "{\"uuid\":\"test-uuid-none\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"HR_EMPLOYEES\","
          + "\"read_method\":\"oracle-backfill\","
          + "\"stream_name\":\"projects/123/locations/us-central1/streams/s\","
          + "\"sort_keys\":[1640410924408,0,\"\",0],"
          + "\"source_metadata\":{"
          + "\"schema\":\"HR\","
          + "\"table\":\"EMPLOYEES\","
          + "\"database\":\"XE\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\"},"
          + "\"payload\":{\"EMP_ID\":1}}";

  private static final String JSON_WITH_BOTH_KEYS =
      "{\"uuid\":\"test-uuid-both\","
          + "\"read_timestamp\":\"2021-12-25 05:42:04.408\","
          + "\"source_timestamp\":\"2021-12-25T05:42:04.408\","
          + "\"object\":\"dbo_ITEMS\","
          + "\"read_method\":\"sqlserver-cdc\","
          + "\"stream_name\":\"projects/123/locations/us-central1/streams/s\","
          + "\"source_metadata\":{"
          + "\"schema\":\"dbo\","
          + "\"table\":\"ITEMS\","
          + "\"database\":\"mydb\","
          + "\"is_deleted\":false,"
          + "\"change_type\":\"INSERT\","
          + "\"primary_keys\":[\"id\"],"
          + "\"replication_index\":[\"repl_col\"]},"
          + "\"payload\":{\"ID\":1}}";

  @Test
  public void testProcessElement_validJson() {
    Map<String, String> renameColumns = ImmutableMap.of("_metadata_row_id", "rowid");

    FailsafeElement<String, String> expectedElement =
        FailsafeElement.of(EXAMPLE_DATASTREAM_RECORD, EXAMPLE_DATASTREAM_RECORD);

    FailsafeElementCoder<String, String> failsafeElementCoder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<FailsafeElement<String, String>> pCollection =
        pipeline
            .apply("CreateInput", Create.of(EXAMPLE_DATASTREAM_JSON))
            .apply(
                "FormatDatastreamJsonToJson",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withRenameColumnValues(renameColumns)
                            .withLowercaseSourceColumns(false)))
            .setCoder(failsafeElementCoder)
            .apply("RemoveTimestampProperty", ParDo.of(new RemoveTimestampPropertyFn()))
            .setCoder(failsafeElementCoder);

    PAssert.that(pCollection).containsInAnyOrder(expectedElement);

    pipeline.run();
  }

  @Test
  public void testProcessElement_hashRowId() {
    Map<String, String> renameColumns = ImmutableMap.of("_metadata_row_id", "rowid");

    FailsafeElement<String, String> expectedElement =
        FailsafeElement.of(
            EXAMPLE_DATASTREAM_RECORD_WITH_HASH_ROWID, EXAMPLE_DATASTREAM_RECORD_WITH_HASH_ROWID);

    FailsafeElementCoder<String, String> failsafeElementCoder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<FailsafeElement<String, String>> pCollection =
        pipeline
            .apply("CreateInput", Create.of(EXAMPLE_DATASTREAM_JSON))
            .apply(
                "FormatDatastreamJsonToJson",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withRenameColumnValues(renameColumns)
                            .withHashRowId(true)
                            .withLowercaseSourceColumns(false)))
            .setCoder(failsafeElementCoder)
            .apply("RemoveDataflowTimestampProperty", ParDo.of(new RemoveTimestampPropertyFn()))
            .setCoder(failsafeElementCoder);

    PAssert.that(pCollection).containsInAnyOrder(expectedElement);

    pipeline.run();
  }

  @Test
  public void testProcessElement_sqlServer() {
    FailsafeElement<String, String> expectedElement =
        FailsafeElement.of(EXPECTED_SQLSERVER_RECORD, EXPECTED_SQLSERVER_RECORD);

    FailsafeElementCoder<String, String> failsafeElementCoder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<FailsafeElement<String, String>> pCollection =
        pipeline
            .apply("CreateInput", Create.of(EXAMPLE_SQLSERVER_JSON))
            .apply(
                "FormatDatastreamJsonToJson",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withLowercaseSourceColumns(false)))
            .setCoder(failsafeElementCoder)
            .apply("RemoveTimestampProperty", ParDo.of(new RemoveTimestampPropertyFn()))
            .setCoder(failsafeElementCoder);

    PAssert.that(pCollection).containsInAnyOrder(expectedElement);

    pipeline.run();
  }

  @Test
  public void testGetPrimaryKeys_sqlServerReplicationIndexFallback() {
    FailsafeElementCoder<String, String> coder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<String> primaryKeys =
        pipeline
            .apply("CreateInput", Create.of(SQLSERVER_JSON_WITH_REPLICATION_INDEX))
            .apply(
                "Format",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withLowercaseSourceColumns(false)))
            .setCoder(coder)
            .apply("ExtractKeys", ParDo.of(new ExtractPrimaryKeysFn()));

    PAssert.that(primaryKeys).containsInAnyOrder("[\"order_id\"]");
    pipeline.run();
  }

  @Test
  public void testGetPrimaryKeys_nullWhenNeitherFieldPresent() {
    FailsafeElementCoder<String, String> coder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<String> primaryKeys =
        pipeline
            .apply("CreateInput", Create.of(ORACLE_JSON_WITH_NO_KEYS))
            .apply(
                "Format",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withLowercaseSourceColumns(false)))
            .setCoder(coder)
            .apply("ExtractKeys", ParDo.of(new ExtractPrimaryKeysFn()));

    PAssert.that(primaryKeys).containsInAnyOrder("null");
    pipeline.run();
  }

  @Test
  public void testGetPrimaryKeys_prefersPrimaryKeysWhenBothPresent() {
    FailsafeElementCoder<String, String> coder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());

    PCollection<String> primaryKeys =
        pipeline
            .apply("CreateInput", Create.of(JSON_WITH_BOTH_KEYS))
            .apply(
                "Format",
                ParDo.of(
                    (FormatDatastreamJsonToJson)
                        FormatDatastreamJsonToJson.create()
                            .withStreamName("my-stream")
                            .withLowercaseSourceColumns(false)))
            .setCoder(coder)
            .apply("ExtractKeys", ParDo.of(new ExtractPrimaryKeysFn()));

    PAssert.that(primaryKeys).containsInAnyOrder("[\"id\"]");
    pipeline.run();
  }

  @Test
  public void testSortKeys_allSources() {
    PCollection<String> sortKeys =
        formatAndExtractSortKeys(
            /* includeSortKeys= */ true,
            EXAMPLE_DATASTREAM_JSON,
            EXAMPLE_SQLSERVER_JSON,
            EXAMPLE_MYSQL_JSON,
            JSON_WITHOUT_SORT_KEYS);

    // Every source gets Datastream's sort_keys as a JSON array, strings and nulls kept as is.
    PAssert.that(sortKeys)
        .containsInAnyOrder(
            "array:[1640410924408,1706664,\"\",0]",
            "array:[1640410924408]",
            "array:[1640410924408,\"mysql-bin.000001\",4,null]",
            "null");
    pipeline.run();
  }

  @Test
  public void testSortKeys_offByDefault() {
    PCollection<String> sortKeys =
        formatAndExtractSortKeys(
            /* includeSortKeys= */ false,
            EXAMPLE_DATASTREAM_JSON,
            EXAMPLE_SQLSERVER_JSON,
            EXAMPLE_MYSQL_JSON);

    PAssert.that(sortKeys).containsInAnyOrder("absent", "absent", "absent");
    pipeline.run();
  }

  @Test
  public void testSortKeys_explicitNullEmptyAndMalformed() {
    String mysqlSortKeys = "\"sort_keys\":[1640410924408,\"mysql-bin.000001\",4,null]";
    PCollection<String> sortKeys =
        formatAndExtractSortKeys(
            /* includeSortKeys= */ true,
            /* lowercaseSourceColumns= */ false,
            EXAMPLE_MYSQL_JSON.replace(mysqlSortKeys, "\"sort_keys\":null"),
            EXAMPLE_MYSQL_JSON.replace(mysqlSortKeys, "\"sort_keys\":[]"),
            EXAMPLE_MYSQL_JSON.replace(mysqlSortKeys, "\"sort_keys\":\"not-an-array\""));

    // Explicit null and a malformed value both become a JSON null (the latter is logged); an empty
    // array stays an empty array.
    PAssert.that(sortKeys).containsInAnyOrder("null", "array:[]", "null");
    pipeline.run();
  }

  @Test
  public void testSortKeys_notOverwrittenBySourceColumn() {
    // A source column that lowercases to _metadata_sort_keys must not replace Datastream's value.
    PCollection<String> sortKeys =
        formatAndExtractSortKeys(
            /* includeSortKeys= */ true,
            /* lowercaseSourceColumns= */ true,
            EXAMPLE_MYSQL_JSON.replace(
                "\"FIRST_NAME\":\"Jane\"",
                "\"FIRST_NAME\":\"Jane\",\"_METADATA_SORT_KEYS\":\"from-source\""));

    PAssert.that(sortKeys).containsInAnyOrder("array:[1640410924408,\"mysql-bin.000001\",4,null]");
    pipeline.run();
  }

  private PCollection<String> formatAndExtractSortKeys(boolean includeSortKeys, String... input) {
    return formatAndExtractSortKeys(includeSortKeys, /* lowercaseSourceColumns= */ false, input);
  }

  private PCollection<String> formatAndExtractSortKeys(
      boolean includeSortKeys, boolean lowercaseSourceColumns, String... input) {
    FailsafeElementCoder<String, String> coder =
        FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());
    FormatDatastreamJsonToJson format =
        (FormatDatastreamJsonToJson)
            FormatDatastreamJsonToJson.create()
                .withStreamName("my-stream")
                .withLowercaseSourceColumns(lowercaseSourceColumns);
    if (includeSortKeys) {
      format.withSortKeys(true);
    }
    return pipeline
        .apply("CreateInput", Create.of(Arrays.asList(input)))
        .apply("Format", ParDo.of(format))
        .setCoder(coder)
        .apply("ExtractSortKeys", ParDo.of(new ExtractSortKeysFn()));
  }

  static class ExtractSortKeysFn extends DoFn<FailsafeElement<String, String>, String> {
    @ProcessElement
    public void processElement(
        @Element FailsafeElement<String, String> element, OutputReceiver<String> out)
        throws JsonProcessingException {
      JsonNode sortKeys =
          new ObjectMapper().readTree(element.getPayload()).get("_metadata_sort_keys");
      if (sortKeys == null) {
        out.output("absent");
      } else if (sortKeys.isArray()) {
        out.output("array:" + sortKeys);
      } else {
        out.output(sortKeys.toString());
      }
    }
  }

  // Static nested DoFn class to remove timestamp property
  static class RemoveTimestampPropertyFn
      extends DoFn<FailsafeElement<String, String>, FailsafeElement<String, String>> {

    @ProcessElement
    public void processElement(
        @Element FailsafeElement<String, String> element,
        OutputReceiver<FailsafeElement<String, String>> out)
        throws JsonProcessingException {
      ObjectMapper mapper = new ObjectMapper();
      JsonNode changeEvent = mapper.readTree(element.getPayload());
      if (changeEvent instanceof ObjectNode) {
        ((ObjectNode) changeEvent).remove("_metadata_dataflow_timestamp");
      }
      out.output(FailsafeElement.of(changeEvent.toString(), changeEvent.toString()));
    }
  }

  static class ExtractPrimaryKeysFn extends DoFn<FailsafeElement<String, String>, String> {
    @ProcessElement
    public void processElement(
        @Element FailsafeElement<String, String> element, OutputReceiver<String> out)
        throws JsonProcessingException {
      JsonNode changeEvent = new ObjectMapper().readTree(element.getPayload());
      JsonNode primaryKeys = changeEvent.get("_metadata_primary_keys");
      out.output(primaryKeys != null ? primaryKeys.toString() : "null");
    }
  }
}
