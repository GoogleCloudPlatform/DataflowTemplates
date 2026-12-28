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
package com.google.cloud.teleport.v2.templates.endtoend;

import static com.google.common.truth.Truth.assertWithMessage;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatPipeline;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.cloud.teleport.v2.spanner.sqlserverutils.SQLServerITContainer;
import com.google.cloud.teleport.v2.templates.GCSSpannerDV;
import com.google.cloud.teleport.v2.templates.GCSSpannerDVTestAsserts;
import com.google.cloud.teleport.v2.templates.GCSSpannerDVTestAsserts.TableValidationStatsDto;
import com.google.cloud.teleport.v2.templates.GCSSpannerDVTestAsserts.ValidationSummaryDto;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.stream.Collectors;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.it.common.PipelineLauncher.LaunchInfo;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.cloudsql.CloudSqlServerResourceManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * End-to-End Integration test validating the migration and validation of all supported data types
 * from SQL Server to Spanner.
 *
 * <p>The test runs two pipelines: the bulk migration (SourceDbToSpanner), which writes the source
 * rows to Spanner and to Avro files on GCS, and the data validation (GCSSpannerDV), which compares
 * those Avro files with the rows in Spanner.
 *
 * <p>The SQL Server schema has one table per data type mapping, and the Spanner schema uses the
 * default data type mapping of Spanner Migration Tool (SMT), except for the {@code *_to_string}
 * tables (see the known exclusions in the test method). Each table has 4 rows: a standard value, a
 * minimum value, a maximum value and NULL.
 *
 * <p>The source is a SQL Server container shared by the tests of the JVM ({@link
 * SQLServerITContainer}), published on {@code -DhostIp} so that the Dataflow workers can reach it.
 */
@Category({TemplateIntegrationTest.class, SkipDirectRunnerTest.class})
@RunWith(JUnit4.class)
@TemplateIntegrationTest(GCSSpannerDV.class)
public class BulkMigrationAndValidationSQLServerAllDataTypesE2EIT extends EndToEndTestingITBase {

  private static final String SPANNER_DDL_RESOURCE =
      "BulkMigrationAndValidationSQLServerAllDataTypesE2EIT/spanner-schema.sql";
  private static final String SQLSERVER_DDL_RESOURCE =
      "BulkMigrationAndValidationSQLServerAllDataTypesE2EIT/sqlserver-data-types.sql";

  private static final long ROWS_PER_TABLE = 4L;

  /** The tables created by {@link #SQLSERVER_DDL_RESOURCE}, one per data type mapping. */
  private static final List<String> TABLES =
      List.of(
          "tinyint_table",
          "smallint_table",
          "int_table",
          "bigint_table",
          "bit_table",
          "float_table",
          "real_table",
          "decimal_to_string_table",
          "numeric_to_string_table",
          "money_to_string_table",
          "smallmoney_to_string_table",
          "date_table",
          "time_table",
          "datetime_table",
          "datetime2_table",
          "smalldatetime_table",
          "datetimeoffset_table",
          "char_table",
          "varchar_table",
          "varchar_max_table",
          "text_table",
          "nchar_table",
          "nvarchar_table",
          "nvarchar_max_table",
          "ntext_table",
          "binary_table",
          "varbinary_table",
          "varbinary_max_table",
          "image_table",
          "uniqueidentifier_table",
          "xml_table",
          "rowversion_table",
          "timestamp_table");

  private static SQLServerITContainer sharedSqlServerContainer;

  private CloudSqlServerResourceManager sqlServerResourceManager;
  private TimeZone originalTimeZone;

  @Before
  public void setUp() throws IOException {
    originalTimeZone = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));

    sqlServerResourceManager = setUpSqlServerResourceManager();
    spannerResourceManager = setUpSpannerResourceManager();
    bigQueryResourceManager = setUpBigQueryResourceManager();
    bigQueryResourceManager.createDataset(REGION);
  }

  private CloudSqlServerResourceManager setUpSqlServerResourceManager() {
    synchronized (BulkMigrationAndValidationSQLServerAllDataTypesE2EIT.class) {
      if (sharedSqlServerContainer == null) {
        sharedSqlServerContainer = SQLServerITContainer.start(/* enableCdc= */ false);
      }
      return sharedSqlServerContainer.createResourceManager(testName);
    }
  }

  @After
  public void tearDown() {
    if (originalTimeZone != null) {
      TimeZone.setDefault(originalTimeZone);
    }
    ResourceManagerUtils.cleanResources(
        sqlServerResourceManager, flexTemplateDataflowJobResourceManager);
    // Spanner and BigQuery are automatically cleaned up in tearDownBase()
  }

  @Test
  public void testAllDataTypesSQLServerToSpanner() throws IOException, InterruptedException {
    /*
     * Testing Methodology & Constraints:
     * 1. Isolated Testing: Each mapping is simulated within a distinct table to isolate and identify
     *    datatype-specific errors cleanly.
     * 2. Edge Case Coverage: 4 rows are inserted per table: a Standard value, a Minimum boundary
     *    value, a Maximum boundary value, and a NULL value. For string and binary types the minimum
     *    is the empty value, and Unicode types use non-ASCII text in the standard row.
     * 3. Generated Values: rowversion and timestamp cannot be set or NULL, so their 4 rows hold
     *    values generated by SQL Server.
     * 4. Spanner Payload Limits: SQL Server supports up to 2GB for large-value types (text, ntext,
     *    image, xml and the (MAX) types). We clamp their maximum test values to 2621440 characters
     *    or bytes, the Spanner STRING(MAX) limit.
     * 5. UUIDs: SQL Server returns uniqueidentifier values in uppercase, while Spanner returns UUID
     *    values in lowercase. The uniqueidentifier table checks that DV still matches them.
     * 6. Known Exclusions:
     *      - DECIMAL, NUMERIC, MONEY and SMALLMONEY to Spanner NUMERIC (the SMT default) are skipped
     *        due to padding mismatches (b/544589449). These types are covered through their STRING
     *        mapping (the *_to_string tables) instead.
     *      - JSON-to-JSON mappings are skipped due to whitespace minification bugs (b/546487364).
     */
    executeSqlScript(sqlServerResourceManager, SQLSERVER_DDL_RESOURCE);
    createSpannerDDL(spannerResourceManager, SPANNER_DDL_RESOURCE);

    String gcsOutputDirectory = "gs://" + artifactBucketName + "/" + testId;

    // Launch Bulk Pipeline (SourceDbToSpanner)
    LaunchInfo bulkJobInfo =
        launchBulkDataflowJob(
            testName, spannerResourceManager, gcsClient, sqlServerResourceManager, null, false);
    assertThatPipeline(bulkJobInfo).isRunning();
    PipelineOperator.Result bulkResult =
        pipelineOperator().waitUntilDone(createConfig(bulkJobInfo));
    assertThatResult(bulkResult).isLaunchFinished();

    // Assert on Spanner rows to verify the bulk job migrated every table
    for (String table : TABLES) {
      assertWithMessage("Rows migrated to Spanner table %s", table)
          .that(spannerResourceManager.getRowCount(table))
          .isEqualTo(ROWS_PER_TABLE);
    }

    // Launch Validation Pipeline (GCSSpannerDV)
    LaunchConfig.Builder dvOptions = LaunchConfig.builder(testName, specPath);
    LaunchInfo validationJobInfo =
        launchDataflowJob(
            dvOptions,
            testName,
            PROJECT,
            spannerResourceManager,
            bigQueryResourceManager.getDatasetId(),
            gcsOutputDirectory,
            null,
            null,
            null,
            null,
            null,
            null);

    assertThatPipeline(validationJobInfo).isRunning();
    PipelineOperator.Result validationResult =
        pipelineOperator().waitUntilDone(createConfig(validationJobInfo));
    assertThatResult(validationResult).isLaunchFinished();

    // Assert BigQuery Validation Results (Expect PERFECT MATCH)
    GCSSpannerDVTestAsserts.assertValidationSummary(
        bigQueryResourceManager,
        Collections.singletonList(
            new ValidationSummaryDto(
                /* status= */ "MATCH",
                /* totalTablesValidated= */ (long) TABLES.size(),
                /* totalRowsMatched= */ TABLES.size() * ROWS_PER_TABLE,
                /* totalRowsMismatched= */ 0L,
                /* tablesWithMismatches= */ "")));

    GCSSpannerDVTestAsserts.assertTableValidationStats(
        bigQueryResourceManager,
        TABLES.stream()
            .map(
                table ->
                    new TableValidationStatsDto(
                        /* schemaName= */ null,
                        /* tableName= */ table,
                        /* status= */ "MATCH",
                        /* sourceRowCount= */ ROWS_PER_TABLE,
                        /* destinationRowCount= */ ROWS_PER_TABLE,
                        /* matchedRowCount= */ ROWS_PER_TABLE,
                        /* mismatchRowCount= */ 0L))
            .collect(Collectors.toList()));
  }
}
