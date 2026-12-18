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
package com.google.cloud.teleport.v2.templates.loadtesting;

import static org.junit.Assume.assumeTrue;

import com.google.cloud.teleport.metadata.SkipDirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateLoadTest;
import com.google.cloud.teleport.v2.templates.DataStreamToSpanner;
import java.io.IOException;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.cloudsql.CloudSqlServerResourceManager;
import org.apache.beam.it.gcp.datastream.JDBCSource;
import org.apache.beam.it.gcp.datastream.SqlServerSource;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Backfill load test for {@link DataStreamToSpanner} template with a SQL Server source.
 *
 * <p>Creates its own database on a static Cloud SQL for SQL Server instance, seeds {@code
 * numTables} tables with {@code rowsPerTable} rows each, and waits until every row reaches Spanner.
 * The database is dropped at the end of the test.
 *
 * <p>Required system properties: {@code cloudSqlServerHost}, {@code cloudProxySqlServerPort},
 * {@code cloudProxySqlServerUsername}, {@code cloudProxySqlServerPassword}. Optional: {@code
 * numTables} (default 10), {@code rowsPerTable} (default 1000000), {@code maxWorkers} and {@code
 * numWorkers} (default to the base class values).
 */
@Category({TemplateLoadTest.class, SkipDirectRunnerTest.class})
@TemplateLoadTest(DataStreamToSpanner.class)
@RunWith(JUnit4.class)
public class SQLServerDataStreamToSpannerManualLT extends DataStreamToSpannerLTBase {

  private static final Logger LOG =
      LoggerFactory.getLogger(SQLServerDataStreamToSpannerManualLT.class);

  private static final String TABLE_PREFIX = "person";
  private static final int SEED_BATCH_SIZE = 1_000_000;

  private CloudSqlServerResourceManager sqlServerResourceManager;

  @Override
  protected String getDatastreamSourceType() {
    return "sqlserver";
  }

  @Test
  public void backfillSqlServer() throws IOException, ParseException, InterruptedException {
    String host = System.getProperty("cloudSqlServerHost");
    String port = System.getProperty("cloudProxySqlServerPort");
    String username = System.getProperty("cloudProxySqlServerUsername");
    String password = System.getProperty("cloudProxySqlServerPassword");
    assumeTrue(
        "Skipping: set -DcloudSqlServerHost, -DcloudProxySqlServerPort,"
            + " -DcloudProxySqlServerUsername and -DcloudProxySqlServerPassword",
        host != null && port != null && username != null && password != null);
    int numTables = Integer.parseInt(System.getProperty("numTables", "10"));
    int rowsPerTable = Integer.parseInt(System.getProperty("rowsPerTable", "1000000"));

    setUpResourceManagers(null);
    // Creates a uniquely named database with CDC enabled on it. Datastream rejects the stream if
    // CDC is not enabled on the database, and enables it on the tables itself when it starts.
    sqlServerResourceManager =
        CloudSqlServerResourceManager.builder("lt_live_" + testName)
            .maybeUseStaticInstance(host, Integer.parseInt(port), username, password)
            .build();

    List<String> tableNames = new ArrayList<>();
    List<String> spannerDdls = new ArrayList<>();
    HashMap<String, Integer> tables = new HashMap<>();
    for (int i = 1; i <= numTables; i++) {
      String table = TABLE_PREFIX + i;
      tableNames.add(table);
      tables.put(table, rowsPerTable);
      sqlServerResourceManager.runSQLUpdate(
          String.format(
              "CREATE TABLE %s (id BIGINT NOT NULL PRIMARY KEY, first_name1 VARCHAR(500),"
                  + " last_name1 VARCHAR(500), first_name2 VARCHAR(500), last_name2 VARCHAR(500),"
                  + " first_name3 VARCHAR(500), last_name3 VARCHAR(500))",
              table));
      spannerDdls.add(
          String.format(
              "CREATE TABLE %s (id INT64 NOT NULL, first_name1 STRING(500),"
                  + " last_name1 STRING(500), first_name2 STRING(500), last_name2 STRING(500),"
                  + " first_name3 STRING(500), last_name3 STRING(500)) PRIMARY KEY(id)",
              table));
    }
    spannerResourceManager.executeDdlStatements(spannerDdls);
    seedTables(tableNames, rowsPerTable);

    JDBCSource sqlServerSource =
        SqlServerSource.builder(
                sqlServerResourceManager.getHost(),
                sqlServerResourceManager.getUsername(),
                sqlServerResourceManager.getPassword(),
                sqlServerResourceManager.getPort(),
                sqlServerResourceManager.getDatabaseName())
            .setAllowedTables(Map.of("dbo", tableNames))
            .build();

    HashMap<String, Object> environmentOptions = new HashMap<>();
    if (System.getProperty("maxWorkers") != null) {
      environmentOptions.put("maxWorkers", Integer.parseInt(System.getProperty("maxWorkers")));
    }
    if (System.getProperty("numWorkers") != null) {
      environmentOptions.put("numWorkers", Integer.parseInt(System.getProperty("numWorkers")));
    }
    runLoadTest(tables, sqlServerSource, new HashMap<>(), environmentOptions);
  }

  /** Seeds each table server-side with {@code rowsPerTable} rows, in batches. */
  private void seedTables(List<String> tableNames, int rowsPerTable) {
    for (String table : tableNames) {
      LOG.info("Seeding {} rows into {}", rowsPerTable, table);
      for (long start = 0; start < rowsPerTable; start += SEED_BATCH_SIZE) {
        long count = Math.min(SEED_BATCH_SIZE, rowsPerTable - start);
        sqlServerResourceManager.runSQLUpdate(
            String.format(
                "INSERT INTO %s SELECT TOP (%d) %d + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)),"
                    + " REPLICATE('a', 100), REPLICATE('b', 100), REPLICATE('c', 100),"
                    + " REPLICATE('d', 100), REPLICATE('e', 100), REPLICATE('f', 100)"
                    + " FROM sys.all_columns a CROSS JOIN sys.all_columns b",
                table, count, start));
      }
    }
  }

  @After
  @Override
  public void cleanUp() throws IOException {
    // Delete the stream first, then disable CDC so that the database can be dropped.
    super.cleanUp();
    if (sqlServerResourceManager != null) {
      try {
        sqlServerResourceManager.runSQLUpdate(
            String.format(
                "EXEC msdb.dbo.gcloudsql_cdc_disable_db '%s'",
                sqlServerResourceManager.getDatabaseName()));
      } catch (Exception e) {
        LOG.warn("Failed to disable CDC on {}", sqlServerResourceManager.getDatabaseName(), e);
      }
    }
    ResourceManagerUtils.cleanResources(sqlServerResourceManager);
  }
}
