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

import com.google.cloud.teleport.metadata.TemplateLoadTest;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.SQLDialect;
import com.google.cloud.teleport.v2.templates.SourceDbToSpanner;
import java.io.IOException;
import java.text.ParseException;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineLauncher.LaunchConfig;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Bulk load test for SQL Server to Spanner, with the same shape as {@link
 * PostgreSQLSourceDbToSpannerLT}: 10 tables (table1..table10) with a BIGINT primary key and 10
 * VARCHAR columns.
 *
 * <p>The source is a static, pre-loaded SQL Server database. It is generated once with {@code
 * SourceDbToSpannerLT/sqlserver-source-data-generator.sql}; the full target is 10,500,000 rows per
 * table (~100 GB). The test only reads the source database. The Spanner database and GCS artifacts
 * are created per run and cleaned up.
 *
 * <p>System properties:
 *
 * <ul>
 *   <li>{@code sqlServerHost} (required, the test is skipped when absent)
 *   <li>{@code sqlServerPassword} (required)
 *   <li>{@code sqlServerPort} (default 1433)
 *   <li>{@code sqlServerUsername} (default sqlserver)
 *   <li>{@code sqlServerDatabase} (default lt_bulk_static)
 *   <li>{@code sqlServerRowsPerTable} (default 10500000): rows loaded per table by the generator
 *   <li>{@code sqlServerWorkerSubnetwork} (optional): Dataflow subnetwork for the workers, e.g.
 *       when the source only allows the NAT IPs of that subnetwork. Workers then use private IPs.
 *   <li>{@code sqlServerMaxWorkers}, {@code sqlServerNumWorkers} (optional): override the base
 *       Dataflow worker counts.
 *   <li>{@code sqlServerWorkerMachineType} (optional): Dataflow worker machine type.
 *   <li>{@code sqlServerMaxConnections} (optional): template parameter {@code maxConnections}.
 * </ul>
 */
@Category(TemplateLoadTest.class)
@TemplateLoadTest(SourceDbToSpanner.class)
@RunWith(JUnit4.class)
public class SQLServerSourceDbToSpannerManualLT extends SourceDbToSpannerLTBase {

  private static final int NUM_TABLES = 10;
  private static final String DEFAULT_ROWS_PER_TABLE = "10500000";

  @Test
  public void sqlServerToSpannerBulk100GBTest()
      throws IOException, ParseException, InterruptedException {
    String host = System.getProperty("sqlServerHost");
    assumeTrue(
        "Skipping SQLServerSourceDbToSpannerManualLT: set -DsqlServerHost and -DsqlServerPassword"
            + " to run it against a pre-loaded SQL Server database.",
        !Strings.isNullOrEmpty(host));
    String password = System.getProperty("sqlServerPassword");
    if (Strings.isNullOrEmpty(password)) {
      throw new IllegalArgumentException("-DsqlServerPassword is required with -DsqlServerHost");
    }
    int port = Integer.parseInt(System.getProperty("sqlServerPort", "1433"));
    String username = System.getProperty("sqlServerUsername", "sqlserver");
    String database = System.getProperty("sqlServerDatabase", "lt_bulk_static");
    int rowsPerTable =
        Integer.parseInt(System.getProperty("sqlServerRowsPerTable", DEFAULT_ROWS_PER_TABLE));

    setUp(SQLDialect.SQLSERVER, host, port, username, password, database);
    createSpannerDDL("SourceDbToSpannerLT/sqlserver-spanner-schema.sql");

    Map<String, Integer> expectedCountPerTable = new HashMap<>();
    for (int i = 1; i <= NUM_TABLES; i++) {
      expectedCountPerTable.put("table" + i, rowsPerTable);
    }

    Map<String, String> templateParameters = new HashMap<>();
    putIfSet(templateParameters, "workerMachineType", "sqlServerWorkerMachineType");
    putIfSet(templateParameters, "maxConnections", "sqlServerMaxConnections");

    runLoadTest(expectedCountPerTable, templateParameters, new HashMap<>());
  }

  @Override
  protected PipelineLauncher.LaunchInfo launchJob(LaunchConfig.Builder options) throws IOException {
    String maxWorkers = System.getProperty("sqlServerMaxWorkers");
    if (!Strings.isNullOrEmpty(maxWorkers)) {
      options.addEnvironment("maxWorkers", Integer.parseInt(maxWorkers));
    }
    String numWorkers = System.getProperty("sqlServerNumWorkers");
    if (!Strings.isNullOrEmpty(numWorkers)) {
      options.addEnvironment("numWorkers", Integer.parseInt(numWorkers));
    }
    String subnetwork = System.getProperty("sqlServerWorkerSubnetwork");
    if (!Strings.isNullOrEmpty(subnetwork)) {
      options.addEnvironment("subnetwork", subnetwork);
      options.addEnvironment("ipConfiguration", "WORKER_IP_PRIVATE");
    }
    return super.launchJob(options);
  }

  private static void putIfSet(Map<String, String> params, String param, String property) {
    String value = System.getProperty(property);
    if (!Strings.isNullOrEmpty(value)) {
      params.put(param, value);
    }
  }
}
