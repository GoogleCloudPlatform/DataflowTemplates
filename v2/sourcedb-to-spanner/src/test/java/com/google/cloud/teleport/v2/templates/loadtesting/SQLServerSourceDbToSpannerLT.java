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

import com.google.cloud.teleport.metadata.TemplateLoadTest;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.SQLDialect;
import com.google.cloud.teleport.v2.templates.SourceDbToSpanner;
import java.io.IOException;
import java.text.ParseException;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Bulk load test for SQL Server to Spanner, reading ~1 TB from a static, pre-loaded Cloud SQL for
 * SQL Server database. Source tables table1 and table2: {@code id VARCHAR(100) PRIMARY KEY, col1 ..
 * col10 VARCHAR(7000)}. The test only reads the source database.
 */
@Category(TemplateLoadTest.class)
@TemplateLoadTest(SourceDbToSpanner.class)
@RunWith(JUnit4.class)
public class SQLServerSourceDbToSpannerLT extends SourceDbToSpannerLTBase {

  private static final String WORKER_MACHINE_TYPE = "n1-highmem-16";
  private static final String LAUNCHER_MACHINE_TYPE = "n1-standard-8";

  @Test
  public void sqlServerToSpannerBulk1TBTest()
      throws IOException, ParseException, InterruptedException {
    String username =
        accessSecret(
            "projects/269744978479/secrets/nokill-sourcedb-sqlserver-to-spanner-cloudsql-username/versions/1");
    String password =
        accessSecret(
            "projects/269744978479/secrets/nokill-sourcedb-sqlserver-to-spanner-cloudsql-password/versions/1");
    String database =
        accessSecret(
            "projects/269744978479/secrets/nokill-sourcedb-sqlserver-to-spanner-cloudsql-database/versions/1");
    String host =
        accessSecret(
            "projects/269744978479/secrets/nokill-sourcedb-sqlserver-to-spanner-cloudsql-ip-address/versions/1");
    int port =
        Integer.parseInt(
            accessSecret(
                "projects/269744978479/secrets/nokill-sourcedb-sqlserver-to-spanner-cloudsql-port/versions/1"));

    setUp(SQLDialect.SQLSERVER, host, port, username, password, database);
    createSpannerDDL("SourceDbToSpannerLT/sqlserver-spanner-schema.sql");

    Map<String, Integer> expectedCountPerTable =
        new HashMap<>() {
          {
            put("table1", 4311930);
            put("table2", 10549230);
          }
        };

    Map<String, String> params =
        new HashMap<>() {
          {
            put("workerMachineType", WORKER_MACHINE_TYPE);
          }
        };
    Map<String, String> env =
        new HashMap<>() {
          {
            put("launcherMachineType", LAUNCHER_MACHINE_TYPE);
          }
        };
    runLoadTest(expectedCountPerTable, params, env);
  }
}
