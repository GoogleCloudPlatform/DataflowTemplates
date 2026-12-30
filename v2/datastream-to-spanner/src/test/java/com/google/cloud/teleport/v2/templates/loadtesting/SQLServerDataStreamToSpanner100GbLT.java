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
import com.google.cloud.teleport.v2.templates.DataStreamToSpanner;
import java.io.IOException;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.it.gcp.datastream.JDBCSource;
import org.apache.beam.it.gcp.datastream.SqlServerSource;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Backfill load test for {@link DataStreamToSpanner} template with a SQL Server source.
 *
 * <p>Reads ~100 GB from a static, pre-loaded Cloud SQL for SQL Server database with CDC enabled on
 * the database. Source tables person1..person10: {@code ID BIGINT PRIMARY KEY, first_name1,
 * last_name1, first_name2, last_name2, first_name3, last_name3 VARCHAR(500)}. The test only reads
 * the source database.
 */
@Category(TemplateLoadTest.class)
@TemplateLoadTest(DataStreamToSpanner.class)
@RunWith(JUnit4.class)
public class SQLServerDataStreamToSpanner100GbLT extends DataStreamToSpannerLTBase {

  @Override
  protected String getDatastreamSourceType() {
    return "sqlserver";
  }

  @Test
  public void sqlServerBackfill100Gb() throws IOException, ParseException, InterruptedException {
    setUpResourceManagers("DataStreamToSpanner100GbLT/spanner-schema.sql");
    HashMap<String, Integer> tables100GB =
        new HashMap<>() {
          {
            put("person1", 6549993);
            put("person2", 6549758);
            put("person3", 6552626);
            put("person4", 6549037);
            put("person5", 6547440);
            put("person6", 6544740);
            put("person7", 6543046);
            put("person8", 6546975);
            put("person9", 6547144);
            put("person10", 6548793);
          }
        };

    // Setup Datastream
    String hostIp =
        secretClient.accessSecret(
            "projects/269744978479/secrets/nokill-datastream-sqlserver-to-spanner-cloudsql-ip-address/versions/1");
    int port =
        Integer.parseInt(
            secretClient.accessSecret(
                "projects/269744978479/secrets/nokill-datastream-sqlserver-to-spanner-cloudsql-port/versions/1"));
    String username =
        secretClient.accessSecret(
            "projects/269744978479/secrets/nokill-datastream-sqlserver-to-spanner-cloudsql-username/versions/1");
    String password =
        secretClient.accessSecret(
            "projects/269744978479/secrets/nokill-datastream-sqlserver-to-spanner-cloudsql-password/versions/1");
    String database =
        secretClient.accessSecret(
            "projects/269744978479/secrets/nokill-datastream-sqlserver-to-spanner-cloudsql-database/versions/1");

    List<String> tableNames = new ArrayList<>(tables100GB.keySet());
    JDBCSource sqlServerSource =
        SqlServerSource.builder(hostIp, username, password, port, database)
            .setAllowedTables(Map.of("dbo", tableNames))
            .build();
    runLoadTest(tables100GB, sqlServerSource);
  }
}
