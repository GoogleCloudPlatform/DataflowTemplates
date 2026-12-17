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
package com.google.cloud.teleport.v2.source.sqlserver;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.source.sqlserver.reader.io.jdbc.iowrapper.config.defaults.SqlServerConfigDefaults;
import org.junit.Test;

public class SqlServerSrcToSpSourceConnectorTest {

  @Test
  public void testGetTypeMapping() {
    SqlServerSrcToSpSourceConnector connector = new SqlServerSrcToSpSourceConnector();
    assertTrue(connector.getTypeMapping().containsKey("INT"));
    assertTrue(connector.getTypeMapping().containsKey("JSON"));
    assertEquals(
        UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO),
        connector.getTypeMapping().get("DATETIME2"));
    assertEquals(
        UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO),
        connector.getTypeMapping().get("DATETIMEOFFSET"));
    assertEquals(
        UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP),
        connector.getTypeMapping().get("DATETIME"));
    assertEquals(
        UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP),
        connector.getTypeMapping().get("SMALLDATETIME"));
  }

  @Test
  public void testGetJdbcUrl() {
    SqlServerSrcToSpSourceConnector connector = new SqlServerSrcToSpSourceConnector();
    String url = connector.getJdbcUrl("localhost", 1433, "mydb", "prop1=val1", null, null);
    assertEquals("jdbc:sqlserver://localhost:1433;databaseName=mydb;encrypt=false;prop1=val1", url);

    String urlNoProps = connector.getJdbcUrl("localhost", 1433, "mydb", "", null, null);
    assertEquals("jdbc:sqlserver://localhost:1433;databaseName=mydb;encrypt=false", urlNoProps);

    String urlOverrideEncrypt =
        connector.getJdbcUrl(
            "localhost", 1433, "mydb", "encrypt=true;trustServerCertificate=true", null, null);
    assertEquals(
        "jdbc:sqlserver://localhost:1433;databaseName=mydb;encrypt=true;trustServerCertificate=true",
        urlOverrideEncrypt);
  }

  @Test
  public void testConnectorConfigMethods() {
    SqlServerSrcToSpSourceConnector connector = new SqlServerSrcToSpSourceConnector();
    assertEquals("sqlserver", connector.getSourceType());
    assertEquals(
        SqlServerConfigDefaults.DEFAULT_SQLSERVER_VALUE_MAPPING_PROVIDER,
        connector.getJdbcValueMappingsProvider());
    assertEquals("false", SqlServerConfigDefaults.DEFAULT_SQLSERVER_URL_PROPERTIES.get("encrypt"));
    assertEquals("mydb", connector.getSourceSchemaReference("mydb", "dbo").jdbc().dbName());
    assertEquals("dbo", connector.getSourceSchemaReference("mydb", "dbo").jdbc().namespace());
    assertEquals("dbo", connector.getSourceSchemaReference("mydb", null).jdbc().namespace());
    assertEquals("sales", connector.getSourceSchemaReference("mydb", "sales").jdbc().namespace());
    assertNotNull(connector.getJdbcIOWrapperConfigBuilder());
  }
}
