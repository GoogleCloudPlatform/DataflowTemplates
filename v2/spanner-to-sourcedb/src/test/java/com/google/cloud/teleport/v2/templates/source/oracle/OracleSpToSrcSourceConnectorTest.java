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
package com.google.cloud.teleport.v2.templates.source.oracle;

import static com.google.cloud.teleport.v2.templates.constants.Constants.PERMANENT_ERROR_TAG;
import static com.google.cloud.teleport.v2.templates.constants.Constants.RETRYABLE_ERROR_TAG;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.teleport.v2.spanner.migrations.connection.ConnectionHelperRequest;
import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.connection.JdbcConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.shard.Shard;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceSchema;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.IDao;
import com.google.cloud.teleport.v2.templates.dbutils.dml.IDMLGenerator;
import com.google.cloud.teleport.v2.templates.utils.SpannerToSourceDbExceptionClassifier;
import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransientException;
import java.util.List;
import java.util.Properties;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class OracleSpToSrcSourceConnectorTest {

  @Mock private IConnectionHelper<Connection> mockConnectionHelper;

  private OracleSpToSrcSourceConnector connector;

  @Before
  public void setUp() {
    connector = new OracleSpToSrcSourceConnector(mockConnectionHelper);
  }

  @Test
  public void testDefaultConstructorAndCapabilities() {
    OracleSpToSrcSourceConnector defaultConnector = new OracleSpToSrcSourceConnector();
    assertNotNull(defaultConnector.getConnectionHelper());
    IDMLGenerator generator = defaultConnector.getDmlGenerator();
    assertTrue(generator instanceof OracleDMLGenerator);
    assertTrue(defaultConnector.supportsSharding());
    assertTrue(defaultConnector.shouldUpdateReadValuesToSpannerRecord());
  }

  @Test
  public void testGetConnectionUrlAndDao() {
    Shard shard = new Shard("shard1", "10.0.0.5", "1521", "hr", "pwd", "xepdb1", "", "", "");
    assertEquals("jdbc:oracle:thin:@//10.0.0.5:1521/xepdb1", connector.getConnectionUrl(shard));

    IDao dao = connector.getDao(shard);
    assertTrue(dao instanceof OracleJdbcDao);
  }

  @Test
  public void testInitConnectionHelperSetsDefaultImplicitStatementCache() {
    when(mockConnectionHelper.isConnectionPoolInitialized()).thenReturn(false);
    Shard shardEmpty = new Shard("s1", "h1", "1521", "u1", "p1", "pdb1", "", "", "");
    Shard shardSemicolon =
        new Shard(
            "s2",
            "h2",
            "1521",
            "u2",
            "p2",
            "pdb2",
            "",
            "",
            "oracle.net.CONNECT_TIMEOUT=5000;oracle.jdbc.ReadTimeout=30000");
    Shard shardAmpersand =
        new Shard(
            "s3",
            "h3",
            "1521",
            "u3",
            "p3",
            "pdb3",
            "",
            "",
            "oracle.net.CONNECT_TIMEOUT=5000&oracle.jdbc.ReadTimeout=30000");
    Shard shardNewline =
        new Shard(
            "s4", "h4", "1521", "u4", "p4", "pdb4", "", "", "oracle.net.CONNECT_TIMEOUT=5000");
    Shard shardUserOverride =
        new Shard(
            "s5",
            "h5",
            "1521",
            "u5",
            "p5",
            "pdb5",
            "",
            "",
            "oracle.jdbc.implicitStatementCacheSize=250");
    Shard shardDisabledCache =
        new Shard(
            "s6",
            "h6",
            "1521",
            "u6",
            "p6",
            "pdb6",
            "",
            "",
            "oracle.jdbc.implicitStatementCacheSize=0");

    List<Shard> shards =
        List.of(
            shardEmpty,
            shardSemicolon,
            shardAmpersand,
            shardNewline,
            shardUserOverride,
            shardDisabledCache);
    connector.initConnectionHelper(shards, 50);

    ArgumentCaptor<ConnectionHelperRequest> captor =
        ArgumentCaptor.forClass(ConnectionHelperRequest.class);
    verify(mockConnectionHelper).init(captor.capture());
    assertEquals("oracle.jdbc.OracleDriver", captor.getValue().getDriver());
    assertEquals(50, captor.getValue().getMaxConnections());

    for (Shard s : List.of(shardEmpty, shardSemicolon, shardAmpersand, shardNewline)) {
      Properties parsed = JdbcConnectionHelper.parseProperties(s.getConnectionProperties());
      assertEquals(
          OracleSpToSrcSourceConnector.DEFAULT_IMPLICIT_STATEMENT_CACHE_SIZE,
          parsed.getProperty(OracleSpToSrcSourceConnector.IMPLICIT_STATEMENT_CACHE_PROP));
    }
    assertEquals(
        "250",
        JdbcConnectionHelper.parseProperties(shardUserOverride.getConnectionProperties())
            .getProperty(OracleSpToSrcSourceConnector.IMPLICIT_STATEMENT_CACHE_PROP));
    assertEquals(
        "0",
        JdbcConnectionHelper.parseProperties(shardDisabledCache.getConnectionProperties())
            .getProperty(OracleSpToSrcSourceConnector.IMPLICIT_STATEMENT_CACHE_PROP));
  }

  @Test
  public void testInitConnectionHelperSkipsWhenAlreadyInitialized() {
    when(mockConnectionHelper.isConnectionPoolInitialized()).thenReturn(true);
    Shard shard = new Shard("s1", "h1", "1521", "u1", "p1", "pdb1", "", "", "");
    connector.initConnectionHelper(List.of(shard), 10);
    verify(mockConnectionHelper, never()).init(any());
  }

  @Test
  public void testClassifyExceptionWalksCauseChain() {
    assertEquals(
        PERMANENT_ERROR_TAG, connector.classifyException(new SQLSyntaxErrorException("ORA-00904")));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new RuntimeException(new SQLDataException("ORA-01858"))));
    assertNull(connector.classifyException(new SQLException("ORA-00060 deadlock", "61000", 60)));
    assertNull(connector.classifyException(null));
  }

  @Test
  public void testClassifyExceptionPermanentOracleDataErrors() {
    // ORA-12899 is thrown by ojdbc as a plain SQLException with SQLState 72000.
    SQLException ora12899 =
        new SQLException(
            "ORA-12899: value too large for column \"REPRO\".\"PEOPLE\".\"NAME\" (actual: 40, maximum: 20)",
            "72000",
            12899);
    assertEquals(PERMANENT_ERROR_TAG, connector.classifyException(ora12899));
    assertEquals(
        PERMANENT_ERROR_TAG,
        SpannerToSourceDbExceptionClassifier.classify(
            SpannerExceptionFactory.newSpannerException(
                ErrorCode.UNKNOWN, "write failed", ora12899),
            connector));

    // Other Oracle data errors mapped to plain SQLException (SQLState 72000) by ojdbc.
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("ORA-01460", "72000", 1460)));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("ORA-01461", "72000", 1461)));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("ORA-01465", "72000", 1465)));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("ORA-01483", "72000", 1483)));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("ORA-22835", "72000", 22835)));

    // Plain SQLExceptions with ANSI data (22xxx) or syntax/access (42xxx) SQLStates.
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("data exception", "22001", 17868)));
    assertEquals(
        PERMANENT_ERROR_TAG,
        connector.classifyException(new SQLException("syntax error", "42000", 17850)));

    // Chained via SQLException.getNextException() (e.g. BatchUpdateException).
    SQLException outer = new SQLException("batch failed", "72000", 0);
    outer.setNextException(ora12899);
    assertEquals(PERMANENT_ERROR_TAG, connector.classifyException(outer));
  }

  @Test
  public void testClassifyExceptionKeepsRetryableAndIntegrityErrorsRetryable() {
    // Integrity constraints (SQLState 23xxx) remain retryable for out-of-order parent/child rows.
    SQLException fkViolation =
        new SQLIntegrityConstraintViolationException(
            "ORA-02291: integrity constraint violated - parent key not found", "23000", 2291);
    assertNull(connector.classifyException(fkViolation));
    assertEquals(
        RETRYABLE_ERROR_TAG,
        SpannerToSourceDbExceptionClassifier.classify(
            SpannerExceptionFactory.newSpannerException(
                ErrorCode.UNKNOWN, "write failed", fkViolation),
            connector));

    assertNull(
        connector.classifyException(
            new SQLIntegrityConstraintViolationException("ORA-00001 unique", "23000", 1)));
    assertNull(
        connector.classifyException(
            new SQLIntegrityConstraintViolationException("ORA-02290 check", "23000", 2290)));

    // Transient / recoverable exceptions must stay retryable even if carrying SQLState 22xxx.
    assertNull(
        connector.classifyException(
            new SQLRecoverableException("ORA-17824 recoverable", "22000", 17824)));
    assertNull(connector.classifyException(new SQLTransientException("transient", "22000", 12899)));
  }

  @Test
  public void testParseShardConfigAndInformationSchema() throws Exception {
    File tempFile = File.createTempFile("oracle-shards", ".json");
    tempFile.deleteOnExit();
    Files.writeString(
        tempFile.toPath(),
        "{\"shardConfigs\":[{\"logicalShardId\":\"shard1\",\"host\":\"localhost\",\"user\":\"hr\",\"password\":\"pwd\",\"port\":\"1521\",\"dbName\":\"xepdb1\"}]}");

    List<Shard> shards = connector.parseShardConfig(tempFile.getAbsolutePath());
    assertEquals(1, shards.size());
    assertEquals("shard1", shards.get(0).getLogicalShardId());

    Connection mockConn = mock(Connection.class);
    DatabaseMetaData mockMeta = mock(DatabaseMetaData.class);
    ResultSet mockTablesRs = mock(ResultSet.class);
    when(mockConn.getSchema()).thenReturn("HR");
    when(mockConn.getMetaData()).thenReturn(mockMeta);
    when(mockMeta.getTables(any(), any(), any(), any())).thenReturn(mockTablesRs);
    when(mockTablesRs.next()).thenReturn(false);

    OracleSpToSrcSourceConnector spyConnector = spy(connector);
    doReturn(mockConn).when(spyConnector).createConnection(shards.get(0));

    SourceSchema schema = spyConnector.getInformationSchema(shards);
    assertNotNull(schema);
    spyConnector.validate(shards, null);
  }

  @Test
  public void testWithDefaultStatementCacheHandlesTrailingSeparators() {
    Properties p1 =
        JdbcConnectionHelper.parseProperties(
            OracleSpToSrcSourceConnector.withDefaultStatementCache("a=1;"));
    assertEquals("1", p1.getProperty("a"));
    assertEquals("100", p1.getProperty(OracleSpToSrcSourceConnector.IMPLICIT_STATEMENT_CACHE_PROP));

    Properties p2 =
        JdbcConnectionHelper.parseProperties(
            OracleSpToSrcSourceConnector.withDefaultStatementCache("a=1&"));
    assertEquals("1", p2.getProperty("a"));
    assertEquals("100", p2.getProperty(OracleSpToSrcSourceConnector.IMPLICIT_STATEMENT_CACHE_PROP));

    assertThrows(
        IllegalArgumentException.class,
        () -> OracleSpToSrcSourceConnector.withDefaultStatementCache("malformed;entry"));
  }
}
