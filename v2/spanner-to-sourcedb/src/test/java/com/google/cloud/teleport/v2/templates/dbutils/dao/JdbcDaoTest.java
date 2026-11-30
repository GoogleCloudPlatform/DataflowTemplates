/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.templates.dbutils.dao;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.connection.JdbcConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ConnectionException;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.TransactionalCheckException;
import com.google.cloud.teleport.v2.templates.dbutils.dml.PreparedStatementValue;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.zaxxer.hikari.HikariDataSource;
import java.io.InputStream;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

public final class JdbcDaoTest {
  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock private HikariDataSource mockHikariDataSource;
  @Mock private IConnectionHelper<Connection> mockConnectionHelper;
  @Mock private Connection mockConnection;
  @Mock private Statement mockStatement;
  @Mock private PreparedStatement mockPreparedStatement;

  @Before
  public void doBeforeEachTest() throws SQLException {
    // Reset JVM-wide static pool map before each test so prior tests in the fork cannot interfere.
    new JdbcConnectionHelper().setConnectionPoolMap(null);
    when(mockHikariDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.createStatement()).thenReturn(mockStatement);
    when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
    when(mockStatement.executeUpdate(any())).thenReturn(1);
    when(mockPreparedStatement.executeUpdate()).thenReturn(1);
    doNothing().when(mockStatement).close();
    doNothing().when(mockPreparedStatement).close();
    doNothing().when(mockConnection).close();
  }

  @After
  public void tearDown() {
    new JdbcConnectionHelper().setConnectionPoolMap(null);
  }

  @Test(expected = ConnectionException.class)
  public void testNullConnection() throws Exception {
    JdbcDao sqlDao = new JdbcDao("url", "user", new JdbcConnectionHelper());
    sqlDao.write(new DMLGeneratorResponse("sql"), null);
  }

  @Test
  public void testSuccess() throws Exception {
    Map<String, HikariDataSource> connectionPoolMap = new HashMap<>();
    connectionPoolMap.put("url/user", mockHikariDataSource);
    JdbcConnectionHelper jdbcConnectionHelper = new JdbcConnectionHelper();
    jdbcConnectionHelper.setConnectionPoolMap(connectionPoolMap);
    JdbcDao sqlDao = new JdbcDao("url", "user", jdbcConnectionHelper);
    sqlDao.write(new DMLGeneratorResponse("sql"), null);
    verify(mockStatement).executeUpdate(eq("sql"));
    verify(mockConnection).commit();
    verify(mockStatement).close();
    verify(mockConnection).close();
  }

  @Test
  public void testEmptyParamsUsesRawStatementFallback() throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql");
    response.setPreparedStatementParameters(Collections.emptyList());

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

    verify(mockConnection).createStatement();
    verify(mockStatement).executeUpdate(eq("sql"));
    verify(mockConnection, never()).prepareStatement(any());
    verify(mockConnection).commit();
    verify(mockConnection).close();
  }

  @Test
  public void testPreparedStatementWithTypedParameters() throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    byte[] bytes = new byte[] {1, 2, 3};
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ? ? ? ? ? ? ? ? ? ?");
    response.setPreparedStatementParameters(
        Arrays.asList(
            PreparedStatementValue.ofString("a'b"),
            PreparedStatementValue.ofUnspecified("{\"a\":1}"),
            PreparedStatementValue.ofBytes(bytes),
            PreparedStatementValue.ofBoolean(true),
            PreparedStatementValue.ofBigDecimal(new BigDecimal("4.2")),
            PreparedStatementValue.ofLong(7L),
            PreparedStatementValue.ofFloat(1.5f),
            PreparedStatementValue.ofDouble(1.7976931348623157E308),
            PreparedStatementValue.nullValue(Types.NULL),
            PreparedStatementValue.ofString(null)));

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

    verify(mockConnection).prepareStatement(eq("sql ? ? ? ? ? ? ? ? ? ?"));
    verify(mockPreparedStatement).setString(1, "a'b");
    verify(mockPreparedStatement).setObject(2, "{\"a\":1}", Types.OTHER);
    verify(mockPreparedStatement).setBytes(3, bytes);
    verify(mockPreparedStatement).setBoolean(4, true);
    verify(mockPreparedStatement).setBigDecimal(5, new BigDecimal("4.2"));
    verify(mockPreparedStatement).setLong(6, 7L);
    verify(mockPreparedStatement).setFloat(7, 1.5f);
    verify(mockPreparedStatement).setDouble(8, 1.7976931348623157E308);
    verify(mockPreparedStatement).setNull(9, Types.NULL);
    verify(mockPreparedStatement).setNull(10, Types.VARCHAR);
    verify(mockPreparedStatement).executeUpdate();
    verify(mockPreparedStatement).close();
    verify(mockConnection).commit();
    verify(mockConnection).close();
    verify(mockConnection, never()).createStatement();
  }

  @Test
  public void testLegacyUntypedParametersUseDefaultBinding() throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    byte[] rawBytes = new byte[] {4, 5};
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ? ?");
    response.setPreparedStatementParameters(Arrays.asList((Object) "plain", rawBytes));

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

    verify(mockPreparedStatement).setObject(1, "plain");
    verify(mockPreparedStatement).setBlob(eq(2), any(InputStream.class), eq(2L));
    verify(mockPreparedStatement).executeUpdate();
    verify(mockConnection).commit();
    verify(mockConnection).close();
  }

  @Test
  public void testConnectionRolledBackAndClosedWhenStatementCloseThrows() throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    doThrow(new SQLException("socket closed")).when(mockPreparedStatement).close();

    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ?");
    response.setPreparedStatementParameters(
        Collections.singletonList(PreparedStatementValue.ofString("val")));

    assertThrows(
        SQLException.class,
        () -> new JdbcDao("url", "user", mockConnectionHelper).write(response, null));

    verify(mockConnection).rollback();
    verify(mockConnection, never()).commit();
    verify(mockConnection).close();
  }

  @Test
  public void testPrimaryExceptionPreservedWithSuppressedCloseAndRollbackExceptions()
      throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    SQLException executeEx = new SQLException("write failed");
    SQLException closeEx = new SQLException("stmt close failed");
    SQLException rollbackEx = new SQLException("rollback failed");
    when(mockPreparedStatement.executeUpdate()).thenThrow(executeEx);
    doThrow(closeEx).when(mockPreparedStatement).close();
    doThrow(rollbackEx).when(mockConnection).rollback();

    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ?");
    response.setPreparedStatementParameters(
        Collections.singletonList(PreparedStatementValue.ofString("val")));

    SQLException thrown =
        assertThrows(
            SQLException.class,
            () -> new JdbcDao("url", "user", mockConnectionHelper).write(response, null));

    assertEquals(executeEx, thrown);
    assertEquals(2, thrown.getSuppressed().length);
    assertEquals(closeEx, thrown.getSuppressed()[0]);
    assertEquals(rollbackEx, thrown.getSuppressed()[1]);
    verify(mockConnection).close();
  }

  @Test
  public void testConnectionRolledBackAndClosedWhenTransactionalCheckFails() throws Exception {
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);

    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ?");
    response.setPreparedStatementParameters(
        Collections.singletonList(PreparedStatementValue.ofString("val")));

    assertThrows(
        TransactionalCheckException.class,
        () ->
            new JdbcDao("url", "user", mockConnectionHelper)
                .write(
                    response,
                    () -> {
                      throw new TransactionalCheckException("conflict");
                    }));

    verify(mockPreparedStatement).close();
    verify(mockConnection).rollback();
    verify(mockConnection, never()).commit();
    verify(mockConnection).close();
  }
}
