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

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.connection.JdbcConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ConnectionException;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

public final class JdbcDaoTest {
  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock private HikariDataSource mockHikariDataSource;
  @Mock private Connection mockConnection;
  @Mock private Statement mockStatement;

  @Before
  public void doBeforeEachTest() throws java.sql.SQLException {
    when(mockHikariDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.createStatement()).thenReturn(mockStatement);
    when(mockStatement.executeUpdate(any())).thenReturn(1);
    doNothing().when(mockStatement).close();
    doNothing().when(mockConnection).close();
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
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testConnectionClosedWhenStatementCloseFails() throws Exception {
    IConnectionHelper<Connection> connectionHelper = mock(IConnectionHelper.class);
    when(connectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    doThrow(new SQLException("close failed")).when(mockStatement).close();
    JdbcDao sqlDao = new JdbcDao("url", "user", connectionHelper);

    assertThrows(SQLException.class, () -> sqlDao.write(new DMLGeneratorResponse("sql"), null));

    verify(mockConnection).commit();
    verify(mockConnection).close();
  }
}
