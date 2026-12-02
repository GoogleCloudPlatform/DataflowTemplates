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
package com.google.cloud.teleport.v2.templates.dbutils.dml;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.migrations.connection.JdbcConnectionHelper;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

/** Tests for {@link PreparedStatementValue} and its binding by {@link JdbcDao}. */
@RunWith(JUnit4.class)
public final class PreparedStatementValueTest {
  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock private HikariDataSource mockHikariDataSource;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockPreparedStatement;

  private JdbcConnectionHelper jdbcConnectionHelper;

  @Before
  public void setUp() throws Exception {
    when(mockHikariDataSource.getConnection()).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
    doNothing().when(mockConnection).close();
    Map<String, HikariDataSource> connectionPoolMap = new HashMap<>();
    connectionPoolMap.put("url/user", mockHikariDataSource);
    jdbcConnectionHelper = new JdbcConnectionHelper();
    jdbcConnectionHelper.setConnectionPoolMap(connectionPoolMap);
  }

  @Test
  public void testPreparedStatementWithTypedParameters() throws Exception {
    byte[] bytes = new byte[] {1, 2, 3};
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ? ? ? ? ? ? ?");
    response.setPreparedStatementParameters(
        Arrays.asList(
            PreparedStatementValue.ofString("a'b"),
            PreparedStatementValue.ofBytes(bytes),
            PreparedStatementValue.ofBoolean(true),
            PreparedStatementValue.ofBigDecimal(new BigDecimal("4.2")),
            PreparedStatementValue.ofLong(7L),
            PreparedStatementValue.ofString(null),
            PreparedStatementValue.ofDouble(1.7976931348623157E308)));

    new JdbcDao("url", "user", jdbcConnectionHelper).write(response, null);

    verify(mockConnection).prepareStatement(eq("sql ? ? ? ? ? ? ?"));
    verify(mockPreparedStatement).setString(1, "a'b");
    verify(mockPreparedStatement).setBytes(2, bytes);
    verify(mockPreparedStatement).setBoolean(3, true);
    verify(mockPreparedStatement).setBigDecimal(4, new BigDecimal("4.2"));
    verify(mockPreparedStatement).setLong(5, 7L);
    verify(mockPreparedStatement).setNull(6, Types.VARCHAR);
    verify(mockPreparedStatement).setDouble(7, 1.7976931348623157E308);
    verify(mockPreparedStatement).executeUpdate();
    verify(mockConnection).commit();
    verify(mockConnection, never()).createStatement();
  }

  @Test
  public void testUntypedParametersUseDefaultBinding() throws Exception {
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ?");
    response.setPreparedStatementParameters(Arrays.asList((Object) "plain"));

    new JdbcDao("url", "user", jdbcConnectionHelper).write(response, null);

    verify(mockPreparedStatement).setObject(1, "plain");
    verify(mockPreparedStatement).executeUpdate();
  }

  @Test
  public void testBindNullUsesSqlType() throws Exception {
    PreparedStatementValue.nullValue(Types.BIGINT).bind(mockPreparedStatement, 1);
    PreparedStatementValue.ofBytes(null).bind(mockPreparedStatement, 2);

    verify(mockPreparedStatement).setNull(1, Types.BIGINT);
    verify(mockPreparedStatement).setNull(2, Types.VARBINARY);
  }

  @Test
  public void testFromObjectKeepsJavaType() {
    assertEquals(PreparedStatementValue.ofLong(5L), PreparedStatementValue.fromObject(5));
    assertEquals(PreparedStatementValue.ofDouble(1.1), PreparedStatementValue.fromObject(1.1f));
    assertEquals(
        PreparedStatementValue.ofString("NaN"), PreparedStatementValue.fromObject(Double.NaN));
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("12")),
        PreparedStatementValue.fromObject(new java.math.BigInteger("12")));
    assertEquals(PreparedStatementValue.ofString("x"), PreparedStatementValue.fromObject("x"));
    assertTrue(PreparedStatementValue.fromObject(null).isNull());
  }
}
