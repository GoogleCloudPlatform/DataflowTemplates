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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.Arrays;
import org.json.JSONObject;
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

  @Mock private IConnectionHelper<Connection> mockConnectionHelper;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockPreparedStatement;

  @Before
  public void setUp() throws Exception {
    // A mocked connection helper is used (instead of JdbcConnectionHelper's JVM wide static
    // connection pool map), so that this test does not affect other tests.
    when(mockConnectionHelper.getConnection("url/user")).thenReturn(mockConnection);
    when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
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

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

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

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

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
  public void testOfUntypedStringDirectBindAndAccessors() throws Exception {
    PreparedStatementValue val = PreparedStatementValue.ofUntypedString("{\"a\":1}");
    assertEquals(Types.OTHER, val.getSqlType());
    assertEquals("{\"a\":1}", val.getValue());
    assertFalse(val.isNull());
    val.bind(mockPreparedStatement, 1);
    verify(mockPreparedStatement).setObject(1, "{\"a\":1}", Types.OTHER);
    verify(mockPreparedStatement, never()).setString(eq(1), any());

    PreparedStatementValue nullVal = PreparedStatementValue.ofUntypedString(null);
    assertTrue(nullVal.isNull());
    assertEquals(Types.OTHER, nullVal.getSqlType());
    assertNull(nullVal.getValue());
    assertEquals(PreparedStatementValue.nullValue(Types.OTHER), nullVal);
    nullVal.bind(mockPreparedStatement, 2);
    verify(mockPreparedStatement).setNull(2, Types.OTHER);
    verify(mockPreparedStatement, never()).setObject(eq(2), any(), eq(Types.OTHER));
  }

  @Test
  public void testOfNStringBindsWithSetNString() throws Exception {
    PreparedStatementValue val = PreparedStatementValue.ofNString("名前");
    assertEquals(Types.NVARCHAR, val.getSqlType());
    assertEquals("名前", val.getValue());
    val.bind(mockPreparedStatement, 1);
    verify(mockPreparedStatement).setNString(1, "名前");
    verify(mockPreparedStatement, never()).setString(eq(1), any());

    PreparedStatementValue nullVal = PreparedStatementValue.ofNString(null);
    assertTrue(nullVal.isNull());
    assertEquals(PreparedStatementValue.nullValue(Types.NVARCHAR), nullVal);
    nullVal.bind(mockPreparedStatement, 2);
    verify(mockPreparedStatement).setNull(2, Types.NVARCHAR);

    // A plain string is still bound with setString.
    PreparedStatementValue.ofString("abc").bind(mockPreparedStatement, 3);
    verify(mockPreparedStatement).setString(3, "abc");
  }

  @Test
  public void testJdbcDaoBindsUntypedStringWithTypesOther() throws Exception {
    DMLGeneratorResponse response = new DMLGeneratorResponse("sql ? ?");
    response.setPreparedStatementParameters(
        Arrays.asList(
            PreparedStatementValue.ofUntypedString("{\"a\":1}"),
            PreparedStatementValue.ofUntypedString(null)));

    new JdbcDao("url", "user", mockConnectionHelper).write(response, null);

    verify(mockPreparedStatement).setObject(1, "{\"a\":1}", Types.OTHER);
    verify(mockPreparedStatement, never()).setString(eq(1), any());
    verify(mockPreparedStatement).setNull(2, Types.OTHER);
    verify(mockPreparedStatement).executeUpdate();
    verify(mockConnection).commit();
  }

  @Test
  public void testFromObjectKeepsJavaType() {
    assertEquals(PreparedStatementValue.ofLong(5L), PreparedStatementValue.fromObject(5));
    assertEquals(PreparedStatementValue.ofLong(3L), PreparedStatementValue.fromObject((short) 3));
    assertEquals(PreparedStatementValue.ofLong(4L), PreparedStatementValue.fromObject((byte) 4));
    assertEquals(PreparedStatementValue.ofLong(6L), PreparedStatementValue.fromObject(6L));
    assertEquals(
        PreparedStatementValue.ofBoolean(true), PreparedStatementValue.fromObject(Boolean.TRUE));
    assertEquals(PreparedStatementValue.ofDouble(1.1), PreparedStatementValue.fromObject(1.1f));
    assertEquals(
        PreparedStatementValue.ofString("NaN"), PreparedStatementValue.fromObject(Double.NaN));
    assertEquals(
        PreparedStatementValue.ofBigDecimal(new BigDecimal("12")),
        PreparedStatementValue.fromObject(new java.math.BigInteger("12")));
    assertEquals(PreparedStatementValue.ofString("x"), PreparedStatementValue.fromObject("x"));
    assertTrue(PreparedStatementValue.fromObject(null).isNull());
    assertTrue(PreparedStatementValue.fromObject(JSONObject.NULL).isNull());
  }

  @Test
  public void testTypedNullFactories() {
    assertEquals(Types.VARCHAR, PreparedStatementValue.ofString(null).getSqlType());
    assertEquals(Types.OTHER, PreparedStatementValue.ofUntypedString(null).getSqlType());
    assertEquals(Types.VARBINARY, PreparedStatementValue.ofBytes(null).getSqlType());
    assertEquals(Types.BOOLEAN, PreparedStatementValue.ofBoolean(null).getSqlType());
    assertEquals(Types.DECIMAL, PreparedStatementValue.ofBigDecimal(null).getSqlType());
    assertEquals(Types.BIGINT, PreparedStatementValue.ofLong(null).getSqlType());
    assertEquals(Types.DOUBLE, PreparedStatementValue.ofDouble(null).getSqlType());
    assertTrue(PreparedStatementValue.ofDouble(null).isNull());
    assertEquals(null, PreparedStatementValue.ofLong(null).getValue());
    assertEquals(7L, PreparedStatementValue.ofLong(7L).getValue());
  }

  @Test
  public void testEqualsHashCodeAndToString() {
    PreparedStatementValue bytes = PreparedStatementValue.ofBytes(new byte[] {1, 2});
    PreparedStatementValue sameBytes = PreparedStatementValue.ofBytes(new byte[] {1, 2});
    assertEquals(bytes, bytes);
    assertEquals(bytes, sameBytes);
    assertEquals(bytes.hashCode(), sameBytes.hashCode());
    assertFalse(bytes.equals(PreparedStatementValue.ofBytes(new byte[] {3})));
    assertFalse(bytes.equals("not a value"));
    // Same value, different SQL type.
    assertFalse(
        PreparedStatementValue.nullValue(Types.BIGINT)
            .equals(PreparedStatementValue.nullValue(Types.VARCHAR)));
    assertEquals(
        PreparedStatementValue.ofString("a").hashCode(),
        PreparedStatementValue.ofString("a").hashCode());
    assertEquals("PreparedStatementValue{value=[1, 2], sqlType=-3}", bytes.toString());
    assertEquals(
        "PreparedStatementValue{value=a, sqlType=12}",
        PreparedStatementValue.ofString("a").toString());

    PreparedStatementValue untyped = PreparedStatementValue.ofUntypedString("x");
    PreparedStatementValue typed = PreparedStatementValue.ofString("x");
    assertNotEquals(untyped, typed);
    assertNotEquals(typed, untyped);
    assertEquals(untyped, PreparedStatementValue.ofUntypedString("x"));
    assertEquals(untyped.hashCode(), PreparedStatementValue.ofUntypedString("x").hashCode());
    assertEquals(
        "PreparedStatementValue{value=x, sqlType=" + Types.OTHER + "}", untyped.toString());
  }
}
