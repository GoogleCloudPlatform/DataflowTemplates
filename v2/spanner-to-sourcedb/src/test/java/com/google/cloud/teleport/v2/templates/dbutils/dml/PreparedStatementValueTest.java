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

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.Types;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link PreparedStatementValue}. */
@RunWith(JUnit4.class)
public final class PreparedStatementValueTest {

  @Test
  public void factoryMethods_setValuesAndSqlTypesAndDefensivelyCopyBytes() {
    byte[] bytes = "abc".getBytes(StandardCharsets.UTF_8);
    assertThat(PreparedStatementValue.ofString("hello").getSqlType()).isEqualTo(Types.VARCHAR);
    assertThat(PreparedStatementValue.ofString("hello").getValue()).isEqualTo("hello");

    assertThat(PreparedStatementValue.ofUntypedString("{\"a\":1}").getSqlType())
        .isEqualTo(Types.OTHER);
    assertThat(PreparedStatementValue.ofUntypedString("{\"a\":1}").getValue())
        .isEqualTo("{\"a\":1}");

    PreparedStatementValue bytesVal = PreparedStatementValue.ofBytes(bytes);
    assertThat(bytesVal.getSqlType()).isEqualTo(Types.VARBINARY);
    assertThat(bytesVal.getValue()).isEqualTo(bytes);
    // Defensive copy protects against caller mutation on both input and getter.
    bytes[0] = 'z';
    assertThat(bytesVal.getValue()).isEqualTo("abc".getBytes(StandardCharsets.UTF_8));
    byte[] returned = (byte[]) bytesVal.getValue();
    returned[0] = 'y';
    assertThat(bytesVal.getValue()).isEqualTo("abc".getBytes(StandardCharsets.UTF_8));

    assertThat(PreparedStatementValue.ofBoolean(true).getSqlType()).isEqualTo(Types.BOOLEAN);
    assertThat(PreparedStatementValue.ofBoolean(true).getValue()).isEqualTo(true);

    BigDecimal bd = new BigDecimal("12.34");
    assertThat(PreparedStatementValue.ofBigDecimal(bd).getSqlType()).isEqualTo(Types.DECIMAL);
    assertThat(PreparedStatementValue.ofBigDecimal(bd).getValue()).isEqualTo(bd);

    assertThat(PreparedStatementValue.ofLong(42L).getSqlType()).isEqualTo(Types.BIGINT);
    assertThat(PreparedStatementValue.ofLong(42L).getValue()).isEqualTo(42L);

    assertThat(PreparedStatementValue.ofDouble(3.5).getSqlType()).isEqualTo(Types.DOUBLE);
    assertThat(PreparedStatementValue.ofDouble(3.5).getValue()).isEqualTo(3.5);
    assertThat(PreparedStatementValue.ofString("hello").isNull()).isFalse();
    assertThat(PreparedStatementValue.ofBytes(new byte[0]).getValue()).isEqualTo(new byte[0]);
  }

  @Test
  public void factoryMethods_handleNullValues() {
    assertThat(PreparedStatementValue.ofString(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.VARCHAR));
    assertThat(PreparedStatementValue.ofUntypedString(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.OTHER));
    assertThat(PreparedStatementValue.ofBytes(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.VARBINARY));
    assertThat(PreparedStatementValue.ofBoolean(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.BOOLEAN));
    assertThat(PreparedStatementValue.ofBigDecimal(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.DECIMAL));
    assertThat(PreparedStatementValue.ofLong(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.BIGINT));
    assertThat(PreparedStatementValue.ofDouble(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.DOUBLE));
    assertThat(PreparedStatementValue.nullValue(Types.NULL).isNull()).isTrue();
  }

  @Test
  public void bindTo_dispatchesEverySupportedTypeBySqlType() throws Exception {
    PreparedStatement pstmt = mock(PreparedStatement.class);
    byte[] bytes = new byte[] {1, 2, 3};
    PreparedStatementValue bytesVal = PreparedStatementValue.ofBytes(bytes);
    // Mutating the caller buffer after construction must not affect what bindTo sends to JDBC.
    bytes[0] = 9;

    PreparedStatementValue.ofString("hello").bindTo(pstmt, 1);
    PreparedStatementValue.ofUntypedString("{\"a\":1}").bindTo(pstmt, 2);
    bytesVal.bindTo(pstmt, 3);
    PreparedStatementValue.ofBoolean(true).bindTo(pstmt, 4);
    PreparedStatementValue.ofBigDecimal(new BigDecimal("4.2")).bindTo(pstmt, 5);
    PreparedStatementValue.ofLong(7L).bindTo(pstmt, 6);
    PreparedStatementValue.ofDouble(3.5).bindTo(pstmt, 7);
    PreparedStatementValue.nullValue(Types.NULL).bindTo(pstmt, 8);
    PreparedStatementValue.ofString(null).bindTo(pstmt, 9);
    PreparedStatementValue.ofDouble(Double.NaN).bindTo(pstmt, 10);
    PreparedStatementValue.ofDouble(Double.POSITIVE_INFINITY).bindTo(pstmt, 11);
    PreparedStatementValue.ofDouble(Double.NEGATIVE_INFINITY).bindTo(pstmt, 12);

    verify(pstmt).setString(1, "hello");
    verify(pstmt).setObject(2, "{\"a\":1}", Types.OTHER);
    verify(pstmt).setBytes(3, new byte[] {1, 2, 3});
    verify(pstmt).setBoolean(4, true);
    verify(pstmt).setBigDecimal(5, new BigDecimal("4.2"));
    verify(pstmt).setLong(6, 7L);
    verify(pstmt).setDouble(7, 3.5);
    verify(pstmt).setNull(8, Types.NULL);
    verify(pstmt).setNull(9, Types.VARCHAR);
    verify(pstmt).setDouble(10, Double.NaN);
    verify(pstmt).setDouble(11, Double.POSITIVE_INFINITY);
    verify(pstmt).setDouble(12, Double.NEGATIVE_INFINITY);
    verifyNoMoreInteractions(pstmt);
  }

  @Test
  public void equalsHashCodeAndToString_compareDeeplyAndRedactValues() {
    PreparedStatementValue b1 = PreparedStatementValue.ofBytes(new byte[] {1, 2, 3});
    PreparedStatementValue b2 = PreparedStatementValue.ofBytes(new byte[] {1, 2, 3});
    assertThat(b1).isEqualTo(b1);
    assertThat(b1).isEqualTo(b2);
    assertThat(b1.hashCode()).isEqualTo(b2.hashCode());
    assertThat(b1).isNotEqualTo(PreparedStatementValue.ofBytes(new byte[] {1, 2, 4}));
    assertThat(b1).isNotEqualTo(null);
    assertThat(b1).isNotEqualTo("other");
    assertThat(b1.toString()).contains("length=3");
    assertThat(b1.toString()).doesNotContain("[1, 2, 3]");

    PreparedStatementValue s1 = PreparedStatementValue.ofString("secret-pii");
    PreparedStatementValue s2 = PreparedStatementValue.ofUntypedString("secret-pii");
    assertThat(s1).isNotEqualTo(s2);
    assertThat(s1).isNotEqualTo(PreparedStatementValue.ofString("other"));
    assertThat(s1.toString()).contains("length=10");
    assertThat(s1.toString()).doesNotContain("secret-pii");

    PreparedStatementValue num = PreparedStatementValue.ofLong(123456789L);
    assertThat(num.toString()).contains("type=Long");
    assertThat(num.toString()).doesNotContain("123456789");

    assertThat(PreparedStatementValue.ofDouble(Double.NaN))
        .isEqualTo(PreparedStatementValue.ofDouble(Double.NaN));

    PreparedStatementValue nullVal = PreparedStatementValue.nullValue(Types.NULL);
    assertThat(nullVal).isNotEqualTo(PreparedStatementValue.nullValue(Types.VARCHAR));
    assertThat(nullVal.toString()).contains("value=null");
  }
}
