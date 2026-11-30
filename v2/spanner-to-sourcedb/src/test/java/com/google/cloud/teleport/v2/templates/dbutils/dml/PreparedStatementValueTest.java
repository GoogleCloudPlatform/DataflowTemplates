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
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.UUID;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link PreparedStatementValue} and {@link ColumnBinding}. */
@RunWith(JUnit4.class)
public final class PreparedStatementValueTest {

  @Test
  public void factoryMethodsSetValuesAndSqlTypes() {
    byte[] bytes = "abc".getBytes(StandardCharsets.UTF_8);
    assertThat(PreparedStatementValue.ofString("hello").getSqlType()).isEqualTo(Types.VARCHAR);
    assertThat(PreparedStatementValue.ofString("hello").getValue()).isEqualTo("hello");

    assertThat(PreparedStatementValue.ofUnspecified("{\"a\":1}").getSqlType())
        .isEqualTo(Types.OTHER);
    assertThat(PreparedStatementValue.ofUnspecified("{\"a\":1}").getValue()).isEqualTo("{\"a\":1}");

    PreparedStatementValue bytesVal = PreparedStatementValue.ofBytes(bytes);
    assertThat(bytesVal.getSqlType()).isEqualTo(Types.VARBINARY);
    assertThat(bytesVal.getValue()).isEqualTo(bytes);
    // Defensive copy protects against caller mutation.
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

    assertThat(PreparedStatementValue.ofFloat(1.5f).getSqlType()).isEqualTo(Types.REAL);
    assertThat(PreparedStatementValue.ofFloat(1.5f).getValue()).isEqualTo(1.5f);

    assertThat(PreparedStatementValue.ofDouble(3.5).getSqlType()).isEqualTo(Types.DOUBLE);
    assertThat(PreparedStatementValue.ofDouble(3.5).getValue()).isEqualTo(3.5);
  }

  @Test
  public void factoryMethodsHandleNullValues() {
    assertThat(PreparedStatementValue.ofString(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.VARCHAR));
    assertThat(PreparedStatementValue.ofUnspecified(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.OTHER));
    assertThat(PreparedStatementValue.ofBytes(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.VARBINARY));
    assertThat(PreparedStatementValue.ofBoolean(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.BOOLEAN));
    assertThat(PreparedStatementValue.ofBigDecimal(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.DECIMAL));
    assertThat(PreparedStatementValue.ofLong(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.BIGINT));
    assertThat(PreparedStatementValue.ofFloat(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.REAL));
    assertThat(PreparedStatementValue.ofDouble(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.DOUBLE));
    assertThat(PreparedStatementValue.nullValue(Types.NULL).isNull()).isTrue();
  }

  @Test
  public void fromObjectPreservesJavaTypesAndIsIdempotent() {
    assertThat(PreparedStatementValue.fromObject(null))
        .isEqualTo(PreparedStatementValue.nullValue(Types.NULL));
    PreparedStatementValue existing = PreparedStatementValue.ofUnspecified("raw");
    assertThat(PreparedStatementValue.fromObject(existing)).isSameInstanceAs(existing);

    byte[] bytes = new byte[] {1, 2};
    assertThat(PreparedStatementValue.fromObject(bytes))
        .isEqualTo(PreparedStatementValue.ofBytes(bytes));
    assertThat(PreparedStatementValue.fromObject(Boolean.TRUE))
        .isEqualTo(PreparedStatementValue.ofBoolean(true));
    assertThat(PreparedStatementValue.fromObject(new BigDecimal("99.95")))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("99.95")));
    assertThat(PreparedStatementValue.fromObject(10L))
        .isEqualTo(PreparedStatementValue.ofLong(10L));
    assertThat(PreparedStatementValue.fromObject(10)).isEqualTo(PreparedStatementValue.ofLong(10L));
    assertThat(PreparedStatementValue.fromObject((short) 10))
        .isEqualTo(PreparedStatementValue.ofLong(10L));
    assertThat(PreparedStatementValue.fromObject((byte) 10))
        .isEqualTo(PreparedStatementValue.ofLong(10L));
    assertThat(PreparedStatementValue.fromObject(new BigInteger("12345678901234567890")))
        .isEqualTo(PreparedStatementValue.ofBigDecimal(new BigDecimal("12345678901234567890")));
    assertThat(PreparedStatementValue.fromObject(1.1f))
        .isEqualTo(PreparedStatementValue.ofDouble(1.1));
    assertThat(PreparedStatementValue.fromObject(2.5))
        .isEqualTo(PreparedStatementValue.ofDouble(2.5));
    assertThat(PreparedStatementValue.fromObject(Double.NaN))
        .isEqualTo(PreparedStatementValue.ofString("NaN"));
    assertThat(PreparedStatementValue.fromObject(Double.NEGATIVE_INFINITY))
        .isEqualTo(PreparedStatementValue.ofString("-Infinity"));
    assertThat(PreparedStatementValue.fromObject(Float.NaN))
        .isEqualTo(PreparedStatementValue.ofString("NaN"));
    assertThat(PreparedStatementValue.fromObject(Float.POSITIVE_INFINITY))
        .isEqualTo(PreparedStatementValue.ofString("Infinity"));
    assertThat(PreparedStatementValue.fromObject(Float.NEGATIVE_INFINITY))
        .isEqualTo(PreparedStatementValue.ofString("-Infinity"));
    UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    assertThat(PreparedStatementValue.fromObject(uuid))
        .isEqualTo(PreparedStatementValue.ofString("123e4567-e89b-12d3-a456-426614174000"));
  }

  @Test
  public void equalsHashCodeAndToString() {
    PreparedStatementValue b1 = PreparedStatementValue.ofBytes(new byte[] {1, 2, 3});
    PreparedStatementValue b2 = PreparedStatementValue.ofBytes(new byte[] {1, 2, 3});
    assertThat(b1).isEqualTo(b2);
    assertThat(b1.hashCode()).isEqualTo(b2.hashCode());
    assertThat(b1.toString()).contains("[1, 2, 3]");

    PreparedStatementValue s1 = PreparedStatementValue.ofString("x");
    PreparedStatementValue s2 = PreparedStatementValue.ofUnspecified("x");
    assertThat(s1).isNotEqualTo(s2);
  }

  @Test
  public void columnBindingValidatesPlaceholderCount() {
    PreparedStatementValue val = PreparedStatementValue.ofString("abc");
    ColumnBinding single = ColumnBinding.of(val);
    assertThat(single.getPlaceholderSql()).isEqualTo("?");
    assertThat(single.getParams()).containsExactly(val);

    ColumnBinding cast = ColumnBinding.of("?::timestamptz", ImmutableList.of(val));
    assertThat(cast.getPlaceholderSql()).isEqualTo("?::timestamptz");
    assertThat(cast.getParams()).containsExactly(val);
    assertThat(cast).isEqualTo(ColumnBinding.of("?::timestamptz", ImmutableList.of(val)));
    assertThat(cast.hashCode())
        .isEqualTo(ColumnBinding.of("?::timestamptz", ImmutableList.of(val)).hashCode());

    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("?, ?", ImmutableList.of(val)));
    assertThrows(IllegalArgumentException.class, () -> ColumnBinding.of("?", ImmutableList.of()));
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("x", ImmutableList.of(val)));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of(null, ImmutableList.of(val)));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of("?", null));
  }
}
