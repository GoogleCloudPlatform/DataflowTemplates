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

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Immutable typed value to be bound to a {@link PreparedStatement} placeholder.
 *
 * <p>The underlying value is one of {@code String}, {@code byte[]}, {@code Boolean}, {@code
 * BigDecimal}, {@code Long}, {@code Double}, or {@code null}. Each factory pairs the value with its
 * {@link Types} code, which drives {@link #bindTo(PreparedStatement, int)} and {@link
 * PreparedStatement#setNull(int, int)}.
 */
public final class PreparedStatementValue {

  @Nullable private final Object value;
  private final int sqlType;

  public static PreparedStatementValue ofString(@Nullable String value) {
    return value == null
        ? nullValue(Types.VARCHAR)
        : new PreparedStatementValue(value, Types.VARCHAR);
  }

  /**
   * Returns an untyped string binding ({@link Types#OTHER}).
   *
   * <p>Defined for {@code pgjdbc} (PostgreSQL), which transmits {@link Types#OTHER} strings with
   * OID {@code UNSPECIFIED} ({@code 0}) so the PostgreSQL server parses the bound parameter using
   * the target column's input function (for example {@code jsonb}, {@code uuid}, {@code date},
   * {@code time}, {@code real}, arrays, or enums) without SQL concatenation. Other JDBC drivers may
   * interpret {@link Types#OTHER} differently.
   */
  public static PreparedStatementValue ofUntypedString(@Nullable String value) {
    return value == null ? nullValue(Types.OTHER) : new PreparedStatementValue(value, Types.OTHER);
  }

  public static PreparedStatementValue ofBytes(@Nullable byte[] value) {
    return value == null
        ? nullValue(Types.VARBINARY)
        : new PreparedStatementValue(value.clone(), Types.VARBINARY);
  }

  public static PreparedStatementValue ofBoolean(@Nullable Boolean value) {
    return value == null
        ? nullValue(Types.BOOLEAN)
        : new PreparedStatementValue(value, Types.BOOLEAN);
  }

  public static PreparedStatementValue ofBigDecimal(@Nullable BigDecimal value) {
    return value == null
        ? nullValue(Types.DECIMAL)
        : new PreparedStatementValue(value, Types.DECIMAL);
  }

  public static PreparedStatementValue ofLong(@Nullable Long value) {
    return value == null
        ? nullValue(Types.BIGINT)
        : new PreparedStatementValue(value, Types.BIGINT);
  }

  public static PreparedStatementValue ofDouble(@Nullable Double value) {
    return value == null
        ? nullValue(Types.DOUBLE)
        : new PreparedStatementValue(value, Types.DOUBLE);
  }

  public static PreparedStatementValue nullValue(int sqlType) {
    return new PreparedStatementValue(null, sqlType);
  }

  private PreparedStatementValue(@Nullable Object value, int sqlType) {
    this.value = value;
    this.sqlType = sqlType;
  }

  /**
   * Binds this parameter to {@code pstmt} at 1-based position {@code paramIdx}.
   *
   * <p>Dispatches by {@link #getSqlType()} directly against the internal reference so {@code
   * byte[]} parameters are not copied again during binding.
   *
   * @throws SQLException if the JDBC driver rejects the parameter binding
   * @throws IllegalArgumentException if {@code sqlType} is not supported for a non-null value
   */
  public void bindTo(PreparedStatement pstmt, int paramIdx) throws SQLException {
    if (value == null) {
      pstmt.setNull(paramIdx, sqlType);
      return;
    }
    switch (sqlType) {
      case Types.VARCHAR:
        pstmt.setString(paramIdx, (String) value);
        break;
      case Types.OTHER:
        // pgjdbc sends OID UNSPECIFIED (0) so PostgreSQL infers the target column type.
        pstmt.setObject(paramIdx, value, Types.OTHER);
        break;
      case Types.VARBINARY:
        pstmt.setBytes(paramIdx, (byte[]) value);
        break;
      case Types.BOOLEAN:
        pstmt.setBoolean(paramIdx, (Boolean) value);
        break;
      case Types.DECIMAL:
        pstmt.setBigDecimal(paramIdx, (BigDecimal) value);
        break;
      case Types.BIGINT:
        pstmt.setLong(paramIdx, (Long) value);
        break;
      case Types.DOUBLE:
        pstmt.setDouble(paramIdx, (Double) value);
        break;
      default:
        throw new IllegalArgumentException(
            "Unsupported PreparedStatementValue SQL type: " + sqlType);
    }
  }

  /**
   * Returns the underlying parameter value ({@code null} for SQL {@code NULL}). Returns a defensive
   * copy for {@code byte[]} values so callers cannot mutate this instance.
   */
  @Nullable
  public Object getValue() {
    return value instanceof byte[] ? ((byte[]) value).clone() : value;
  }

  public int getSqlType() {
    return sqlType;
  }

  public boolean isNull() {
    return value == null;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof PreparedStatementValue)) {
      return false;
    }
    PreparedStatementValue that = (PreparedStatementValue) o;
    return sqlType == that.sqlType && Objects.deepEquals(value, that.value);
  }

  @Override
  public int hashCode() {
    int valueHash =
        value instanceof byte[] ? Arrays.hashCode((byte[]) value) : Objects.hashCode(value);
    return 31 * valueHash + sqlType;
  }

  /** Returns a redacted representation containing SQL type and metadata without raw row data. */
  @Override
  public String toString() {
    if (value == null) {
      return "PreparedStatementValue{sqlType=" + sqlType + ", value=null}";
    }
    if (value instanceof byte[]) {
      return "PreparedStatementValue{sqlType="
          + sqlType
          + ", length="
          + ((byte[]) value).length
          + "}";
    }
    if (value instanceof String) {
      return "PreparedStatementValue{sqlType="
          + sqlType
          + ", length="
          + ((String) value).length()
          + "}";
    }
    return "PreparedStatementValue{sqlType="
        + sqlType
        + ", type="
        + value.getClass().getSimpleName()
        + "}";
  }
}
