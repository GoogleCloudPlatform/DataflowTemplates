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
import java.math.BigInteger;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Objects;
import javax.annotation.Nullable;
import org.json.JSONObject;

/**
 * A typed value to be bound to a {@link PreparedStatement} placeholder by {@link
 * com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao}. Used by the JDBC sources to
 * write record data as parameters instead of SQL literals.
 *
 * <p>The value is always one of {@code String}, {@code byte[]}, {@code Boolean}, {@code
 * BigDecimal}, {@code Long}, {@code Double} or {@code null}. The {@link #getSqlType() SQL type} is
 * used to bind {@code null} values via {@link PreparedStatement#setNull(int, int)} and to
 * distinguish untyped strings ({@link Types#OTHER}) and national strings ({@link Types#NVARCHAR})
 * from typed {@code VARCHAR} strings.
 */
public final class PreparedStatementValue {

  @Nullable private final Object value;
  private final int sqlType;

  private PreparedStatementValue(@Nullable Object value, int sqlType) {
    this.value = value;
    this.sqlType = sqlType;
  }

  public static PreparedStatementValue ofString(@Nullable String value) {
    return value == null
        ? nullValue(Types.VARCHAR)
        : new PreparedStatementValue(value, Types.VARCHAR);
  }

  /**
   * Returns an untyped string binding ({@link Types#OTHER}).
   *
   * <p>Used by PostgreSQL ({@code pgjdbc}), which transmits {@link Types#OTHER} strings with OID
   * {@code UNSPECIFIED} ({@code 0}) so the server parses the bound parameter using the target
   * column's input function (for example {@code jsonb}, {@code uuid}, {@code date}, {@code time},
   * {@code real}, arrays, or enums) instead of rejecting {@code VARCHAR}. Other JDBC drivers may
   * interpret {@link Types#OTHER} differently.
   */
  public static PreparedStatementValue ofUntypedString(@Nullable String value) {
    return value == null ? nullValue(Types.OTHER) : new PreparedStatementValue(value, Types.OTHER);
  }

  /**
   * Returns a national (Unicode) string binding ({@link Types#NVARCHAR}), bound with {@link
   * PreparedStatement#setNString(int, String)}.
   *
   * <p>Used by SQL Server for {@code nvarchar} / {@code nchar} / {@code ntext} columns, whose other
   * strings are sent as non-Unicode {@code varchar} (see {@code sendStringParametersAsUnicode}).
   */
  public static PreparedStatementValue ofNString(@Nullable String value) {
    return value == null
        ? nullValue(Types.NVARCHAR)
        : new PreparedStatementValue(value, Types.NVARCHAR);
  }

  public static PreparedStatementValue ofBytes(@Nullable byte[] value) {
    return value == null
        ? nullValue(Types.VARBINARY)
        : new PreparedStatementValue(value, Types.VARBINARY);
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

  /**
   * Converts an arbitrary Java object (for example a value returned by a custom transformation) to
   * a typed value, preserving its Java type where possible. {@code null} and {@link
   * JSONObject#NULL} are bound as {@code NULL}. Values are always treated as data, never as SQL.
   */
  public static PreparedStatementValue fromObject(@Nullable Object value) {
    if (value == null || JSONObject.NULL.equals(value)) {
      return nullValue(Types.NULL);
    }
    if (value instanceof byte[]) {
      return ofBytes((byte[]) value);
    }
    if (value instanceof Boolean) {
      return ofBoolean((Boolean) value);
    }
    if (value instanceof BigDecimal) {
      return ofBigDecimal((BigDecimal) value);
    }
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) {
      return ofLong(((Number) value).longValue());
    }
    if (value instanceof BigInteger) {
      return ofBigDecimal(new BigDecimal((BigInteger) value));
    }
    if (value instanceof Double || value instanceof Float) {
      // Float is widened via its decimal text so that e.g. 1.1f stays 1.1 (not 1.100000023841858).
      double d = (value instanceof Float) ? Double.parseDouble(value.toString()) : (Double) value;
      // Bound as a double so that very large / small magnitudes keep their scientific notation.
      // NaN and Infinity are bound as text (the database then reports the conversion error).
      return Double.isFinite(d) ? ofDouble(d) : ofString(value.toString());
    }
    return ofString(value.toString());
  }

  @Nullable
  public Object getValue() {
    return value;
  }

  public int getSqlType() {
    return sqlType;
  }

  public boolean isNull() {
    return value == null;
  }

  /**
   * Binds this value to parameter {@code paramIdx} of {@code statement} with the setter of its Java
   * type, {@link PreparedStatement#setObject(int, Object, int)} for {@link Types#OTHER} untyped
   * strings, or {@link PreparedStatement#setNull(int, int)} with its SQL type for {@code null}.
   */
  public void bind(PreparedStatement statement, int paramIdx) throws SQLException {
    if (value == null) {
      statement.setNull(paramIdx, sqlType);
    } else if (sqlType == Types.OTHER) {
      // pgjdbc sends OID UNSPECIFIED (0) so PostgreSQL infers the target column type.
      statement.setObject(paramIdx, value, Types.OTHER);
    } else if (value instanceof byte[]) {
      statement.setBytes(paramIdx, (byte[]) value);
    } else if (value instanceof String && sqlType == Types.NVARCHAR) {
      statement.setNString(paramIdx, (String) value);
    } else if (value instanceof String) {
      statement.setString(paramIdx, (String) value);
    } else if (value instanceof Boolean) {
      statement.setBoolean(paramIdx, (Boolean) value);
    } else if (value instanceof BigDecimal) {
      statement.setBigDecimal(paramIdx, (BigDecimal) value);
    } else if (value instanceof Long) {
      statement.setLong(paramIdx, (Long) value);
    } else {
      // The factories only create the value types above and Double.
      statement.setDouble(paramIdx, (Double) value);
    }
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

  @Override
  public String toString() {
    String valueStr =
        value instanceof byte[] ? Arrays.toString((byte[]) value) : String.valueOf(value);
    return "PreparedStatementValue{value=" + valueStr + ", sqlType=" + sqlType + "}";
  }
}
