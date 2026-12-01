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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.util.List;
import java.util.Objects;

/**
 * Holds the template-generated SQL placeholder fragment for a single column in a parameterized DML
 * statement together with the ordered {@link PreparedStatementValue} parameters bound to it.
 *
 * <p>The SQL fragment is always produced by the template (for example {@code ?} or {@code
 * ?::timestamptz}) and never contains user or record data.
 */
public final class ColumnBinding {

  public static final String PLACEHOLDER = "?";

  private final String placeholderSql;
  private final ImmutableList<PreparedStatementValue> params;

  /** Returns a binding with a single {@code ?} placeholder. */
  public static ColumnBinding of(PreparedStatementValue value) {
    Preconditions.checkNotNull(value, "value must not be null");
    return new ColumnBinding(PLACEHOLDER, ImmutableList.of(value));
  }

  /**
   * Returns a binding with a template-generated SQL fragment containing one unescaped {@code ?}
   * placeholder per parameter.
   *
   * <p>Escaped {@code ??} pairs (used by {@code pgjdbc} for PostgreSQL {@code jsonb} operators) are
   * not counted as parameter placeholders.
   *
   * @throws NullPointerException if {@code placeholderSql} or {@code params} is null
   * @throws IllegalArgumentException if the unescaped {@code ?} count does not match {@code
   *     params.size()}
   */
  public static ColumnBinding of(String placeholderSql, List<PreparedStatementValue> params) {
    return new ColumnBinding(placeholderSql, params);
  }

  /** Returns a SQL {@code NULL} binding with a single {@code ?} placeholder. */
  public static ColumnBinding ofNull(int sqlType) {
    return of(PreparedStatementValue.nullValue(sqlType));
  }

  /**
   * Returns a SQL {@code NULL} binding using a template-generated placeholder fragment (for example
   * {@code ?::timestamptz} or another dialect-specific cast).
   */
  public static ColumnBinding ofNull(String placeholderSql, int sqlType) {
    return of(placeholderSql, ImmutableList.of(PreparedStatementValue.nullValue(sqlType)));
  }

  private ColumnBinding(String placeholderSql, List<PreparedStatementValue> params) {
    Preconditions.checkNotNull(placeholderSql, "placeholderSql must not be null");
    Preconditions.checkNotNull(params, "params must not be null");
    Preconditions.checkArgument(
        !placeholderSql.trim().isEmpty(), "placeholderSql must not be blank");
    int placeholderCount = countPlaceholders(placeholderSql);
    Preconditions.checkArgument(
        placeholderCount == params.size(),
        "Placeholder count %s does not match parameter count %s for SQL fragment: %s",
        placeholderCount,
        params.size(),
        placeholderSql);
    this.placeholderSql = placeholderSql;
    this.params = ImmutableList.copyOf(params);
  }

  private static int countPlaceholders(String sql) {
    int count = 0;
    for (int i = 0; i < sql.length(); i++) {
      if (sql.charAt(i) == '?') {
        if (i + 1 < sql.length() && sql.charAt(i + 1) == '?') {
          i++; // Skip pgjdbc escaped '??' operator.
        } else {
          count++;
        }
      }
    }
    return count;
  }

  public String getPlaceholderSql() {
    return placeholderSql;
  }

  public ImmutableList<PreparedStatementValue> getParams() {
    return params;
  }

  /**
   * Returns {@code true} if this binding represents a single SQL {@code NULL} value regardless of
   * whether its placeholder fragment carries a type cast.
   */
  public boolean isSqlNull() {
    return params.size() == 1 && params.get(0).isNull();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ColumnBinding)) {
      return false;
    }
    ColumnBinding that = (ColumnBinding) o;
    return placeholderSql.equals(that.placeholderSql) && params.equals(that.params);
  }

  @Override
  public int hashCode() {
    return Objects.hash(placeholderSql, params);
  }

  @Override
  public String toString() {
    return "ColumnBinding{placeholderSql=" + placeholderSql + ", params=" + params + "}";
  }
}
