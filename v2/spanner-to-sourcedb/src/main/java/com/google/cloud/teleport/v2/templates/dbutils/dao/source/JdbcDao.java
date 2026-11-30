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
package com.google.cloud.teleport.v2.templates.dbutils.dao.source;

import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ConnectionException;
import com.google.cloud.teleport.v2.templates.dbutils.dml.PreparedStatementValue;
import com.google.cloud.teleport.v2.templates.models.DMLGeneratorResponse;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;

public class JdbcDao implements IDao {
  private final String sqlUrl;
  private final String sqlUser;
  private final IConnectionHelper connectionHelper;

  public JdbcDao(String sqlUrl, String sqlUser, IConnectionHelper connectionHelper) {
    this.sqlUrl = sqlUrl;
    this.sqlUser = sqlUser;
    this.connectionHelper = connectionHelper;
  }

  @Override
  public void write(
      DMLGeneratorResponse dmlGeneratorResponse, TransactionalCheck transactionalCheck)
      throws Exception {
    String dmlStatement = dmlGeneratorResponse.getDmlStatement();

    // Try-with-resources ensures the pooled connection is always returned even if statement.close()
    // throws on a broken socket or after a failed transactional check.
    try (Connection connObj =
        (Connection) connectionHelper.getConnection(this.sqlUrl + "/" + this.sqlUser)) {
      if (connObj == null) {
        throw new ConnectionException("Connection is null");
      }
      connObj.setAutoCommit(false);
      try {
        List<Object> params = dmlGeneratorResponse.getPreparedStatementParameters();
        if (params != null && !params.isEmpty()) {
          try (PreparedStatement pstmt = connObj.prepareStatement(dmlStatement)) {
            int paramIdx = 1;
            for (Object param : params) {
              bindParameter(pstmt, paramIdx++, param);
            }
            pstmt.executeUpdate();
          }
        } else {
          // Raw Statement fallback retained for un-migrated dialects (Oracle, SQL Server).
          try (Statement statement = connObj.createStatement()) {
            statement.executeUpdate(dmlStatement);
          }
        }

        if (transactionalCheck != null) {
          transactionalCheck.check();
        }
        connObj.commit();
      } catch (Throwable t) {
        // Explicitly roll back before returning the connection to the pool so drivers that do not
        // auto-rollback on close (or non-HikariCP helpers) never commit partial writes.
        try {
          connObj.rollback();
        } catch (Throwable rollbackEx) {
          t.addSuppressed(rollbackEx);
        }
        throw t;
      }
    }
  }

  /**
   * Binds a prepared statement parameter. Handles typed {@link PreparedStatementValue} entries
   * uniformly across JDBC dialects, falling back to legacy raw parameter binding for un-migrated
   * dialects.
   */
  protected void bindParameter(PreparedStatement pstmt, int paramIdx, Object param)
      throws SQLException {
    if (param instanceof PreparedStatementValue) {
      PreparedStatementValue bindValue = (PreparedStatementValue) param;
      Object value = bindValue.getValue();
      if (value == null) {
        pstmt.setNull(paramIdx, bindValue.getSqlType());
      } else if (bindValue.getSqlType() == Types.OTHER) {
        // Must precede the String check: untyped strings (e.g. PostgreSQL jsonb/uuid/date/time)
        // carry a String payload with Types.OTHER so the driver sends OID UNSPECIFIED.
        pstmt.setObject(paramIdx, value, Types.OTHER);
      } else if (value instanceof byte[]) {
        pstmt.setBytes(paramIdx, (byte[]) value);
      } else if (value instanceof String) {
        pstmt.setString(paramIdx, (String) value);
      } else if (value instanceof Boolean) {
        pstmt.setBoolean(paramIdx, (Boolean) value);
      } else if (value instanceof BigDecimal) {
        pstmt.setBigDecimal(paramIdx, (BigDecimal) value);
      } else if (value instanceof Long) {
        pstmt.setLong(paramIdx, (Long) value);
      } else if (value instanceof Float) {
        pstmt.setFloat(paramIdx, (Float) value);
      } else if (value instanceof Double) {
        pstmt.setDouble(paramIdx, (Double) value);
      } else {
        // Defensive fallback for any future PreparedStatementValue payload types.
        pstmt.setObject(paramIdx, value, bindValue.getSqlType());
      }
      return;
    }

    // Legacy raw parameter binding retained for un-migrated dialects (e.g. Oracle LOB params).
    if (param instanceof byte[]) {
      byte[] bytes = (byte[]) param;
      pstmt.setBlob(paramIdx, new ByteArrayInputStream(bytes), bytes.length);
    } else {
      pstmt.setObject(paramIdx, param);
    }
  }
}
