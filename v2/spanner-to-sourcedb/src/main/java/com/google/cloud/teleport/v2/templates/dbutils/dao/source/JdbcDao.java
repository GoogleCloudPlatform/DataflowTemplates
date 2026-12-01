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
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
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
          // Statements without bound parameters execute via plain Statement: currently every MySQL
          // and SQL Server write, non-LOB Oracle writes, and parameterless PostgreSQL deletes (for
          // example all-IS NULL predicates).
          // TODO: Switch to PreparedStatement whenever params != null and remove raw Statement
          // execution once MySQL, Oracle, and SQL Server migrate to PreparedStatement binding.
          try (Statement statement = connObj.createStatement()) {
            statement.executeUpdate(dmlStatement);
          }
        }

        if (transactionalCheck != null) {
          transactionalCheck.check();
        }
        connObj.commit();
      } catch (Exception e) {
        // Explicitly roll back before returning the connection to the pool so drivers that do not
        // auto-rollback on close (or non-HikariCP helpers) never commit partial writes.
        try {
          connObj.rollback();
        } catch (Exception rollbackEx) {
          e.addSuppressed(rollbackEx);
        }
        throw e;
      }
    }
  }

  private void bindParameter(PreparedStatement pstmt, int paramIdx, Object param)
      throws SQLException {
    if (param instanceof PreparedStatementValue) {
      ((PreparedStatementValue) param).bindTo(pstmt, paramIdx);
      return;
    }

    // Untyped parameters, currently only produced by OracleDMLGenerator (LOB bindings).
    if (param instanceof byte[]) {
      byte[] bytes = (byte[]) param;
      pstmt.setBlob(paramIdx, new ByteArrayInputStream(bytes), bytes.length);
    } else {
      pstmt.setObject(paramIdx, param);
    }
  }
}
