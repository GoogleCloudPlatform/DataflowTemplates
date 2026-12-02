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
import java.sql.Connection;
import java.sql.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JdbcDao implements IDao {
  private String sqlUrl;
  private String sqlUser;

  private final IConnectionHelper connectionHelper;

  private static final Logger LOG = LoggerFactory.getLogger(JdbcDao.class);

  public JdbcDao(String sqlUrl, String sqlUser, IConnectionHelper connectionHelper) {
    this.sqlUrl = sqlUrl;
    this.sqlUser = sqlUser;
    this.connectionHelper = connectionHelper;
  }

  @Override
  public void write(
      DMLGeneratorResponse dmlGeneratorResponse, TransactionalCheck transactionalCheck)
      throws Exception {
    Connection connObj = null;
    Statement statement = null;

    String dmlStatement = dmlGeneratorResponse.getDmlStatement();

    try {
      connObj = (Connection) connectionHelper.getConnection(this.sqlUrl + "/" + this.sqlUser);
      if (connObj == null) {
        throw new ConnectionException("Connection is null");
      }
      connObj.setAutoCommit(false);
      java.util.List<Object> params = dmlGeneratorResponse.getPreparedStatementParameters();
      if (params != null && !params.isEmpty()) {
        java.sql.PreparedStatement pstmt = connObj.prepareStatement(dmlStatement);
        statement = pstmt;
        int paramIdx = 1;
        for (Object param : params) {
          bindParameter(pstmt, paramIdx++, param);
        }
        pstmt.executeUpdate();
      } else {
        statement = connObj.createStatement();
        statement.executeUpdate(dmlStatement);
      }

      if (transactionalCheck != null) {
        transactionalCheck.check();
      }
      connObj.commit();

    } finally {
      // Close the connection even if closing the statement fails, so that the pooled connection
      // (and its uncommitted transaction) is always released.
      try {
        if (statement != null) {
          statement.close();
        }
      } finally {
        if (connObj != null) {
          connObj.close();
        }
      }
    }
  }

  /** Binds a prepared statement parameter. Sources can override this for type specific binding. */
  protected void bindParameter(java.sql.PreparedStatement pstmt, int paramIdx, Object param)
      throws java.sql.SQLException {
    if (param instanceof PreparedStatementValue) {
      ((PreparedStatementValue) param).bind(pstmt, paramIdx);
    } else if (param instanceof byte[]) {
      byte[] bytes = (byte[]) param;
      pstmt.setBlob(paramIdx, new java.io.ByteArrayInputStream(bytes), bytes.length);
    } else {
      pstmt.setObject(paramIdx, param);
    }
  }
}
