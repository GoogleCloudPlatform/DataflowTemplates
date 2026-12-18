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
package com.google.cloud.teleport.v2.templates.source.sqlserver;

import com.google.cloud.teleport.v2.spanner.migrations.connection.ConnectionHelperRequest;
import com.google.cloud.teleport.v2.spanner.migrations.connection.IConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.connection.JdbcConnectionHelper;
import com.google.cloud.teleport.v2.spanner.migrations.shard.Shard;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.JdbcShardConfig;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.SourceConfigParser;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.SourceConnectionConfig;
import com.google.cloud.teleport.v2.spanner.migrations.utils.ISecretManagerAccessor;
import com.google.cloud.teleport.v2.spanner.migrations.utils.SecretManagerAccessorImpl;
import com.google.cloud.teleport.v2.spanner.sourceddl.SQLServerInformationSchemaScanner;
import com.google.cloud.teleport.v2.spanner.sourceddl.SourceSchema;
import com.google.cloud.teleport.v2.templates.constants.Constants;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.IDao;
import com.google.cloud.teleport.v2.templates.dbutils.dao.source.JdbcDao;
import com.google.cloud.teleport.v2.templates.dbutils.dml.IDMLGenerator;
import com.google.cloud.teleport.v2.templates.dbutils.processor.ISpToSrcSourceConnector;
import com.google.common.annotations.VisibleForTesting;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.values.TupleTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SQLServerSpToSrcSourceConnector implements ISpToSrcSourceConnector {

  private static final Logger LOG = LoggerFactory.getLogger(SQLServerSpToSrcSourceConnector.class);
  private static final String JDBC_URL_PREFIX = "jdbc:sqlserver://";

  /**
   * SQL Server error codes for statements that fail the same way on every retry, because the
   * statement or the value itself is rejected:
   *
   * <ul>
   *   <li>102: Incorrect syntax near '...'
   *   <li>207: Invalid column name '...'
   *   <li>208: Invalid object name '...'
   *   <li>220: Arithmetic overflow error for data type tinyint/smallint, value = ...
   *   <li>241: Conversion failed when converting date and/or time from character string
   *   <li>242: The conversion of a varchar data type to a datetime/smalldatetime data type resulted
   *       in an out-of-range value
   *   <li>245: Conversion failed when converting the varchar value '...' to data type ...
   *   <li>515: Cannot insert the value NULL into column '...'; column does not allow nulls
   *   <li>544: Cannot insert explicit value for identity column when IDENTITY_INSERT is OFF
   *   <li>2628: String or binary data would be truncated in table '...', column '...' (SQL Server
   *       2019 and later)
   *   <li>8114: Error converting data type varchar to ...
   *   <li>8115: Arithmetic overflow error converting ... to data type ...
   *   <li>8152: String or binary data would be truncated
   *   <li>9813: The timezone provided to builtin function switchoffset would cause the
   *       datetimeoffset to overflow the range of valid date range
   * </ul>
   *
   * <p>547 is permanent only for a CHECK constraint, see {@link #isCheckConstraintViolation}.
   */
  private static final Set<Integer> PERMANENT_ERROR_CODES =
      Set.of(102, 207, 208, 220, 241, 242, 245, 515, 544, 2628, 8114, 8115, 8152, 9813);

  private final IConnectionHelper connectionHelper;

  public SQLServerSpToSrcSourceConnector() {
    this.connectionHelper = new JdbcConnectionHelper();
  }

  @VisibleForTesting
  SQLServerSpToSrcSourceConnector(IConnectionHelper connectionHelper) {
    this.connectionHelper = connectionHelper;
  }

  @Override
  public IDMLGenerator getDmlGenerator() {
    return new SQLServerDMLGenerator();
  }

  @Override
  public IConnectionHelper getConnectionHelper() {
    return connectionHelper;
  }

  String getConnectionUrl(Shard shard) {
    StringBuilder url =
        new StringBuilder(
            JDBC_URL_PREFIX
                + shard.getHost()
                + ":"
                + shard.getPort()
                + ";databaseName="
                + shard.getDbName());
    String connectionProperties = shard.getConnectionProperties();
    String propsLower =
        (connectionProperties != null) ? connectionProperties.toLowerCase(Locale.ROOT) : "";
    if (!propsLower.contains("trustservercertificate")) {
      url.append(";trustServerCertificate=true");
    }
    if (!propsLower.contains("encrypt")) {
      url.append(";encrypt=false");
    }
    if (connectionProperties != null && !connectionProperties.trim().isEmpty()) {
      String props = connectionProperties.trim();
      if (!props.startsWith(";")) {
        url.append(";");
      }
      url.append(props);
    }
    return url.toString();
  }

  @Override
  public IDao getDao(Shard shard) {
    return new JdbcDao(getWriterConnectionUrl(shard), shard.getUserName(), getConnectionHelper());
  }

  /**
   * URL of the connections that write the replicated records: {@link #getConnectionUrl(Shard)} with
   * {@code sendStringParametersAsUnicode=false} unless the URL already sets it, so that {@link
   * SQLServerDMLGenerator} sends non-national string parameters as {@code varchar} (matching {@code
   * varchar} columns without an implicit conversion of the column) and national ones as {@code
   * nvarchar} via {@code setNString}. Other connections (schema scan, validation) keep the driver
   * default.
   */
  String getWriterConnectionUrl(Shard shard) {
    String url = getConnectionUrl(shard);
    if (url.toLowerCase(Locale.ROOT).contains("sendstringparametersasunicode")) {
      return url;
    }
    return url + (url.endsWith(";") ? "" : ";") + "sendStringParametersAsUnicode=false";
  }

  @Override
  public void initConnectionHelper(List<Shard> shards, int maxConnections) {
    if (!connectionHelper.isConnectionPoolInitialized()) {
      for (Shard shard : shards) {
        shard.setConnectionUrl(getWriterConnectionUrl(shard));
      }
      ConnectionHelperRequest request =
          new ConnectionHelperRequest(
              shards, null, maxConnections, "com.microsoft.sqlserver.jdbc.SQLServerDriver", null);
      connectionHelper.init(request);
    }
  }

  @Override
  public List<Shard> parseShardConfig(String shardFilePath) throws Exception {
    ISecretManagerAccessor secretManagerAccessor = new SecretManagerAccessorImpl();
    SourceConfigParser sourceConfigParser = new SourceConfigParser(secretManagerAccessor);
    SourceConnectionConfig sourceConnectionConfig =
        sourceConfigParser.parseConfiguration("sqlserver", shardFilePath);
    if (sourceConnectionConfig instanceof JdbcShardConfig) {
      return ((JdbcShardConfig) sourceConnectionConfig).getShardConfigs();
    }
    throw new IllegalArgumentException(
        "Expected JdbcShardConfig but got: " + sourceConnectionConfig.getClass());
  }

  @Override
  public void validate(List<Shard> shards, PipelineOptions options) throws Exception {
    for (Shard shard : shards) {
      try (Connection conn = createConnection(shard)) {
        try (Statement stmt = conn.createStatement();
            ResultSet rs =
                stmt.executeQuery(
                    "SELECT CASE WHEN DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = 'READ_ONLY' THEN 1 ELSE 0 END")) {
          if (rs.next() && rs.getInt(1) == 1) {
            throw new RuntimeException(
                "SQL Server destination is in read-only mode for shard: "
                    + shard.getLogicalShardId());
          }
        }
      }
    }
  }

  @Override
  public SourceSchema getInformationSchema(List<Shard> shards) throws Exception {
    try (Connection connection = createConnection(shards.get(0))) {
      return new SQLServerInformationSchemaScanner(connection, shards.get(0).getDbName()).scan();
    }
  }

  @VisibleForTesting
  Connection createConnection(Shard shard) throws Exception {
    Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver");
    return DriverManager.getConnection(
        getConnectionUrl(shard), shard.getUserName(), shard.getPassword());
  }

  @Override
  public boolean supportsSharding() {
    return true;
  }

  @Override
  public boolean shouldUpdateReadValuesToSpannerRecord() {
    return true;
  }

  @Override
  public TupleTag<String> classifyException(Throwable cause) {
    if (cause instanceof SQLSyntaxErrorException || cause instanceof SQLDataException) {
      return Constants.PERMANENT_ERROR_TAG;
    }
    if (cause instanceof SQLNonTransientConnectionException) {
      return Constants.PERMANENT_ERROR_TAG;
    }
    if (cause instanceof SQLException sqlEx) {
      int errorCode = sqlEx.getErrorCode();
      String sqlState = sqlEx.getSQLState();
      // Integrity constraint violations other than 515 and a 547 CHECK (547 for a FOREIGN KEY or
      // REFERENCE constraint, 2601: duplicate key with unique index, 2627: PRIMARY KEY violation,
      // SQLSTATE class 23) are intentionally NOT classified as permanent, consistent with the
      // other JDBC source connectors. They are typically caused by out-of-order delivery (e.g. a
      // child row arriving before its parent on another shard) and succeed on retry once the
      // dependent row has been written.
      if (PERMANENT_ERROR_CODES.contains(errorCode)) {
        return Constants.PERMANENT_ERROR_TAG;
      }
      if (errorCode == 547 && isCheckConstraintViolation(sqlEx)) {
        return Constants.PERMANENT_ERROR_TAG;
      }
      if (sqlState != null && (sqlState.startsWith("42") || sqlState.startsWith("22"))) {
        return Constants.PERMANENT_ERROR_TAG;
      }
    }
    return null;
  }

  /**
   * Returns whether a SQL Server error 547 was raised by a CHECK constraint. The same error code is
   * used for FOREIGN KEY and REFERENCE constraints, which can succeed on retry; the message names
   * the kind of constraint, e.g. "The INSERT statement conflicted with the CHECK constraint ...".
   * The match uses the English (us_english) message text; a localized message stays retryable.
   */
  private static boolean isCheckConstraintViolation(SQLException sqlEx) {
    String message = sqlEx.getMessage();
    return message != null && message.contains("conflicted with the CHECK constraint");
  }
}
