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
package com.google.cloud.teleport.v2.spanner.testutils.sharedcontainers;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import org.testcontainers.containers.JdbcDatabaseContainer;

/**
 * A JDBC driver for {@code jdbc:sharedtest:<name>} URLs, backed by Mockito mocks, so that {@link
 * SharedDatabaseServer} can be tested without Docker.
 */
final class FakeJdbc implements Driver {

  private static final String PREFIX = "jdbc:sharedtest:";
  private static final Map<String, Connection> CONNECTIONS = new ConcurrentHashMap<>();

  static {
    try {
      DriverManager.registerDriver(new FakeJdbc());
    } catch (SQLException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** A mocked statement whose queries return one row with {@code value} in its last column. */
  static Statement statementReturning(String value) throws SQLException {
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    ResultSetMetaData metaData = mock(ResultSetMetaData.class);
    when(statement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getMetaData()).thenReturn(metaData);
    when(metaData.getColumnCount()).thenReturn(2);
    when(resultSet.getString(2)).thenReturn(value);
    when(resultSet.getInt(2)).thenReturn(Integer.parseInt(value));
    return statement;
  }

  /** Makes {@code name}'s URL return a connection that hands out {@code statement}. */
  static Connection connect(String name, Statement statement) throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.createStatement()).thenReturn(statement);
    CONNECTIONS.put(name, connection);
    return connection;
  }

  /** A mocked, already "started" container whose JDBC URL is served by this driver. */
  @SuppressWarnings("unchecked")
  static JdbcDatabaseContainer<?> container(String name) {
    JdbcDatabaseContainer<?> container = mock(JdbcDatabaseContainer.class);
    when(container.getJdbcUrl()).thenReturn(PREFIX + name);
    when(container.getUsername()).thenReturn("user");
    when(container.getPassword()).thenReturn("secret");
    when(container.getDockerImageName()).thenReturn("fake:1");
    when(container.getMappedPort(1234)).thenReturn(5678);
    return container;
  }

  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    if (!acceptsURL(url)) {
      return null;
    }
    Connection connection = CONNECTIONS.get(url.substring(PREFIX.length()));
    if (connection == null) {
      throw new SQLException("No connection for " + url);
    }
    return connection;
  }

  @Override
  public boolean acceptsURL(String url) {
    return url != null && url.startsWith(PREFIX);
  }

  @Override
  public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
    return new DriverPropertyInfo[0];
  }

  @Override
  public int getMajorVersion() {
    return 1;
  }

  @Override
  public int getMinorVersion() {
    return 0;
  }

  @Override
  public boolean jdbcCompliant() {
    return false;
  }

  @Override
  public Logger getParentLogger() {
    return Logger.getGlobal();
  }
}
