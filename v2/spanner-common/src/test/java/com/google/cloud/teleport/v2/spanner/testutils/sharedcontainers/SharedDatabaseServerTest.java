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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.Statement;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.testcontainers.containers.JdbcDatabaseContainer;

/** Tests for {@link SharedDatabaseServer}, with mocked containers and JDBC (no Docker). */
@RunWith(JUnit4.class)
public class SharedDatabaseServerTest {

  @After
  public void clearProperty() {
    System.clearProperty(SharedDatabaseServer.ENABLED_PROPERTY);
  }

  @Test
  public void isEnabled_followsProperty() {
    System.setProperty(SharedDatabaseServer.ENABLED_PROPERTY, "false");
    assertThat(SharedDatabaseServer.isEnabled()).isFalse();
    System.setProperty(SharedDatabaseServer.ENABLED_PROPERTY, "true");
    assertThat(SharedDatabaseServer.isEnabled()).isTrue();
  }

  @Test
  public void get_startsContainerOnceAndExposesConnectionDetails() throws SQLException {
    JdbcDatabaseContainer<?> container = FakeJdbc.container("once");
    FakeJdbc.connect("once", FakeJdbc.statementReturning("7"));
    FakeEngine engine = new FakeEngine("fake-once", () -> container);

    SharedDatabaseServer server = SharedDatabaseServer.get(engine);

    assertThat(SharedDatabaseServer.get(engine)).isSameInstanceAs(server);
    verify(container, times(1)).start();
    assertThat(server.getHost()).isNotEmpty();
    assertThat(server.getPort()).isEqualTo(5678);
    assertThat(server.getUsername()).isEqualTo("user");
    assertThat(server.getPassword()).isEqualTo("secret");
  }

  @Test
  public void createAndDropDatabase_runEngineSql() throws SQLException {
    Statement statement = FakeJdbc.statementReturning("3");
    FakeJdbc.connect("dbs", statement);
    SharedDatabaseServer server =
        SharedDatabaseServer.get(new FakeEngine("fake-dbs", () -> FakeJdbc.container("dbs")));

    String databaseName = server.createDatabase("My-Test.Name_That_Is_Long");

    // Lower case, non-name characters replaced, cut to fit the engine's 20 character limit with
    // an "_" and an 8 character random suffix.
    assertThat(databaseName).matches("my_test_nam_[a-z0-9]{8}");
    assertThat(databaseName).hasLength(20);
    verify(statement).execute("CREATE " + databaseName);

    server.dropDatabase(databaseName);
    verify(statement).execute("DROP " + databaseName);
  }

  @Test
  public void createDatabase_failureIsThrown() throws SQLException {
    Statement statement = mock(Statement.class);
    when(statement.execute(anyString())).thenThrow(new SQLException("boom"));
    FakeJdbc.connect("createfail", statement);
    SharedDatabaseServer server =
        SharedDatabaseServer.get(
            new FakeEngine("fake-createfail", () -> FakeJdbc.container("createfail")));

    assertThrows(RuntimeException.class, () -> server.createDatabase("test"));
  }

  @Test
  public void dropDatabase_failureIsLoggedNotThrown() throws SQLException {
    Statement statement = mock(Statement.class);
    when(statement.execute(anyString())).thenThrow(new SQLException("boom"));
    FakeJdbc.connect("dropfail", statement);
    SharedDatabaseServer server =
        SharedDatabaseServer.get(
            new FakeEngine("fake-dropfail", () -> FakeJdbc.container("dropfail")));

    server.dropDatabase("some_db");
  }

  @Test
  public void logUsage_readsEveryQueryEvenIfOneFails() throws SQLException {
    Statement statement = FakeJdbc.statementReturning("5");
    when(statement.executeQuery("SELECT first")).thenThrow(new SQLException("no permission"));
    FakeJdbc.connect("usage", statement);
    SharedDatabaseServer server =
        SharedDatabaseServer.get(new FakeEngine("fake-usage", () -> FakeJdbc.container("usage")));

    server.logUsage();

    verify(statement).executeQuery("SELECT first");
    verify(statement).executeQuery("SELECT second");
  }

  @Test
  public void logUsageAndSampling_connectionFailuresAreLogged() {
    // No connection is registered for this URL, so every connection attempt fails.
    SharedDatabaseServer server =
        SharedDatabaseServer.get(new FakeEngine("fake-noconn", () -> FakeJdbc.container("noconn")));

    server.logUsage();
    server.sampleConnections();
  }

  @Test
  public void sampleConnections_runsCurrentConnectionsQuery() throws SQLException {
    Statement statement = FakeJdbc.statementReturning("9");
    FakeJdbc.connect("sample", statement);
    SharedDatabaseServer server =
        SharedDatabaseServer.get(new FakeEngine("fake-sample", () -> FakeJdbc.container("sample")));

    server.sampleConnections();

    verify(statement).executeQuery("SELECT current");
  }

  @Test
  public void get_retriesFailedStartsThenGivesUp() {
    JdbcDatabaseContainer<?> container = FakeJdbc.container("neverstarts");
    doThrow(new RuntimeException("start failed")).when(container).start();
    doThrow(new RuntimeException("stop failed")).when(container).stop();
    FakeEngine engine = new FakeEngine("fake-neverstarts", () -> container);

    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> SharedDatabaseServer.get(engine));

    assertThat(e).hasMessageThat().contains("failed to start after 3 attempts");
    verify(container, times(3)).start();
    verify(container, times(3)).stop();
  }

  @Test
  public void randomAlphanumeric_usesLowerCaseLettersAndDigits() {
    assertThat(SharedDatabaseServer.randomAlphanumeric(32)).matches("[a-z0-9]{32}");
  }
}
