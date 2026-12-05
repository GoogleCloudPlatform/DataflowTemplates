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
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.verify;

import java.sql.Statement;
import org.apache.beam.it.jdbc.MySQLResourceManager;
import org.apache.beam.it.jdbc.PostgresResourceManager;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.Description;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for {@link SharedContainerDatabases}. The shared MySQL and PostgreSQL servers are replaced
 * by servers on mocked containers, so no Docker is needed.
 */
@RunWith(JUnit4.class)
public class SharedContainerDatabasesTest {

  private static Statement mySqlStatement;
  private static Statement postgresStatement;

  @BeforeClass
  public static void useFakeSharedServers() throws Exception {
    mySqlStatement = FakeJdbc.statementReturning("1");
    FakeJdbc.connect("shared-mysql", mySqlStatement);
    postgresStatement = FakeJdbc.statementReturning("1");
    FakeJdbc.connect("shared-postgres", postgresStatement);
    // Registers fake servers under the real engines' names, so mySql() and postgres() use them.
    SharedDatabaseServer.get(
        new FakeEngine(MySQLEngine.INSTANCE.name(), () -> FakeJdbc.container("shared-mysql")));
    SharedDatabaseServer.get(
        new FakeEngine(
            PostgresEngine.INSTANCE.name(), () -> FakeJdbc.container("shared-postgres")));
  }

  @Test
  public void mySqlAndPostgres_useSharedServersAndDropDatabasesAfterClass() throws Throwable {
    MySQLResourceManager mySql = SharedContainerDatabases.mySql(getClass(), "MySqlTest");
    PostgresResourceManager postgres = SharedContainerDatabases.postgres(getClass(), "PgTest");

    assertThat(mySql.getDatabaseName()).startsWith("mysqltest_");
    assertThat(mySql.getUsername()).isEqualTo("user");
    assertThat(mySql.getPassword()).isEqualTo("secret");
    assertThat(postgres.getDatabaseName()).startsWith("pgtest_");
    verify(mySqlStatement).execute("CREATE " + mySql.getDatabaseName());
    verify(postgresStatement).execute("CREATE " + postgres.getDatabaseName());

    boolean[] ran = {false};
    SharedContainerDatabases.dropDatabasesAfterClass()
        .apply(
            new org.junit.runners.model.Statement() {
              @Override
              public void evaluate() {
                ran[0] = true;
              }
            },
            Description.createSuiteDescription(getClass()))
        .evaluate();

    assertThat(ran[0]).isTrue();
    verify(mySqlStatement).execute("DROP " + mySql.getDatabaseName());
    verify(postgresStatement).execute(startsWith("DROP pgtest_"));
  }

  @Test
  public void dropDatabasesAfterClass_withoutDatabasesOnlyRunsTheTests() throws Throwable {
    boolean[] ran = {false};
    SharedContainerDatabases.dropDatabasesAfterClass()
        .apply(
            new org.junit.runners.model.Statement() {
              @Override
              public void evaluate() {
                ran[0] = true;
              }
            },
            Description.createSuiteDescription(String.class))
        .evaluate();

    assertThat(ran[0]).isTrue();
  }
}
