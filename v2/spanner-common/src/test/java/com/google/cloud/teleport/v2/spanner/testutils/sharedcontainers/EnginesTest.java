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

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;

/** Tests for {@link MySQLEngine} and {@link PostgresEngine}. No container is started. */
@RunWith(JUnit4.class)
public class EnginesTest {

  @Test
  public void mySql() {
    MySQLEngine engine = MySQLEngine.INSTANCE;
    JdbcDatabaseContainer<?> container = engine.newContainer();

    assertThat(engine.name()).isEqualTo("mysql");
    assertThat(container).isInstanceOf(MySQLContainer.class);
    assertThat(container.getDockerImageName()).isEqualTo("mysql:8.0.30");
    assertThat(container.getUsername()).isEqualTo("root");
    assertThat(container.getPassword()).matches("[a-z0-9]{16}");
    assertThat(engine.containerPort()).isEqualTo(MySQLContainer.MYSQL_PORT);
    assertThat(engine.maxDatabaseNameLength()).isEqualTo(64);
    assertThat(engine.createDatabaseSql("db")).isEqualTo("CREATE DATABASE `db`");
    assertThat(engine.dropDatabaseSql("db")).isEqualTo("DROP DATABASE IF EXISTS `db`");
    assertThat(engine.usageQueries())
        .containsEntry("currentConnections", engine.currentConnectionsQuery());
    assertThat(engine.usageQueries()).containsKey("maxUsedConnections");
  }

  @Test
  public void postgres() {
    PostgresEngine engine = PostgresEngine.INSTANCE;
    JdbcDatabaseContainer<?> container = engine.newContainer();

    assertThat(engine.name()).isEqualTo("postgres");
    assertThat(container).isInstanceOf(PostgreSQLContainer.class);
    assertThat(container.getDockerImageName()).isEqualTo("postgres:15.1");
    assertThat(container.getUsername()).isEqualTo("root");
    assertThat(container.getPassword()).matches("[a-z0-9]{16}");
    assertThat(engine.containerPort()).isEqualTo(PostgreSQLContainer.POSTGRESQL_PORT);
    assertThat(engine.maxDatabaseNameLength()).isEqualTo(63);
    assertThat(engine.createDatabaseSql("db")).isEqualTo("CREATE DATABASE \"db\"");
    assertThat(engine.dropDatabaseSql("db"))
        .isEqualTo("DROP DATABASE IF EXISTS \"db\" WITH (FORCE)");
    assertThat(engine.usageQueries())
        .containsEntry("currentConnections", engine.currentConnectionsQuery());
  }
}
