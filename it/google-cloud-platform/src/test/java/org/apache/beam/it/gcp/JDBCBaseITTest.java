/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.it.gcp;

import static com.google.common.truth.Truth.assertThat;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Checks that {@link JdbcDriverClasspath} resolves a version for each JDBC driver referenced by
 * {@link JDBCBaseIT} from the test classpath.
 *
 * <p>Only compile-time constants of {@link JDBCBaseIT} are referenced here, so the class (and the
 * GCP configuration its superclass requires) is never initialized.
 */
@RunWith(JUnit4.class)
public class JDBCBaseITTest {

  @Test
  public void resolvesMySqlDriverVersion() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.MYSQL_DRIVER, JDBCBaseIT.MYSQL_LOCAL_PATH))
        .isNotEmpty();
  }

  @Test
  public void resolvesPostgresDriverVersion() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.POSTGRES_DRIVER, JDBCBaseIT.POSTGRES_LOCAL_PATH))
        .isNotEmpty();
  }

  @Test
  public void resolvesOracleDriverVersion() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.ORACLE_DRIVER, JDBCBaseIT.ORACLE_LOCAL_PATH))
        .isNotEmpty();
  }

  @Test
  public void resolvesMsSqlDriverVersion() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.MSSQL_DRIVER, JDBCBaseIT.MSSQL_LOCAL_PATH))
        .isNotEmpty();
  }

  @Test
  public void classpathDriverVersionReturnsNullForUnknownClass() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion("com.example.NoSuchDriver", "com/example/x"))
        .isNull();
  }
}
