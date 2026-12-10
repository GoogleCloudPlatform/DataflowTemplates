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
 * Checks that the JDBC driver versions hard-coded in {@link JDBCBaseIT} match the versions Maven
 * resolves from pom.xml, so a driver version bump that forgets to update JDBCBaseIT fails here
 * instead of in the integration tests.
 *
 * <p>Only compile-time constants of {@link JDBCBaseIT} are referenced here, so the class (and the
 * GCP configuration its superclass requires) is never initialized.
 */
@RunWith(JUnit4.class)
public class JDBCBaseITTest {

  @Test
  public void mySqlDriverVersionMatchesPom() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.MYSQL_DRIVER, JDBCBaseIT.MYSQL_LOCAL_PATH))
        .isEqualTo(JDBCBaseIT.MYSQL_VERSION);
  }

  @Test
  public void oracleDriverVersionMatchesPom() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.ORACLE_DRIVER, JDBCBaseIT.ORACLE_LOCAL_PATH))
        .isEqualTo(JDBCBaseIT.ORACLE_VERSION);
  }

  @Test
  public void msSqlDriverVersionMatchesPom() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion(
                JDBCBaseIT.MSSQL_DRIVER, JDBCBaseIT.MSSQL_LOCAL_PATH))
        .isEqualTo(JDBCBaseIT.MSSQL_VERSION);
  }

  @Test
  public void classpathDriverVersionReturnsNullForUnknownClass() {
    assertThat(
            JdbcDriverClasspath.mavenArtifactVersion("com.example.NoSuchDriver", "com/example/x"))
        .isNull();
  }
}
