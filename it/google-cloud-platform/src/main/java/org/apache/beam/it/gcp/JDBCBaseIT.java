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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.it.common.utils.IORedirectUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class JDBCBaseIT extends TemplateTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(JDBCBaseIT.class);

  // The sub-folder to store the jars in GCS.
  private static final String GCS_PREFIX = "jars/";

  // The .jar suffix for generating JDBC jar names
  private static final String JAR_SUFFIX = ".jar";

  // The JDBC Driver fully-qualified class names
  protected static final String MYSQL_DRIVER = "com.mysql.jdbc.Driver";
  protected static final String POSTGRES_DRIVER = "org.postgresql.Driver";
  protected static final String ORACLE_DRIVER = "oracle.jdbc.driver.OracleDriver";
  protected static final String MSSQL_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver";

  // The relative path to the JDBC drivers under Maven's `.m2/repository` directory
  static final String MYSQL_LOCAL_PATH = "mysql/mysql-connector-java";
  static final String POSTGRES_LOCAL_PATH = "org/postgresql/postgresql";
  static final String ORACLE_LOCAL_PATH = "com/oracle/database/jdbc/ojdbc8";
  static final String MSSQL_LOCAL_PATH = "com/microsoft/sqlserver/mssql-jdbc";

  // The name of the JDBC driver jars sans the .jar suffix
  private static final String MYSQL_JAR_PREFIX = "mysql-connector-java";
  private static final String POSTGRES_JAR_PREFIX = "postgresql";
  private static final String ORACLE_JAR_PREFIX = "ojdbc8";
  private static final String MSSQL_JAR_PREFIX = "mssql-jdbc";

  // Maps each driver class whose jar this test has already uploaded to its uploaded jar name. Jars
  // are uploaded lazily, the first time a test asks for the corresponding *DriverGCSPath(), so
  // tests only upload the drivers they use.
  private final Map<String, String> uploadedDriverJars = new HashMap<>();

  // The local Maven repository path. It does not change between tests, and resolving it may spawn
  // `mvn help:evaluate`, so it is computed once and cached.
  private static volatile String mvnBaseRepoPath;

  protected String mySqlDriverGCSPath() {
    return driverGCSPath(MYSQL_DRIVER, MYSQL_LOCAL_PATH, MYSQL_JAR_PREFIX);
  }

  protected String postgresDriverGCSPath() {
    return driverGCSPath(POSTGRES_DRIVER, POSTGRES_LOCAL_PATH, POSTGRES_JAR_PREFIX);
  }

  protected String oracleDriverGCSPath() {
    return driverGCSPath(ORACLE_DRIVER, ORACLE_LOCAL_PATH, ORACLE_JAR_PREFIX);
  }

  protected String msSqlDriverGCSPath() {
    return driverGCSPath(MSSQL_DRIVER, MSSQL_LOCAL_PATH, MSSQL_JAR_PREFIX);
  }

  /**
   * Returns the GCS path of the jar for {@code driverClass}, uploading it first if this test has
   * not uploaded it yet.
   */
  private synchronized String driverGCSPath(
      String driverClass, String localPath, String jarPrefix) {
    String jarName = uploadedDriverJars.get(driverClass);
    if (jarName == null) {
      try {
        jarName = uploadDriverJar(driverClass, localPath, jarPrefix);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to upload JDBC driver jar for " + driverClass, e);
      }
      uploadedDriverJars.put(driverClass, jarName);
    }
    return getGcsPath(GCS_PREFIX + jarName);
  }

  private String mvnBaseRepoPath() {
    String path = mvnBaseRepoPath;
    if (path == null) {
      synchronized (JDBCBaseIT.class) {
        path = mvnBaseRepoPath;
        if (path == null) {
          path = getMvnBaseRepoPath();
          mvnBaseRepoPath = path;
        }
      }
    }
    return path;
  }

  /**
   * Resolves the version of {@code driverClass} that Maven placed on the test classpath and uploads
   * the corresponding jar from the local Maven repository to GCS.
   *
   * <p>Fails fast if the driver is not on the test classpath under {@code localPath} in a Maven
   * repository layout, or if the jar is not found in the local Maven repository.
   */
  private String uploadDriverJar(String driverClass, String localPath, String jarPrefix)
      throws IOException {
    String version = JdbcDriverClasspath.mavenArtifactVersion(driverClass, localPath);
    if (version == null) {
      throw new IllegalStateException(
          String.format(
              "Could not determine Maven artifact version for JDBC driver %s (expected under %s on"
                  + " the test classpath). Ensure the driver dependency is declared in pom.xml.",
              driverClass, localPath));
    }
    String jarName = String.join("-", jarPrefix, version) + JAR_SUFFIX;
    String expectedLocalPath = String.join("/", mvnBaseRepoPath(), localPath, version, jarName);
    File jar = new File(expectedLocalPath);
    if (!jar.isFile()) {
      throw new IOException(
          String.format(
              "JDBC driver jar %s not found in the local Maven repository.", expectedLocalPath));
    }
    gcsClient.uploadArtifact(GCS_PREFIX + jarName, jar.getAbsolutePath());
    return jarName;
  }

  private String getMvnBaseRepoPath() {
    // Try to get specified maven repo path from args
    if (System.getProperty("mavenRepository") != null) {
      String basePath = System.getProperty("mavenRepository");
      return basePath.endsWith("/") ? basePath.substring(0, basePath.length() - 1) : basePath;
    }

    // Default to Maven settings.localRepository
    String mavenCmd = "mvn help:evaluate -Dexpression=settings.localRepository -q -DforceStdout";
    try {
      Process exec = Runtime.getRuntime().exec(mavenCmd);
      IORedirectUtil.redirectLinesLog(exec.getErrorStream(), LOG);
      InputStream inStream = exec.getInputStream();

      if (exec.waitFor() != 0) {
        throw new RuntimeException("Error retrieving Maven repo path, check Maven logs.");
      }

      byte[] allBytes = inStream.readAllBytes();
      String basePath = new String(allBytes, StandardCharsets.UTF_8);

      // Remove color reset chars "\033[0m" sent to terminal output
      basePath =
          basePath.replace(new String(new byte[] {27, 91, 48, 109}, StandardCharsets.UTF_8), "");

      // We are getting the path to the local maven repository from the mvn command output.
      // The mvn command output can sometimes include unrelated JVM warnings mixed with the actual
      // output. The actual path is expected to be always the last line in the output.

      // For example, the output can look like this:
      // [0.005s][warning][perf,memops] Cannot use file /tmp/hsperfdata_runner/109499 ...
      // /home/runner/.m2/repository

      // In the above example, we want to extract the last line "/home/runner/.m2/repository".

      // Split by newline and take the last line.
      String[] lines = basePath.trim().split("\\r?\\n");
      basePath = lines[lines.length - 1].trim();

      inStream.close();

      return basePath;

    } catch (Exception e) {
      throw new IllegalArgumentException("Error retrieving Maven repo path", e);
    }
  }
}
