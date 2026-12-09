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
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.CodeSource;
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
  private static final String MYSQL_LOCAL_PATH = "mysql/mysql-connector-java";
  private static final String POSTGRES_LOCAL_PATH = "org/postgresql/postgresql";
  private static final String ORACLE_LOCAL_PATH = "com/oracle/database/jdbc/ojdbc8";
  private static final String MSSQL_LOCAL_PATH = "com/microsoft/sqlserver/mssql-jdbc";

  // The name of the JDBC driver jars sans the .jar suffix
  private static final String MYSQL_JAR_PREFIX = "mysql-connector-java";
  private static final String POSTGRES_JAR_PREFIX = "postgresql";
  private static final String ORACLE_JAR_PREFIX = "ojdbc8";
  private static final String MSSQL_JAR_PREFIX = "mssql-jdbc";

  // The versions of each of the JDBC drivers to use.
  // NOTE: These versions must correspond to the versions declared in the root `pom.xml` file
  // (`mysql-connector-java.version`, `postgresql.version`, `ojdbc8.version`,
  // `mssql-jdbc.version`). If they drift apart, the jar is located on the test classpath instead
  // (see uploadDriverJar), so tests keep working on machines whose local Maven repository only
  // contains the versions currently declared in the pom.
  private static final String MYSQL_VERSION = "8.0.30";
  private static final String POSTGRES_VERSION = "42.6.1";
  private static final String ORACLE_VERSION = "23.26.1.0.0";
  private static final String MSSQL_VERSION = "13.6.2.jre11";

  // Name of the jar uploaded to GCS for each driver class. Jars are uploaded lazily, the first time
  // a test asks for the corresponding *DriverGCSPath(), so tests only upload the drivers they use.
  private final Map<String, String> uploadedJarNames = new HashMap<>();

  // The local Maven repository path. It does not change between tests, and resolving it may spawn
  // `mvn help:evaluate`, so it is computed once and cached.
  private static volatile String mvnBaseRepoPath;

  protected String mySqlDriverGCSPath() {
    return driverGCSPath(MYSQL_DRIVER, mySqlDriverLocalPath(mvnBaseRepoPath()));
  }

  protected String postgresDriverGCSPath() {
    return driverGCSPath(POSTGRES_DRIVER, postgresDriverLocalPath(mvnBaseRepoPath()));
  }

  protected String oracleDriverGCSPath() {
    return driverGCSPath(ORACLE_DRIVER, oracleDriverLocalPath(mvnBaseRepoPath()));
  }

  protected String msSqlDriverGCSPath() {
    return driverGCSPath(MSSQL_DRIVER, msSqlDriverLocalPath(mvnBaseRepoPath()));
  }

  /**
   * Returns the GCS path of the jar for {@code driverClass}, uploading it first if this test has
   * not uploaded it yet.
   */
  private synchronized String driverGCSPath(String driverClass, String expectedLocalPath) {
    String jarName = uploadedJarNames.get(driverClass);
    if (jarName == null) {
      try {
        jarName = uploadDriverJar(driverClass, expectedLocalPath);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to upload JDBC driver jar for " + driverClass, e);
      }
      uploadedJarNames.put(driverClass, jarName);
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
   * Uploads the jar for {@code driverClass} to GCS and returns the uploaded jar's file name. Uses
   * {@code expectedLocalPath} (the jar for the version declared in this class) if it exists,
   * otherwise falls back to the jar that provides the driver class on the test classpath, i.e. the
   * version Maven actually resolved from the pom.
   */
  private String uploadDriverJar(String driverClass, String expectedLocalPath) throws IOException {
    File jar = new File(expectedLocalPath);
    if (!jar.isFile()) {
      File classpathJar = findJarOnClasspath(driverClass);
      if (classpathJar == null) {
        throw new IOException(
            String.format(
                "JDBC driver jar %s not found and %s is not on the test classpath. Make sure the"
                    + " driver versions in JDBCBaseIT match the versions declared in pom.xml.",
                expectedLocalPath, driverClass));
      }
      LOG.warn(
          "JDBC driver jar {} not found; using {} from the test classpath instead. Update the"
              + " driver versions in JDBCBaseIT to match pom.xml.",
          expectedLocalPath,
          classpathJar);
      jar = classpathJar;
    }
    gcsClient.uploadArtifact(GCS_PREFIX + jar.getName(), jar.getAbsolutePath());
    return jar.getName();
  }

  private static File findJarOnClasspath(String driverClass) {
    try {
      Class<?> clazz = Class.forName(driverClass, false, JDBCBaseIT.class.getClassLoader());
      CodeSource codeSource = clazz.getProtectionDomain().getCodeSource();
      if (codeSource == null) {
        return null;
      }
      URL location = codeSource.getLocation();
      if (location == null || !"file".equals(location.getProtocol())) {
        return null;
      }
      File file = new File(location.toURI());
      return file.isFile() && file.getName().endsWith(JAR_SUFFIX) ? file : null;
    } catch (Exception | LinkageError e) {
      LOG.debug("Could not locate {} on the classpath", driverClass, e);
      return null;
    }
  }

  private static String mySqlDriverLocalJar() {
    return String.join("-", MYSQL_JAR_PREFIX, MYSQL_VERSION) + JAR_SUFFIX;
  }

  private static String postgresDriverLocalJar() {
    return String.join("-", POSTGRES_JAR_PREFIX, POSTGRES_VERSION) + JAR_SUFFIX;
  }

  private static String oracleDriverLocalJar() {
    return String.join("-", ORACLE_JAR_PREFIX, ORACLE_VERSION) + JAR_SUFFIX;
  }

  private static String msSqlDriverLocalJar() {
    return String.join("-", MSSQL_JAR_PREFIX, MSSQL_VERSION) + JAR_SUFFIX;
  }

  private static String mySqlDriverLocalPath(String basePath) {
    return String.join("/", basePath, MYSQL_LOCAL_PATH, MYSQL_VERSION, mySqlDriverLocalJar());
  }

  private static String postgresDriverLocalPath(String basePath) {
    return String.join(
        "/", basePath, POSTGRES_LOCAL_PATH, POSTGRES_VERSION, postgresDriverLocalJar());
  }

  private static String oracleDriverLocalPath(String basePath) {
    return String.join("/", basePath, ORACLE_LOCAL_PATH, ORACLE_VERSION, oracleDriverLocalJar());
  }

  private static String msSqlDriverLocalPath(String basePath) {
    return String.join("/", basePath, MSSQL_LOCAL_PATH, MSSQL_VERSION, msSqlDriverLocalJar());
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
