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
import java.net.URL;
import java.security.CodeSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Looks up which version of a JDBC driver Maven resolved onto the classpath. Kept separate from
 * {@link JDBCBaseIT} so it can be used (and unit tested) without the GCP test configuration that
 * {@link TemplateTestBase} requires at class initialization.
 */
final class JdbcDriverClasspath {

  private static final Logger LOG = LoggerFactory.getLogger(JdbcDriverClasspath.class);

  private JdbcDriverClasspath() {}

  /**
   * Returns the version of the Maven artifact that provides {@code driverClass} on the classpath,
   * i.e. the {@code <version>} in {@code .../<localPath>/<version>/<jar>}, or {@code null} if the
   * driver is not on the classpath or not loaded from a jar in a Maven repository layout.
   *
   * @param driverClass fully-qualified JDBC driver class name
   * @param localPath the artifact's path under the Maven repository, e.g. {@code
   *     com/oracle/database/jdbc/ojdbc8}
   */
  static String mavenArtifactVersion(String driverClass, String localPath) {
    try {
      Class<?> clazz =
          Class.forName(driverClass, false, JdbcDriverClasspath.class.getClassLoader());
      CodeSource codeSource = clazz.getProtectionDomain().getCodeSource();
      if (codeSource == null) {
        return null;
      }
      URL location = codeSource.getLocation();
      if (location == null || !"file".equals(location.getProtocol())) {
        return null;
      }
      String path = new File(location.toURI()).getPath().replace(File.separatorChar, '/');
      String marker = "/" + localPath + "/";
      int start = path.lastIndexOf(marker);
      if (start < 0) {
        return null;
      }
      start += marker.length();
      int end = path.indexOf('/', start);
      return end < 0 ? null : path.substring(start, end);
    } catch (Exception | LinkageError e) {
      LOG.debug("Could not locate {} on the classpath", driverClass, e);
      return null;
    }
  }
}
