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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.testcontainers.containers.JdbcDatabaseContainer;

/** A {@link SharedDatabaseServer.Engine} that hands out the given (mocked) containers. */
final class FakeEngine implements SharedDatabaseServer.Engine {

  private final String name;
  private final Supplier<JdbcDatabaseContainer<?>> containers;

  FakeEngine(String name, Supplier<JdbcDatabaseContainer<?>> containers) {
    this.name = name;
    this.containers = containers;
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public JdbcDatabaseContainer<?> newContainer() {
    return containers.get();
  }

  @Override
  public int containerPort() {
    return 1234;
  }

  @Override
  public int maxDatabaseNameLength() {
    return 20;
  }

  @Override
  public String createDatabaseSql(String databaseName) {
    return "CREATE " + databaseName;
  }

  @Override
  public String dropDatabaseSql(String databaseName) {
    return "DROP " + databaseName;
  }

  @Override
  public Map<String, String> usageQueries() {
    Map<String, String> queries = new LinkedHashMap<>();
    queries.put("first", "SELECT first");
    queries.put("second", "SELECT second");
    return queries;
  }

  @Override
  public String currentConnectionsQuery() {
    return "SELECT current";
  }
}
