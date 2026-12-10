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
package com.google.cloud.teleport.templates.yaml;

import org.apache.beam.it.jdbc.AbstractJDBCResourceManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** PostgreSQL test container manager backed by {@code pgvector/pgvector}. */
final class PgVectorResourceManager extends AbstractJDBCResourceManager<PostgreSQLContainer<?>> {

  private static final String DEFAULT_IMAGE_NAME = "pgvector/pgvector";
  private static final String DEFAULT_IMAGE_TAG = "pg16";

  private PgVectorResourceManager(PostgreSQLContainer<?> container, Builder builder) {
    super(container, builder);
  }

  static Builder builder(String testId) {
    return new Builder(testId);
  }

  @Override
  protected int getJDBCPort() {
    return PostgreSQLContainer.POSTGRESQL_PORT;
  }

  @Override
  public String getJDBCPrefix() {
    return "postgresql";
  }

  @Override
  public synchronized String getDockerImageName() {
    return "postgresql";
  }

  static final class Builder extends AbstractJDBCResourceManager.Builder<PostgreSQLContainer<?>> {

    private Builder(String testId) {
      super(testId, DEFAULT_IMAGE_NAME, DEFAULT_IMAGE_TAG);
    }

    @Override
    public PgVectorResourceManager build() {
      PostgreSQLContainer<?> container =
          new PostgreSQLContainer<>(
              DockerImageName.parse(containerImageName)
                  .withTag(containerImageTag)
                  .asCompatibleSubstituteFor("postgres"));
      container.setCommand("postgres", "-c", "fsync=off", "-c", "max_connections=1000");
      return new PgVectorResourceManager(container, this);
    }
  }
}
