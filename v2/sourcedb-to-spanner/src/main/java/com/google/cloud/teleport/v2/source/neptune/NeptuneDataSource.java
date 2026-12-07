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
package com.google.cloud.teleport.v2.source.neptune;

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import javax.annotation.Nullable;

/** Serializable data source descriptor for a {@code neptune-export} CSV dataset. */
@AutoValue
public abstract class NeptuneDataSource implements Serializable {

  public abstract NeptuneConnectionConfig connectionConfig();

  public abstract String nodesGlob();

  public abstract String edgesGlob();

  @Nullable
  public abstract String configJsonPath();

  public static NeptuneDataSource fromConfig(NeptuneConnectionConfig config) {
    Preconditions.checkNotNull(config, "NeptuneConnectionConfig must not be null");
    String baseDir = trimTrailingSlash(config.getExportDirectory());

    String nodesGlob =
        !isBlank(config.getNodesPath())
            ? config.getNodesPath().trim()
            : buildSubdirGlob(
                baseDir,
                isBlank(config.getNodesSubdir())
                    ? NeptuneConfigDefaults.DEFAULT_NODES_SUBDIR
                    : config.getNodesSubdir().trim());
    String edgesGlob =
        !isBlank(config.getEdgesPath())
            ? config.getEdgesPath().trim()
            : buildSubdirGlob(
                baseDir,
                isBlank(config.getEdgesSubdir())
                    ? NeptuneConfigDefaults.DEFAULT_EDGES_SUBDIR
                    : config.getEdgesSubdir().trim());

    Preconditions.checkArgument(
        !isBlank(nodesGlob) || !isBlank(edgesGlob),
        "Neptune config must specify exportDirectory (or nodesPath / edgesPath).");

    String configFileName =
        isBlank(config.getConfigFileName())
            ? NeptuneConfigDefaults.DEFAULT_CONFIG_FILE_NAME
            : config.getConfigFileName().trim();
    String configJsonPath = isBlank(baseDir) ? null : baseDir + "/" + configFileName;

    return new AutoValue_NeptuneDataSource(config, nodesGlob, edgesGlob, configJsonPath);
  }

  private static String buildSubdirGlob(String baseDir, String subdir) {
    if (isBlank(baseDir)) {
      return "";
    }
    return baseDir + "/" + trimTrailingSlash(subdir) + "/" + NeptuneConfigDefaults.CSV_GLOB_SUFFIX;
  }

  private static String trimTrailingSlash(@Nullable String path) {
    if (path == null) {
      return "";
    }
    String trimmed = path.trim();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed;
  }

  private static boolean isBlank(@Nullable String s) {
    return s == null || s.trim().isEmpty();
  }
}
