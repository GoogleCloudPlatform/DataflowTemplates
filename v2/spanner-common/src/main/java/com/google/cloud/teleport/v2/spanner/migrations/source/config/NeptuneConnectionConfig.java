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
package com.google.cloud.teleport.v2.spanner.migrations.source.config;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Represents the configuration for migrating an Amazon Neptune Property Graph from {@code
 * neptune-export} CSV files stored in Cloud Storage (or local filesystem for testing).
 */
public class NeptuneConnectionConfig implements SourceConnectionConfig, Serializable {

  private static final long serialVersionUID = 1L;

  public static final String DEFAULT_GRAPH_NAME = "neptune";
  public static final String DEFAULT_NODES_SUBDIR = "nodes";
  public static final String DEFAULT_EDGES_SUBDIR = "edges";
  public static final String DEFAULT_CONFIG_FILE_NAME = "config.json";
  public static final String DEFAULT_ID_COLUMN = "id";
  public static final String DEFAULT_FROM_ID_COLUMN = "from_id";
  public static final String DEFAULT_TO_ID_COLUMN = "to_id";
  public static final String DEFAULT_LABEL_COLUMN = "label";
  public static final String DEFAULT_OVERFLOW_PROPERTIES_COLUMN = "properties";

  /**
   * Root directory of the {@code neptune-export} output (e.g., {@code gs://bucket/export/runId}).
   */
  private String exportDirectory = "";

  /**
   * Optional explicit file pattern for node CSVs (overrides {@code <exportDirectory>/nodes/*.csv}).
   */
  private String nodesPath = "";

  /**
   * Optional explicit file pattern for edge CSVs (overrides {@code <exportDirectory>/edges/*.csv}).
   */
  private String edgesPath = "";

  private String nodesSubdir = DEFAULT_NODES_SUBDIR;
  private String edgesSubdir = DEFAULT_EDGES_SUBDIR;
  private String configFileName = DEFAULT_CONFIG_FILE_NAME;
  private String graphName = DEFAULT_GRAPH_NAME;

  // Hybrid Graph-to-Table schema projection settings
  private String idColumnName = DEFAULT_ID_COLUMN;
  private String fromIdColumnName = DEFAULT_FROM_ID_COLUMN;
  private String toIdColumnName = DEFAULT_TO_ID_COLUMN;
  private String labelColumnName = DEFAULT_LABEL_COLUMN;
  private String overflowPropertiesColumnName = DEFAULT_OVERFLOW_PROPERTIES_COLUMN;
  private String schemalessNodeTableName = "";
  private String schemalessEdgeTableName = "";
  private Boolean lowercaseLabels;
  private Boolean lowercaseOverflowPropertyKeys;
  private List<String> vertexLabels = new ArrayList<>();
  private List<String> edgeLabels = new ArrayList<>();

  public String getExportDirectory() {
    return exportDirectory;
  }

  public void setExportDirectory(String exportDirectory) {
    this.exportDirectory = exportDirectory;
  }

  public String getNodesPath() {
    return nodesPath;
  }

  public void setNodesPath(String nodesPath) {
    this.nodesPath = nodesPath;
  }

  public String getEdgesPath() {
    return edgesPath;
  }

  public void setEdgesPath(String edgesPath) {
    this.edgesPath = edgesPath;
  }

  public String getNodesSubdir() {
    return nodesSubdir;
  }

  public void setNodesSubdir(String nodesSubdir) {
    this.nodesSubdir = nodesSubdir;
  }

  public String getEdgesSubdir() {
    return edgesSubdir;
  }

  public void setEdgesSubdir(String edgesSubdir) {
    this.edgesSubdir = edgesSubdir;
  }

  public String getConfigFileName() {
    return configFileName;
  }

  public void setConfigFileName(String configFileName) {
    this.configFileName = configFileName;
  }

  public String getGraphName() {
    return graphName;
  }

  public void setGraphName(String graphName) {
    this.graphName = graphName;
  }

  public String getIdColumnName() {
    return idColumnName;
  }

  public void setIdColumnName(String idColumnName) {
    this.idColumnName = idColumnName;
  }

  public String getFromIdColumnName() {
    return fromIdColumnName;
  }

  public void setFromIdColumnName(String fromIdColumnName) {
    this.fromIdColumnName = fromIdColumnName;
  }

  public String getToIdColumnName() {
    return toIdColumnName;
  }

  public void setToIdColumnName(String toIdColumnName) {
    this.toIdColumnName = toIdColumnName;
  }

  public String getLabelColumnName() {
    return labelColumnName;
  }

  public void setLabelColumnName(String labelColumnName) {
    this.labelColumnName = labelColumnName;
  }

  public String getOverflowPropertiesColumnName() {
    return overflowPropertiesColumnName;
  }

  public void setOverflowPropertiesColumnName(String overflowPropertiesColumnName) {
    this.overflowPropertiesColumnName = overflowPropertiesColumnName;
  }

  public String getSchemalessNodeTableName() {
    return schemalessNodeTableName;
  }

  public void setSchemalessNodeTableName(String schemalessNodeTableName) {
    this.schemalessNodeTableName = schemalessNodeTableName == null ? "" : schemalessNodeTableName;
  }

  public String getSchemalessEdgeTableName() {
    return schemalessEdgeTableName;
  }

  public void setSchemalessEdgeTableName(String schemalessEdgeTableName) {
    this.schemalessEdgeTableName = schemalessEdgeTableName == null ? "" : schemalessEdgeTableName;
  }

  public Boolean getLowercaseLabels() {
    return lowercaseLabels;
  }

  public void setLowercaseLabels(Boolean lowercaseLabels) {
    this.lowercaseLabels = lowercaseLabels;
  }

  public Boolean getLowercaseOverflowPropertyKeys() {
    return lowercaseOverflowPropertyKeys;
  }

  public void setLowercaseOverflowPropertyKeys(Boolean lowercaseOverflowPropertyKeys) {
    this.lowercaseOverflowPropertyKeys = lowercaseOverflowPropertyKeys;
  }

  public List<String> getVertexLabels() {
    return vertexLabels;
  }

  public void setVertexLabels(List<String> vertexLabels) {
    this.vertexLabels = vertexLabels == null ? new ArrayList<>() : new ArrayList<>(vertexLabels);
  }

  public List<String> getEdgeLabels() {
    return edgeLabels;
  }

  public void setEdgeLabels(List<String> edgeLabels) {
    this.edgeLabels = edgeLabels == null ? new ArrayList<>() : new ArrayList<>(edgeLabels);
  }
}
