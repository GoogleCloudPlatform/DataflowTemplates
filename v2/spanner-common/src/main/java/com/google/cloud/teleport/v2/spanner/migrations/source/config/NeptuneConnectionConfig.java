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
 * Represents the connection and schema mapping configuration for an Amazon Neptune Property Graph
 * source.
 */
public class NeptuneConnectionConfig implements SourceConnectionConfig, Serializable {

  private static final long serialVersionUID = 1L;

  public static final int DEFAULT_PORT = 8182;
  public static final int DEFAULT_FETCH_SIZE = 1000;
  public static final int DEFAULT_MAX_CONNECTIONS = 8;
  public static final String DEFAULT_PROTOCOL = "gremlin";
  public static final String DEFAULT_GRAPH_NAME = "neptune";
  public static final String DEFAULT_ID_COLUMN = "id";
  public static final String DEFAULT_FROM_ID_COLUMN = "from_id";
  public static final String DEFAULT_TO_ID_COLUMN = "to_id";
  public static final String DEFAULT_LABEL_COLUMN = "label";
  public static final String DEFAULT_OVERFLOW_PROPERTIES_COLUMN = "properties";

  private String host = "";
  private int port = DEFAULT_PORT;
  private boolean enableSsl = true;
  private boolean sslSkipCertValidation = false;
  private String trustStorePath = "";
  private String trustStorePassword = "";

  // AWS IAM SigV4 authentication settings
  private boolean useIamAuth = false;
  private String awsRegion = "";
  private String awsAccessKeyId = "";
  private String awsSecretAccessKey = "";
  private String awsSessionToken = "";
  private String secretManagerUri = "";

  // Client & read settings
  private String protocol = DEFAULT_PROTOCOL;
  private String graphName = DEFAULT_GRAPH_NAME;
  private int fetchSize = DEFAULT_FETCH_SIZE;
  private int maxConnections = DEFAULT_MAX_CONNECTIONS;

  // Hybrid Graph-to-Table schema projection settings
  private String idColumnName = DEFAULT_ID_COLUMN;
  private String fromIdColumnName = DEFAULT_FROM_ID_COLUMN;
  private String toIdColumnName = DEFAULT_TO_ID_COLUMN;
  private String labelColumnName = DEFAULT_LABEL_COLUMN;
  private String overflowPropertiesColumnName = DEFAULT_OVERFLOW_PROPERTIES_COLUMN;
  private List<String> vertexLabels = new ArrayList<>();
  private List<String> edgeLabels = new ArrayList<>();

  public String getHost() {
    return host;
  }

  public void setHost(String host) {
    this.host = host;
  }

  public int getPort() {
    return port;
  }

  public void setPort(int port) {
    this.port = port;
  }

  public boolean isEnableSsl() {
    return enableSsl;
  }

  public void setEnableSsl(boolean enableSsl) {
    this.enableSsl = enableSsl;
  }

  public boolean isSslSkipCertValidation() {
    return sslSkipCertValidation;
  }

  public void setSslSkipCertValidation(boolean sslSkipCertValidation) {
    this.sslSkipCertValidation = sslSkipCertValidation;
  }

  public String getTrustStorePath() {
    return trustStorePath;
  }

  public void setTrustStorePath(String trustStorePath) {
    this.trustStorePath = trustStorePath;
  }

  public String getTrustStorePassword() {
    return trustStorePassword;
  }

  public void setTrustStorePassword(String trustStorePassword) {
    this.trustStorePassword = trustStorePassword;
  }

  public boolean isUseIamAuth() {
    return useIamAuth;
  }

  public void setUseIamAuth(boolean useIamAuth) {
    this.useIamAuth = useIamAuth;
  }

  public String getAwsRegion() {
    return awsRegion;
  }

  public void setAwsRegion(String awsRegion) {
    this.awsRegion = awsRegion;
  }

  public String getAwsAccessKeyId() {
    return awsAccessKeyId;
  }

  public void setAwsAccessKeyId(String awsAccessKeyId) {
    this.awsAccessKeyId = awsAccessKeyId;
  }

  public String getAwsSecretAccessKey() {
    return awsSecretAccessKey;
  }

  public void setAwsSecretAccessKey(String awsSecretAccessKey) {
    this.awsSecretAccessKey = awsSecretAccessKey;
  }

  public String getAwsSessionToken() {
    return awsSessionToken;
  }

  public void setAwsSessionToken(String awsSessionToken) {
    this.awsSessionToken = awsSessionToken;
  }

  public String getSecretManagerUri() {
    return secretManagerUri;
  }

  public void setSecretManagerUri(String secretManagerUri) {
    this.secretManagerUri = secretManagerUri;
  }

  public String getProtocol() {
    return protocol;
  }

  public void setProtocol(String protocol) {
    this.protocol = protocol;
  }

  public String getGraphName() {
    return graphName;
  }

  public void setGraphName(String graphName) {
    this.graphName = graphName;
  }

  public int getFetchSize() {
    return fetchSize;
  }

  public void setFetchSize(int fetchSize) {
    this.fetchSize = fetchSize;
  }

  public int getMaxConnections() {
    return maxConnections;
  }

  public void setMaxConnections(int maxConnections) {
    this.maxConnections = maxConnections;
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
