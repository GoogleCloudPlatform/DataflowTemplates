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
package com.google.cloud.teleport.v2.templates.neptune;

import com.google.cloud.teleport.v2.source.neptune.NeptuneDataSource;
import com.google.cloud.teleport.v2.source.neptune.NeptuneGremlinClientFactory;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;
import org.apache.beam.it.common.ResourceManager;
import org.apache.beam.it.common.TestProperties;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.util.ser.Serializers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link ResourceManager} for Amazon Neptune Property Graph integration tests.
 *
 * <p>Because Amazon Neptune does not provide an official local Docker container, this manager
 * defaults to starting an embedded Apache TinkerPop {@link GremlinServer} backed by {@code
 * TinkerGraph} (configured with {@code ANY} vertex/edge ID managers and GraphBinary v1 over the
 * real Gremlin WebSocket protocol). It also supports pointing at a static external Neptune endpoint
 * when live AWS Neptune access is configured.
 */
public class NeptuneResourceManager implements ResourceManager {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneResourceManager.class);

  private final String graphName;
  private final String advertisedHost;
  private final String clientConnectHost;
  private final int port;
  private final boolean enableSsl;
  private final boolean sslSkipCertValidation;
  private final boolean useIamAuth;
  private final String awsRegion;
  private final String awsAccessKeyId;
  private final String awsSecretAccessKey;
  private final String awsSessionToken;
  private final int fetchSize;
  private final int maxConnections;
  private final List<String> vertexLabels;
  private final List<String> edgeLabels;
  private final boolean embedded;

  private GremlinServer gremlinServer;
  private Path propertiesFile;

  private NeptuneResourceManager(Builder builder) {
    this.graphName = builder.graphName;
    this.enableSsl = builder.enableSsl;
    this.sslSkipCertValidation = builder.sslSkipCertValidation;
    this.useIamAuth = builder.useIamAuth;
    this.awsRegion = builder.awsRegion;
    this.awsAccessKeyId = builder.awsAccessKeyId;
    this.awsSecretAccessKey = builder.awsSecretAccessKey;
    this.awsSessionToken = builder.awsSessionToken;
    this.fetchSize = builder.fetchSize;
    this.maxConnections = builder.maxConnections;
    this.vertexLabels = new ArrayList<>(builder.vertexLabels);
    this.edgeLabels = new ArrayList<>(builder.edgeLabels);
    this.embedded = !builder.useStaticEndpoint;

    if (this.embedded) {
      this.port = builder.port > 0 ? builder.port : findFreePort();
      this.clientConnectHost = "127.0.0.1";
      this.advertisedHost = resolveAdvertisedHost(builder.host);
      startEmbeddedGremlinServer();
    } else {
      this.port = builder.port > 0 ? builder.port : NeptuneConnectionConfig.DEFAULT_PORT;
      this.advertisedHost = builder.host;
      this.clientConnectHost = builder.host;
    }
  }

  public static Builder builder(String testId) {
    return new Builder(testId);
  }

  private static String resolveAdvertisedHost(String explicitHost) {
    if (explicitHost != null && !explicitHost.isBlank()) {
      return explicitHost;
    }
    if (System.getProperty("directRunnerTest") != null) {
      return "127.0.0.1";
    }
    String hostIp = TestProperties.hostIp();
    return (hostIp != null && !hostIp.isBlank()) ? hostIp : "127.0.0.1";
  }

  private static int findFreePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException("Failed to allocate free port for GremlinServer", e);
    }
  }

  private void startEmbeddedGremlinServer() {
    try {
      this.propertiesFile = Files.createTempFile("neptune-tinkergraph-", ".properties");
      Properties props = new Properties();
      props.setProperty(
          "gremlin.graph", "org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph");
      props.setProperty("gremlin.tinkergraph.vertexIdManager", "ANY");
      props.setProperty("gremlin.tinkergraph.edgeIdManager", "ANY");
      try (FileOutputStream fos = new FileOutputStream(this.propertiesFile.toFile())) {
        props.store(fos, "Embedded TinkerGraph config for NeptuneResourceManager");
      }

      Settings settings = new Settings();
      settings.host = "0.0.0.0";
      settings.port = this.port;
      settings.graphs = new HashMap<>();
      settings.graphs.put("graph", this.propertiesFile.toAbsolutePath().toString());

      Settings.SerializerSettings graphBinary = new Settings.SerializerSettings();
      graphBinary.className = Serializers.GRAPHBINARY_V1.simpleInstance().getClass().getName();
      graphBinary.config = Map.of("serializeResultToString", false);
      settings.serializers = List.of(graphBinary);

      this.gremlinServer = new GremlinServer(settings);
      this.gremlinServer.start().join();
      this.gremlinServer
          .getServerGremlinExecutor()
          .getGraphManager()
          .putTraversalSource(
              "g",
              this.gremlinServer
                  .getServerGremlinExecutor()
                  .getGraphManager()
                  .getGraph("graph")
                  .traversal());

      LOG.info(
          "Started embedded TinkerPop GremlinServer for graph '{}' on 0.0.0.0:{} (advertised host: {})",
          this.graphName,
          this.port,
          this.advertisedHost);
    } catch (Exception e) {
      cleanupAll();
      throw new RuntimeException("Failed to start embedded TinkerPop GremlinServer", e);
    }
  }

  public String getHost() {
    return advertisedHost;
  }

  public int getPort() {
    return port;
  }

  public String getGraphName() {
    return graphName;
  }

  public boolean isEnableSsl() {
    return enableSsl;
  }

  /** Builds a {@link NeptuneConnectionConfig} targeting this resource manager's advertised host. */
  public NeptuneConnectionConfig toConnectionConfig() {
    return buildConnectionConfig(this.advertisedHost);
  }

  private NeptuneConnectionConfig buildConnectionConfig(String targetHost) {
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    config.setHost(targetHost);
    config.setPort(this.port);
    config.setEnableSsl(this.enableSsl);
    config.setSslSkipCertValidation(this.sslSkipCertValidation);
    config.setUseIamAuth(this.useIamAuth);
    config.setAwsRegion(this.awsRegion);
    config.setAwsAccessKeyId(this.awsAccessKeyId);
    config.setAwsSecretAccessKey(this.awsSecretAccessKey);
    config.setAwsSessionToken(this.awsSessionToken);
    config.setGraphName(this.graphName);
    config.setFetchSize(this.fetchSize);
    config.setMaxConnections(this.maxConnections);
    config.setVertexLabels(this.vertexLabels);
    config.setEdgeLabels(this.edgeLabels);
    return config;
  }

  /**
   * Opens a real Gremlin driver traversal session against the managed endpoint, runs {@code
   * action}, and closes the session cleanly.
   */
  public void executeTraversal(Consumer<GraphTraversalSource> action) {
    NeptuneConnectionConfig clientConfig = buildConnectionConfig(this.clientConnectHost);
    NeptuneDataSource ds =
        NeptuneDataSource.fromConfig(clientConfig, 1, this.fetchSize, this.maxConnections);
    Cluster cluster = NeptuneGremlinClientFactory.buildCluster(ds);
    try (GraphTraversalSource g = NeptuneGremlinClientFactory.createTraversalSource(cluster)) {
      action.accept(g);
    } catch (Exception e) {
      throw new RuntimeException("Failed executing Gremlin traversal against Neptune endpoint", e);
    } finally {
      cluster.close();
    }
  }

  @Override
  public synchronized void cleanupAll() {
    if (gremlinServer != null) {
      try {
        LOG.info("Stopping embedded TinkerPop GremlinServer on port {}", port);
        gremlinServer.stop().join();
      } catch (Exception e) {
        LOG.warn("Error stopping embedded GremlinServer", e);
      } finally {
        gremlinServer = null;
      }
    }
    if (propertiesFile != null) {
      try {
        Files.deleteIfExists(propertiesFile);
      } catch (IOException e) {
        LOG.warn("Failed to delete temporary TinkerGraph properties file {}", propertiesFile, e);
      } finally {
        propertiesFile = null;
      }
    }
  }

  /** Builder for {@link NeptuneResourceManager}. */
  public static final class Builder {

    private String graphName;
    private String host = "";
    private int port = 0;
    private boolean enableSsl = false;
    private boolean sslSkipCertValidation = false;
    private boolean useIamAuth = false;
    private String awsRegion = "";
    private String awsAccessKeyId = "";
    private String awsSecretAccessKey = "";
    private String awsSessionToken = "";
    private int fetchSize = 100;
    private int maxConnections = 4;
    private List<String> vertexLabels = new ArrayList<>();
    private List<String> edgeLabels = new ArrayList<>();
    private boolean useStaticEndpoint = false;

    private Builder(String testId) {
      this.graphName = (testId == null || testId.isBlank()) ? "neptune_it" : testId;
    }

    public Builder setGraphName(String graphName) {
      this.graphName = graphName;
      return this;
    }

    public Builder setHost(String host) {
      this.host = host;
      return this;
    }

    public Builder setPort(int port) {
      this.port = port;
      return this;
    }

    public Builder useStaticEndpoint(String host, int port) {
      this.useStaticEndpoint = true;
      this.host = host;
      this.port = port;
      return this;
    }

    public Builder setEnableSsl(boolean enableSsl) {
      this.enableSsl = enableSsl;
      return this;
    }

    public Builder setSslSkipCertValidation(boolean sslSkipCertValidation) {
      this.sslSkipCertValidation = sslSkipCertValidation;
      return this;
    }

    public Builder setUseIamAuth(boolean useIamAuth) {
      this.useIamAuth = useIamAuth;
      return this;
    }

    public Builder setAwsRegion(String awsRegion) {
      this.awsRegion = awsRegion;
      return this;
    }

    public Builder setAwsCredentials(String accessKeyId, String secretAccessKey, String token) {
      this.awsAccessKeyId = accessKeyId;
      this.awsSecretAccessKey = secretAccessKey;
      this.awsSessionToken = token == null ? "" : token;
      return this;
    }

    public Builder setFetchSize(int fetchSize) {
      this.fetchSize = fetchSize;
      return this;
    }

    public Builder setMaxConnections(int maxConnections) {
      this.maxConnections = maxConnections;
      return this;
    }

    public Builder setVertexLabels(List<String> vertexLabels) {
      this.vertexLabels = new ArrayList<>(vertexLabels);
      return this;
    }

    public Builder setEdgeLabels(List<String> edgeLabels) {
      this.edgeLabels = new ArrayList<>(edgeLabels);
      return this;
    }

    public NeptuneResourceManager build() {
      return new NeptuneResourceManager(this);
    }
  }
}
