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

import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.common.base.Preconditions;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.util.ser.Serializers;

/** Factory for building TinkerPop Gremlin {@link Cluster} and {@link GraphTraversalSource}. */
public final class NeptuneGremlinClientFactory {

  private NeptuneGremlinClientFactory() {}

  /** Builds a configured TinkerPop {@link Cluster} for the given {@link NeptuneDataSource}. */
  public static Cluster buildCluster(NeptuneDataSource dataSource) {
    NeptuneConnectionConfig config = dataSource.connectionConfig();
    Preconditions.checkArgument(
        config.getHost() != null && !config.getHost().isBlank(),
        "Neptune host must be specified in connection config.");

    int port = config.getPort() > 0 ? config.getPort() : NeptuneConfigDefaults.DEFAULT_PORT;
    int maxPool =
        Math.max(NeptuneConfigDefaults.DEFAULT_MIN_CONNECTIONS, dataSource.maxConnections());

    Cluster.Builder builder =
        Cluster.build()
            .addContactPoint(config.getHost())
            .port(port)
            .enableSsl(config.isEnableSsl())
            .sslSkipCertValidation(config.isSslSkipCertValidation())
            .serializer(Serializers.GRAPHBINARY_V1)
            .minConnectionPoolSize(NeptuneConfigDefaults.DEFAULT_MIN_CONNECTIONS)
            .maxConnectionPoolSize(maxPool)
            .maxContentLength(NeptuneConfigDefaults.DEFAULT_MAX_CONTENT_LENGTH_BYTES);

    if (config.getTrustStorePath() != null && !config.getTrustStorePath().isBlank()) {
      builder.trustStore(config.getTrustStorePath());
      if (config.getTrustStorePassword() != null && !config.getTrustStorePassword().isBlank()) {
        builder.trustStorePassword(config.getTrustStorePassword());
      }
    }

    if (config.isUseIamAuth()) {
      Preconditions.checkArgument(
          config.getAwsRegion() != null && !config.getAwsRegion().isBlank(),
          "awsRegion must be specified when useIamAuth is enabled.");
      Preconditions.checkArgument(
          config.getAwsAccessKeyId() != null && !config.getAwsAccessKeyId().isBlank(),
          "awsAccessKeyId must be specified when useIamAuth is enabled.");
      Preconditions.checkArgument(
          config.getAwsSecretAccessKey() != null && !config.getAwsSecretAccessKey().isBlank(),
          "awsSecretAccessKey must be specified when useIamAuth is enabled.");

      final String host = config.getHost();
      final int finalPort = port;
      final String awsRegion = config.getAwsRegion();
      final String accessKeyId = config.getAwsAccessKeyId();
      final String secretAccessKey = config.getAwsSecretAccessKey();
      final String sessionToken = config.getAwsSessionToken();

      builder.handshakeInterceptor(
          request ->
              NeptuneSigV4Signer.signRequest(
                  request, host, finalPort, awsRegion, accessKeyId, secretAccessKey, sessionToken));
    }

    return builder.create();
  }

  /** Creates a remote {@link GraphTraversalSource} connected to {@code cluster}. */
  public static GraphTraversalSource createTraversalSource(Cluster cluster) {
    return AnonymousTraversalSource.traversal()
        .withRemote(DriverRemoteConnection.using(cluster, "g"));
  }
}
