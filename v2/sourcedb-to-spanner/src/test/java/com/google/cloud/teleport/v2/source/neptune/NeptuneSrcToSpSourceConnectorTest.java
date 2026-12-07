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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapping;
import com.google.cloud.teleport.v2.source.neptune.NeptunePartitionSplitter.NeptunePartition;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.AstraConnectionConfig;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link NeptuneSrcToSpSourceConnector}, SigV4 signing, and partitioning. */
@RunWith(JUnit4.class)
public class NeptuneSrcToSpSourceConnectorTest {

  @Test
  public void testConnectorMetadataAndTypeMappingCoverage() {
    NeptuneSrcToSpSourceConnector connector = new NeptuneSrcToSpSourceConnector();
    assertThat(connector.getSourceType()).isEqualTo(Constants.NEPTUNE_SOURCE_TYPE);
    assertThat(connector.getDlqSourceType()).isEqualTo(Constants.MYSQL_SOURCE_TYPE);

    ImmutableMap<String, UnifiedTypeMapping> mapping = connector.getTypeMapping();
    List<String> expectedPropertyGraphTypes =
        List.of(
            "BYTE",
            "SHORT",
            "INT",
            "INTEGER",
            "LONG",
            "UNSIGNEDBYTE",
            "UNSIGNEDSHORT",
            "UNSIGNEDINT",
            "UNSIGNEDLONG",
            "FLOAT",
            "DOUBLE",
            "BIGINTEGER",
            "BIGDECIMAL",
            "BOOL",
            "BOOLEAN",
            "STRING",
            "CHAR",
            "BYTEBUFFER",
            "DATE",
            "DATETIME",
            "LOCALDATE",
            "LOCALDATETIME",
            "TIME",
            "LOCALTIME",
            "DURATION",
            "BOOL[]",
            "BOOLEAN[]",
            "BYTE[]",
            "SHORT[]",
            "INT[]",
            "LONG[]",
            "FLOAT[]",
            "DOUBLE[]",
            "STRING[]",
            "DATE[]",
            "DATETIME[]",
            "VECTOR",
            "LIST",
            "SET",
            "MAP",
            "POINT",
            "INETADDRESS",
            "UUID",
            "~ID",
            "~LABEL",
            "~FROM",
            "~TO",
            "ANY");
    for (String typeName : expectedPropertyGraphTypes) {
      assertThat(mapping).containsKey(typeName);
    }
  }

  @Test
  public void testIoWrapperFactoryRejectsWrongConfigType() {
    Ddl ddl = Ddl.builder().build();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            NeptuneIOWrapperFactory.fromConfig(
                new AstraConnectionConfig(), 1, 100, 4, ddl, new IdentityMapper(ddl)));
  }

  @Test
  public void testIoWrapperFactoryAppliesOverrides() {
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    config.setHost("localhost");
    config.setPort(8182);
    config.setFetchSize(500);
    config.setMaxConnections(4);
    Ddl ddl = Ddl.builder().build();

    NeptuneIOWrapperFactory factory =
        NeptuneIOWrapperFactory.fromConfig(config, 4, 250, 12, ddl, new IdentityMapper(ddl));

    assertThat(factory.neptuneDataSource().numPartitions()).isEqualTo(4);
    assertThat(factory.neptuneDataSource().fetchSize()).isEqualTo(250);
    assertThat(factory.neptuneDataSource().maxConnections()).isEqualTo(12);
  }

  @Test
  public void testPartitionSplitter_singleAndMultiPartitions() {
    ImmutableList<NeptunePartition> single = NeptunePartitionSplitter.split(1);
    assertThat(single).hasSize(1);
    assertThat(single.get(0).startIdInclusive()).isNull();
    assertThat(single.get(0).endIdExclusive()).isNull();

    ImmutableList<NeptunePartition> multi = NeptunePartitionSplitter.split(4);
    assertThat(multi).hasSize(4);
    assertThat(multi.get(0).startIdInclusive()).isNull();
    assertThat(multi.get(3).endIdExclusive()).isNull();
    // Verify contiguous half-open boundaries without gaps or overlaps.
    for (int i = 0; i < multi.size() - 1; i++) {
      assertThat(multi.get(i).endIdExclusive()).isNotNull();
      assertThat(multi.get(i).endIdExclusive()).isEqualTo(multi.get(i + 1).startIdInclusive());
    }
  }

  @Test
  public void testSigV4SignerAddsExpectedHeadersDeterministically() {
    FullHttpRequest request =
        new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/gremlin");
    Instant fixedInstant = Instant.parse("2026-12-07T06:00:00Z");

    NeptuneSigV4Signer.signRequest(
        request,
        "my-cluster.cluster-abc.us-east-1.neptune.amazonaws.com",
        8182,
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "session-token-123",
        fixedInstant);

    assertThat(request.headers().get(HttpHeaderNames.HOST))
        .isEqualTo("my-cluster.cluster-abc.us-east-1.neptune.amazonaws.com:8182");
    assertThat(request.headers().get("X-Amz-Date")).isEqualTo("20261207T060000Z");
    assertThat(request.headers().get("X-Amz-Security-Token")).isEqualTo("session-token-123");

    String auth = request.headers().get("Authorization");
    assertThat(auth)
        .startsWith(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261207/us-east-1/neptune-db/aws4_request, "
                + "SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=");

    // Deterministic repeatability check
    Map<String, String> secondCall =
        NeptuneSigV4Signer.computeSigV4Headers(
            "GET",
            "/gremlin",
            "",
            "my-cluster.cluster-abc.us-east-1.neptune.amazonaws.com:8182",
            "us-east-1",
            "neptune-db",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "session-token-123",
            fixedInstant);
    assertThat(secondCall.get("Authorization")).isEqualTo(auth);
  }
}
