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
package com.google.cloud.teleport.v2.templates.source.neptune;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import org.junit.Test;

/** Unit tests for {@link AwsSigV4Signer}. */
public final class AwsSigV4SignerTest {

  @Test
  public void testBuildHostHeaderIncludesNonDefaultPort() {
    assertEquals(
        "cluster.us-east-1.neptune.amazonaws.com:8182",
        AwsSigV4Signer.buildHostHeader(
            URI.create(
                "https://cluster.us-east-1.neptune.amazonaws.com:8182/propertygraph/stream")));
    assertEquals(
        "cluster.us-east-1.neptune.amazonaws.com",
        AwsSigV4Signer.buildHostHeader(
            URI.create("https://cluster.us-east-1.neptune.amazonaws.com:443/status")));
  }

  @Test
  public void testCanonicalizeQuerySortsParameters() {
    String canonical =
        AwsSigV4Signer.canonicalizeQuery(
            "limit=50&iteratorType=AFTER_SEQUENCE_NUMBER&opNum=7&commitNum=1");
    assertEquals("commitNum=1&iteratorType=AFTER_SEQUENCE_NUMBER&limit=50&opNum=7", canonical);
  }

  @Test
  public void testSignIncludesSessionTokenAndValidFormat() {
    URI uri =
        URI.create(
            "https://my-neptune.us-east-1.neptune.amazonaws.com:8182/propertygraph/stream?iteratorType=TRIM_HORIZON&limit=50");
    Instant fixedTime = Instant.parse("2026-12-07T14:53:41Z");

    Map<String, String> headers =
        AwsSigV4Signer.sign(
            "GET",
            uri,
            Collections.emptyMap(),
            new byte[0],
            "us-east-1",
            "neptune-db",
            "AKIAEXAMPLE",
            "secretExampleKey",
            "sessionTokenExample",
            fixedTime);

    assertEquals("20261207T145341Z", headers.get("x-amz-date"));
    assertEquals("sessionTokenExample", headers.get("x-amz-security-token"));
    assertEquals(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        headers.get("x-amz-content-sha256"));
    String auth = headers.get("Authorization");
    assertTrue(
        auth.startsWith(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261207/us-east-1/neptune-db/aws4_request,"
                + " SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,"
                + " Signature="));
  }

  @Test
  public void testSignWithoutSessionToken() {
    URI uri = URI.create("https://my-neptune.us-east-1.neptune.amazonaws.com:8182/status");
    Instant fixedTime = Instant.parse("2026-12-07T14:53:41Z");

    Map<String, String> headers =
        AwsSigV4Signer.sign(
            "GET",
            uri,
            Collections.emptyMap(),
            null,
            "us-east-1",
            "neptune-db",
            "AKIAEXAMPLE",
            "secretExampleKey",
            "",
            fixedTime);

    assertFalse(headers.containsKey("x-amz-security-token"));
    assertTrue(
        headers
            .get("Authorization")
            .contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date,"));
  }
}
