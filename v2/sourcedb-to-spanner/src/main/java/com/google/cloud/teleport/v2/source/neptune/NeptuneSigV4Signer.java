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

import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Self-contained AWS Signature Version 4 (SigV4) request signer for Amazon Neptune Gremlin
 * WebSocket handshake requests ({@code neptune-db} service).
 */
public final class NeptuneSigV4Signer {

  private static final String ALGORITHM = "AWS4-HMAC-SHA256";
  private static final String HMAC_SHA256 = "HmacSHA256";
  private static final String EMPTY_PAYLOAD_SHA256 =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  private static final DateTimeFormatter AMZ_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter DATE_STAMP_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

  private NeptuneSigV4Signer() {}

  /**
   * Signs an HTTP WebSocket upgrade request with AWS SigV4 headers for Amazon Neptune.
   *
   * @param request Netty HTTP upgrade request.
   * @param host Neptune host name.
   * @param port Neptune port.
   * @param awsRegion AWS region (e.g., {@code us-east-1}).
   * @param accessKeyId AWS access key ID.
   * @param secretAccessKey AWS secret access key.
   * @param sessionToken Optional AWS STS session token.
   * @return The signed request.
   */
  public static FullHttpRequest signRequest(
      FullHttpRequest request,
      String host,
      int port,
      String awsRegion,
      String accessKeyId,
      String secretAccessKey,
      @Nullable String sessionToken) {
    return signRequest(
        request, host, port, awsRegion, accessKeyId, secretAccessKey, sessionToken, Instant.now());
  }

  /** Package-private overload with deterministic timestamp for unit tests. */
  static FullHttpRequest signRequest(
      FullHttpRequest request,
      String host,
      int port,
      String awsRegion,
      String accessKeyId,
      String secretAccessKey,
      @Nullable String sessionToken,
      Instant signingInstant) {
    String uri = request.uri();
    String canonicalPath = uri.contains("?") ? uri.substring(0, uri.indexOf('?')) : uri;
    if (canonicalPath.isEmpty()) {
      canonicalPath = NeptuneConfigDefaults.GREMLIN_PATH;
    }
    String canonicalQuery = uri.contains("?") ? uri.substring(uri.indexOf('?') + 1) : "";
    String hostHeader = host + ":" + port;

    Map<String, String> signedHeaders =
        computeSigV4Headers(
            request.method().name(),
            canonicalPath,
            canonicalQuery,
            hostHeader,
            awsRegion,
            NeptuneConfigDefaults.AWS_NEPTUNE_SERVICE_NAME,
            accessKeyId,
            secretAccessKey,
            sessionToken,
            signingInstant);

    request.headers().set(HttpHeaderNames.HOST, hostHeader);
    for (Map.Entry<String, String> entry : signedHeaders.entrySet()) {
      request.headers().set(entry.getKey(), entry.getValue());
    }
    return request;
  }

  /** Computes AWS SigV4 headers for an empty-payload request. */
  public static Map<String, String> computeSigV4Headers(
      String httpMethod,
      String canonicalUri,
      String canonicalQueryString,
      String hostHeader,
      String region,
      String service,
      String accessKeyId,
      String secretAccessKey,
      @Nullable String sessionToken,
      Instant signingInstant) {
    String amzDate = AMZ_DATE_FORMAT.format(signingInstant);
    String dateStamp = DATE_STAMP_FORMAT.format(signingInstant);

    TreeMap<String, String> canonicalHeaderMap = new TreeMap<>();
    canonicalHeaderMap.put("host", hostHeader.trim());
    canonicalHeaderMap.put("x-amz-date", amzDate);
    if (sessionToken != null && !sessionToken.isEmpty()) {
      canonicalHeaderMap.put("x-amz-security-token", sessionToken.trim());
    }

    String canonicalHeaders =
        canonicalHeaderMap.entrySet().stream()
            .map(e -> e.getKey() + ":" + e.getValue() + "\n")
            .collect(Collectors.joining());
    String signedHeadersList = String.join(";", canonicalHeaderMap.keySet());

    String canonicalRequest =
        httpMethod
            + "\n"
            + canonicalUri
            + "\n"
            + canonicalQueryString
            + "\n"
            + canonicalHeaders
            + "\n"
            + signedHeadersList
            + "\n"
            + EMPTY_PAYLOAD_SHA256;

    String credentialScope = dateStamp + "/" + region + "/" + service + "/aws4_request";
    String stringToSign =
        ALGORITHM + "\n" + amzDate + "\n" + credentialScope + "\n" + sha256Hex(canonicalRequest);

    byte[] signingKey = getSignatureKey(secretAccessKey, dateStamp, region, service);
    String signature = bytesToHex(hmacSha256(signingKey, stringToSign));

    String authorizationHeader =
        ALGORITHM
            + " Credential="
            + accessKeyId
            + "/"
            + credentialScope
            + ", SignedHeaders="
            + signedHeadersList
            + ", Signature="
            + signature;

    Map<String, String> headers = new TreeMap<>();
    headers.put("X-Amz-Date", amzDate);
    headers.put("Authorization", authorizationHeader);
    if (sessionToken != null && !sessionToken.isEmpty()) {
      headers.put("X-Amz-Security-Token", sessionToken.trim());
    }
    return headers;
  }

  private static byte[] getSignatureKey(
      String secretKey, String dateStamp, String region, String service) {
    byte[] kSecret = ("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8);
    byte[] kDate = hmacSha256(kSecret, dateStamp);
    byte[] kRegion = hmacSha256(kDate, region);
    byte[] kService = hmacSha256(kRegion, service);
    return hmacSha256(kService, "aws4_request");
  }

  private static byte[] hmacSha256(byte[] key, String data) {
    try {
      Mac mac = Mac.getInstance(HMAC_SHA256);
      mac.init(new SecretKeySpec(key, HMAC_SHA256));
      return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    } catch (Exception e) {
      throw new IllegalStateException("Failed to compute HMAC-SHA256 for AWS SigV4", e);
    }
  }

  private static String sha256Hex(String text) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return bytesToHex(md.digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception e) {
      throw new IllegalStateException("Failed to compute SHA-256 for AWS SigV4", e);
    }
  }

  private static String bytesToHex(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      sb.append(String.format("%02x", b & 0xff));
    }
    return sb.toString();
  }
}
