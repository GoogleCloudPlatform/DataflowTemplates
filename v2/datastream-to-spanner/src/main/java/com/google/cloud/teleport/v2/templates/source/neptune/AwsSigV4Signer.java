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

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Lightweight AWS Signature Version 4 ({@code AWS4-HMAC-SHA256}) request signer for Amazon Neptune
 * REST API calls, implemented with standard JDK cryptographic primitives.
 */
public final class AwsSigV4Signer {

  private static final String ALGORITHM = "AWS4-HMAC-SHA256";
  private static final String HMAC_SHA256 = "HmacSHA256";
  private static final DateTimeFormatter AMZ_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter DATE_STAMP_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

  private AwsSigV4Signer() {}

  /**
   * Computes SigV4 authorization headers for an HTTP request.
   *
   * @return map of headers to attach to the request (excluding {@code Host}, which is managed by
   *     {@link java.net.HttpURLConnection}).
   */
  public static Map<String, String> sign(
      String method,
      URI uri,
      Map<String, String> extraHeaders,
      byte[] payload,
      String region,
      String service,
      String accessKey,
      String secretKey,
      String sessionToken,
      Instant now) {
    byte[] body = payload == null ? new byte[0] : payload;
    String amzDate = AMZ_DATE_FORMAT.format(now);
    String dateStamp = DATE_STAMP_FORMAT.format(now);
    String payloadHash = sha256Hex(body);
    String hostHeader = buildHostHeader(uri);

    TreeMap<String, String> canonicalHeaderMap = new TreeMap<>();
    canonicalHeaderMap.put("host", hostHeader);
    canonicalHeaderMap.put("x-amz-content-sha256", payloadHash);
    canonicalHeaderMap.put("x-amz-date", amzDate);
    if (sessionToken != null && !sessionToken.isEmpty()) {
      canonicalHeaderMap.put("x-amz-security-token", sessionToken.trim());
    }
    if (extraHeaders != null) {
      for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          canonicalHeaderMap.put(
              entry.getKey().toLowerCase(Locale.ROOT).trim(),
              entry.getValue().trim().replaceAll("\\s+", " "));
        }
      }
    }

    StringBuilder canonicalHeaders = new StringBuilder();
    StringBuilder signedHeaders = new StringBuilder();
    for (Map.Entry<String, String> entry : canonicalHeaderMap.entrySet()) {
      canonicalHeaders.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
      if (signedHeaders.length() > 0) {
        signedHeaders.append(';');
      }
      signedHeaders.append(entry.getKey());
    }

    String canonicalUri = canonicalizePath(uri.getRawPath());
    String canonicalQuery = canonicalizeQuery(uri.getRawQuery());

    String canonicalRequest =
        method.toUpperCase(Locale.ROOT)
            + "\n"
            + canonicalUri
            + "\n"
            + canonicalQuery
            + "\n"
            + canonicalHeaders
            + "\n"
            + signedHeaders
            + "\n"
            + payloadHash;

    String credentialScope = dateStamp + "/" + region + "/" + service + "/aws4_request";
    String stringToSign =
        ALGORITHM
            + "\n"
            + amzDate
            + "\n"
            + credentialScope
            + "\n"
            + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));

    byte[] signingKey = getSignatureKey(secretKey, dateStamp, region, service);
    String signature = toHex(hmacSha256(signingKey, stringToSign));

    String authorizationHeader =
        ALGORITHM
            + " Credential="
            + accessKey
            + "/"
            + credentialScope
            + ", SignedHeaders="
            + signedHeaders
            + ", Signature="
            + signature;

    Map<String, String> result = new LinkedHashMap<>();
    result.put("x-amz-date", amzDate);
    result.put("x-amz-content-sha256", payloadHash);
    if (sessionToken != null && !sessionToken.isEmpty()) {
      result.put("x-amz-security-token", sessionToken.trim());
    }
    result.put("Authorization", authorizationHeader);
    return result;
  }

  static String buildHostHeader(URI uri) {
    String host = uri.getHost();
    int port = uri.getPort();
    if (port == -1
        || ("https".equalsIgnoreCase(uri.getScheme()) && port == 443)
        || ("http".equalsIgnoreCase(uri.getScheme()) && port == 80)) {
      return host;
    }
    return host + ":" + port;
  }

  static String canonicalizePath(String rawPath) {
    if (rawPath == null || rawPath.isEmpty()) {
      return "/";
    }
    String[] segments = rawPath.split("/", -1);
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < segments.length; i++) {
      if (i > 0) {
        sb.append('/');
      }
      String decoded = URLDecoder.decode(segments[i], StandardCharsets.UTF_8);
      sb.append(uriEncode(decoded));
    }
    return sb.toString();
  }

  static String canonicalizeQuery(String rawQuery) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return "";
    }
    List<String[]> pairs = new ArrayList<>();
    for (String part : rawQuery.split("&")) {
      if (part.isEmpty()) {
        continue;
      }
      int eq = part.indexOf('=');
      String rawKey = eq >= 0 ? part.substring(0, eq) : part;
      String rawVal = eq >= 0 ? part.substring(eq + 1) : "";
      String encKey = uriEncode(URLDecoder.decode(rawKey, StandardCharsets.UTF_8));
      String encVal = uriEncode(URLDecoder.decode(rawVal, StandardCharsets.UTF_8));
      pairs.add(new String[] {encKey, encVal});
    }
    pairs.sort(Comparator.comparing((String[] p) -> p[0]).thenComparing(p -> p[1]));
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < pairs.size(); i++) {
      if (i > 0) {
        sb.append('&');
      }
      sb.append(pairs.get(i)[0]).append('=').append(pairs.get(i)[1]);
    }
    return sb.toString();
  }

  static String uriEncode(String input) {
    byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
    StringBuilder out = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      int c = b & 0xFF;
      if ((c >= 'A' && c <= 'Z')
          || (c >= 'a' && c <= 'z')
          || (c >= '0' && c <= '9')
          || c == '-'
          || c == '_'
          || c == '.'
          || c == '~') {
        out.append((char) c);
      } else {
        out.append(String.format("%%%02X", c));
      }
    }
    return out.toString();
  }

  static byte[] getSignatureKey(String secretKey, String dateStamp, String region, String service) {
    byte[] kSecret = ("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8);
    byte[] kDate = hmacSha256(kSecret, dateStamp);
    byte[] kRegion = hmacSha256(kDate, region);
    byte[] kService = hmacSha256(kRegion, service);
    return hmacSha256(kService, "aws4_request");
  }

  static byte[] hmacSha256(byte[] key, String data) {
    try {
      Mac mac = Mac.getInstance(HMAC_SHA256);
      mac.init(new SecretKeySpec(key, HMAC_SHA256));
      return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to compute HMAC-SHA256 signature", e);
    }
  }

  static String sha256Hex(byte[] data) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return toHex(md.digest(data));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to compute SHA-256 hash", e);
    }
  }

  private static String toHex(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      sb.append(String.format("%02x", b & 0xFF));
    }
    return sb.toString();
  }
}
