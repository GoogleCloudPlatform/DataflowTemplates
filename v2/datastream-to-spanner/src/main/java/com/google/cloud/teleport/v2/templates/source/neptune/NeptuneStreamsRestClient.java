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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST client for Amazon Neptune Streams ({@code /propertygraph/stream}) and openCypher metadata
 * lookup ({@code /openCypher}), supporting AWS SigV4 IAM authentication and optional SOCKS5
 * proxying.
 */
public class NeptuneStreamsRestClient implements NeptuneStreamsClient {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneStreamsRestClient.class);
  private static final String NEPTUNE_SERVICE_NAME = "neptune-db";
  private static final int CONNECT_TIMEOUT_MS = 15_000;
  private static final int READ_TIMEOUT_MS = 30_000;

  private final NeptuneConnectionConfig config;
  private transient ObjectMapper mapper;

  public NeptuneStreamsRestClient(NeptuneConnectionConfig config) {
    if (config == null || config.getEndpoint() == null || config.getEndpoint().isEmpty()) {
      throw new IllegalArgumentException("Neptune endpoint must be specified.");
    }
    this.config = config;
  }

  private ObjectMapper getMapper() {
    if (mapper == null) {
      mapper = new ObjectMapper();
      mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    }
    return mapper;
  }

  @Override
  public NeptuneStreamBatch getPropertyGraphStream(
      String iteratorType, Long commitNum, Long opNum, int limit) throws IOException {
    StringBuilder query = new StringBuilder();
    query.append("iteratorType=").append(urlEncode(iteratorType));
    query.append("&limit=").append(limit);
    if (commitNum != null
        && ("AT_SEQUENCE_NUMBER".equals(iteratorType)
            || "AFTER_SEQUENCE_NUMBER".equals(iteratorType))) {
      query.append("&commitNum=").append(commitNum);
      if (opNum != null) {
        query.append("&opNum=").append(opNum);
      }
    }

    URI uri = buildUri("/propertygraph/stream", query.toString());
    HttpResponseData response = executeRequest("GET", uri, null, Collections.emptyMap());

    if (response.statusCode == 404
        && response.body != null
        && response.body.contains("StreamRecordsNotFoundException")) {
      return NeptuneStreamBatch.empty();
    }
    if (response.statusCode != 200) {
      throw new IOException(
          "Neptune Streams GET failed with HTTP " + response.statusCode + ": " + response.body);
    }

    return parseStreamBatch(response.body);
  }

  @Override
  public Optional<ElementSnapshot> lookupElement(String elementId, boolean isEdge)
      throws IOException {
    if (elementId == null || elementId.isEmpty()) {
      return Optional.empty();
    }
    String cypher =
        isEdge
            ? "MATCH (a)-[r]->(b) WHERE id(r) = $elemId "
                + "RETURN type(r) AS label, id(a) AS fromId, id(b) AS toId, properties(r) AS props"
            : "MATCH (n) WHERE id(n) = $elemId RETURN labels(n) AS labels, properties(n) AS props";
    String paramsJson =
        getMapper().writeValueAsString(Collections.singletonMap("elemId", elementId));
    String formBody = "query=" + urlEncode(cypher) + "&parameters=" + urlEncode(paramsJson);

    URI uri = buildUri("/openCypher", null);
    Map<String, String> headers =
        Collections.singletonMap("Content-Type", "application/x-www-form-urlencoded");
    HttpResponseData response =
        executeRequest("POST", uri, formBody.getBytes(StandardCharsets.UTF_8), headers);

    if (response.statusCode != 200) {
      LOG.warn(
          "Neptune element lookup failed (HTTP {}) for elementId={}, isEdge={}: {}",
          response.statusCode,
          elementId,
          isEdge,
          response.body);
      return Optional.empty();
    }

    JsonNode root = getMapper().readTree(response.body);
    JsonNode results = root.get("results");
    if (results == null || !results.isArray() || results.isEmpty()) {
      return Optional.empty();
    }
    JsonNode row = results.get(0);
    List<String> labels = new ArrayList<>();
    String fromId = null;
    String toId = null;
    if (isEdge) {
      if (row.hasNonNull("label")) {
        labels.add(row.get("label").asText());
      }
      fromId = row.hasNonNull("fromId") ? row.get("fromId").asText() : null;
      toId = row.hasNonNull("toId") ? row.get("toId").asText() : null;
    } else {
      JsonNode labelsNode = row.get("labels");
      if (labelsNode != null && labelsNode.isArray()) {
        for (JsonNode l : labelsNode) {
          labels.add(l.asText());
        }
      }
    }

    Map<String, JsonNode> props = new LinkedHashMap<>();
    JsonNode propsNode = row.get("props");
    if (propsNode != null && propsNode.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> fields = propsNode.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> entry = fields.next();
        props.put(entry.getKey(), entry.getValue());
      }
    }

    return Optional.of(new ElementSnapshot(labels, isEdge, fromId, toId, props));
  }

  NeptuneStreamBatch parseStreamBatch(String json) throws IOException {
    JsonNode root = getMapper().readTree(json);
    Long lastCommitNum = null;
    Long lastOpNum = null;
    JsonNode lastEventId = root.get("lastEventId");
    if (lastEventId != null && !lastEventId.isNull()) {
      if (lastEventId.hasNonNull("commitNum")) {
        lastCommitNum = lastEventId.get("commitNum").asLong();
      }
      if (lastEventId.hasNonNull("opNum")) {
        lastOpNum = lastEventId.get("opNum").asLong();
      }
    }
    long lastTrxTimestamp =
        root.hasNonNull("lastTrxTimestamp") ? root.get("lastTrxTimestamp").asLong() : 0L;

    List<NeptuneStreamRecord> records = new ArrayList<>();
    JsonNode recordsNode = root.get("records");
    if (recordsNode != null && recordsNode.isArray()) {
      for (JsonNode rec : recordsNode) {
        JsonNode eventId = rec.get("eventId");
        long commitNum =
            eventId != null && eventId.hasNonNull("commitNum")
                ? eventId.get("commitNum").asLong()
                : 0L;
        long opNum =
            eventId != null && eventId.hasNonNull("opNum") ? eventId.get("opNum").asLong() : 0L;
        long commitTimestamp =
            rec.hasNonNull("commitTimestamp")
                ? rec.get("commitTimestamp").asLong()
                : lastTrxTimestamp;
        String op = rec.hasNonNull("op") ? rec.get("op").asText() : "";
        boolean isLastOp = rec.hasNonNull("isLastOp") && rec.get("isLastOp").asBoolean();

        JsonNode data = rec.get("data");
        if (data == null || data.isNull()) {
          continue;
        }
        String elementId = data.hasNonNull("id") ? data.get("id").asText() : "";
        String type = data.hasNonNull("type") ? data.get("type").asText() : "";
        String key = data.hasNonNull("key") ? data.get("key").asText() : "";
        String fromId = data.hasNonNull("from") ? data.get("from").asText() : null;
        String toId = data.hasNonNull("to") ? data.get("to").asText() : null;

        JsonNode valueObj = data.get("value");
        JsonNode val = null;
        String dataType = null;
        if (valueObj != null && valueObj.isObject()) {
          val = valueObj.get("value");
          dataType = valueObj.hasNonNull("dataType") ? valueObj.get("dataType").asText() : null;
        } else if (valueObj != null) {
          val = valueObj;
        }

        records.add(
            new NeptuneStreamRecord(
                commitNum,
                opNum,
                commitTimestamp,
                op,
                elementId,
                type,
                key,
                val,
                dataType,
                fromId,
                toId,
                isLastOp));
      }
    }
    return new NeptuneStreamBatch(lastCommitNum, lastOpNum, lastTrxTimestamp, records);
  }

  private URI buildUri(String path, String query) {
    String scheme = config.isUseSsl() ? "https" : "http";
    String endpoint = config.getEndpoint().trim();
    if (endpoint.startsWith("https://")) {
      endpoint = endpoint.substring("https://".length());
    } else if (endpoint.startsWith("http://")) {
      endpoint = endpoint.substring("http://".length());
    }
    if (endpoint.endsWith("/")) {
      endpoint = endpoint.substring(0, endpoint.length() - 1);
    }
    String base =
        endpoint.contains(":")
            ? scheme + "://" + endpoint
            : scheme + "://" + endpoint + ":" + config.getPort();
    String full = query == null || query.isEmpty() ? base + path : base + path + "?" + query;
    return URI.create(full);
  }

  private HttpResponseData executeRequest(
      String method, URI uri, byte[] payload, Map<String, String> extraHeaders) throws IOException {
    HttpURLConnection conn;
    if (config.getSocksProxyHost() != null
        && !config.getSocksProxyHost().isEmpty()
        && config.getSocksProxyPort() > 0) {
      Proxy proxy =
          new Proxy(
              Proxy.Type.SOCKS,
              new InetSocketAddress(config.getSocksProxyHost(), config.getSocksProxyPort()));
      conn = (HttpURLConnection) uri.toURL().openConnection(proxy);
    } else {
      conn = (HttpURLConnection) uri.toURL().openConnection();
    }

    conn.setRequestMethod(method);
    conn.setConnectTimeout(CONNECT_TIMEOUT_MS);
    conn.setReadTimeout(READ_TIMEOUT_MS);

    for (Map.Entry<String, String> header : extraHeaders.entrySet()) {
      conn.setRequestProperty(header.getKey(), header.getValue());
    }

    if (config.isUseIamAuth()) {
      String accessKey = resolveCredential(config.getAccessKey(), "AWS_ACCESS_KEY_ID");
      String secretKey = resolveCredential(config.getSecretKey(), "AWS_SECRET_ACCESS_KEY");
      String sessionToken = resolveCredential(config.getSessionToken(), "AWS_SESSION_TOKEN");
      if (accessKey.isEmpty() || secretKey.isEmpty()) {
        throw new IOException(
            "IAM auth is enabled for Neptune but AWS credentials were not found in config or"
                + " environment variables (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY).");
      }
      Map<String, String> signedHeaders =
          AwsSigV4Signer.sign(
              method,
              uri,
              extraHeaders,
              payload,
              config.getRegion(),
              NEPTUNE_SERVICE_NAME,
              accessKey,
              secretKey,
              sessionToken,
              Instant.now());
      for (Map.Entry<String, String> entry : signedHeaders.entrySet()) {
        conn.setRequestProperty(entry.getKey(), entry.getValue());
      }
    }

    if (payload != null && payload.length > 0) {
      conn.setDoOutput(true);
      try (OutputStream os = conn.getOutputStream()) {
        os.write(payload);
      }
    }

    int status = conn.getResponseCode();
    InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
    String body = "";
    if (stream != null) {
      try (InputStream is = stream) {
        body = new String(is.readAllBytes(), StandardCharsets.UTF_8);
      }
    }
    conn.disconnect();
    return new HttpResponseData(status, body);
  }

  private static String resolveCredential(String configured, String envName) {
    if (configured != null && !configured.isEmpty()) {
      return configured;
    }
    String envVal = System.getenv(envName);
    return envVal == null ? "" : envVal;
  }

  private static String urlEncode(String val) {
    return URLEncoder.encode(val, StandardCharsets.UTF_8);
  }

  private static final class HttpResponseData {
    final int statusCode;
    final String body;

    HttpResponseData(int statusCode, String body) {
      this.statusCode = statusCode;
      this.body = body;
    }
  }
}
