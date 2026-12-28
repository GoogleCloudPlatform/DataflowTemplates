/*
 * Copyright (C) 2025 Google LLC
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
package com.google.cloud.teleport.v2.transforms;

import static com.google.cloud.teleport.v2.templates.datastream.MongoDbChangeEventContext.DATA_COL;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.cloud.teleport.v2.templates.datastream.DatastreamConstants;
import com.google.cloud.teleport.v2.templates.datastream.MongoDbChangeEventContext;
import java.util.Base64;
import java.util.Set;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utils used by the Datastream-mongodb-to-mongodb pipeline. */
public final class Utils {
  private static final Logger LOG = LoggerFactory.getLogger(Utils.class);

  private static final JsonWriterSettings CANONICAL_JSON_SETTINGS =
      JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

  public static void removeTableRowFields(Document doc, Set<String> ignoreFields) {
    for (String ignoreField : ignoreFields) {
      doc.remove(ignoreField);
    }
  }

  /* Whether the first timestamp is later than the second timestamp. */
  public static boolean isNewerTimestamp(Document ts1, Document ts2) {
    long s1 = ts1.getLong(MongoDbChangeEventContext.TIMESTAMP_SECONDS_COL);
    int n1 = ts1.getInteger(MongoDbChangeEventContext.TIMESTAMP_NANOS_COL);
    long s2 = ts2.getLong(MongoDbChangeEventContext.TIMESTAMP_SECONDS_COL);
    int n2 = ts2.getInteger(MongoDbChangeEventContext.TIMESTAMP_NANOS_COL);
    return s1 > s2 || (s1 == s2 && n1 > n2);
  }

  public static Document jsonToDocument(String jsonString, Object documentId) {
    Document rawDoc;
    try {
      rawDoc = Document.parse(Document.parse(jsonString).get(DATA_COL).toString());
    } catch (Exception ex) {
      LOG.info(
          "Document parsing for {} failed due to {}, try casting.", jsonString, ex.getMessage());
      rawDoc = (Document) Document.parse(jsonString).get(DATA_COL);
    }
    if (rawDoc == null) {
      return null;
    }
    rawDoc.put(MongoDbChangeEventContext.DOC_ID_COL, documentId);
    return rawDoc;
  }

  public static String documentIdToString(Object documentId) {
    if (documentId == null) {
      return "null";
    }
    if (documentId instanceof Binary) {
      Binary binary = (Binary) documentId;
      return Base64.getEncoder().encodeToString(binary.getData());
    }
    if (documentId instanceof Document) {
      return ((Document) documentId).toJson();
    }
    return documentId.toString();
  }

  public static String getCanonicalJsonOfDataField(Document fullEvent) {
    Object dataVal = fullEvent.get(DATA_COL);
    if (dataVal == null) {
      return null;
    }
    if (dataVal instanceof Document) {
      return ((Document) dataVal).toJson(CANONICAL_JSON_SETTINGS);
    } else if (dataVal instanceof String) {
      Document dataDoc = Document.parse((String) dataVal);
      return dataDoc.toJson(CANONICAL_JSON_SETTINGS);
    }
    throw new IllegalArgumentException("Unsupported data field type: " + dataVal.getClass());
  }

  public static String getCanonicalJsonOfDataField(String jsonString) {
    return getCanonicalJsonOfDataField(Document.parse(jsonString));
  }

  public static Document extractInnerEvent(Document doc) {
    return doc.containsKey(DatastreamConstants.CHANGE_EVENT)
        ? (Document) doc.get(DatastreamConstants.CHANGE_EVENT)
        : doc;
  }

  public static JsonNode extractInnerEvent(JsonNode payload) {
    return payload.has(DatastreamConstants.CHANGE_EVENT)
        ? payload.get(DatastreamConstants.CHANGE_EVENT)
        : payload;
  }

  /** Returns the connection URI without the {@code user:password@} part, for logging. */
  public static String redactConnectionUri(String uri) {
    int schemeEnd = uri.indexOf("://");
    int hostsStart = schemeEnd < 0 ? 0 : schemeEnd + 3;
    int queryStart = uri.indexOf('?', hostsStart);
    if (queryStart < 0) {
      queryStart = uri.length();
    }
    // Userinfo ends at the last '@' before the options, so a raw '/' or '@' in it is covered.
    int at = uri.lastIndexOf('@', queryStart - 1);
    return at < hostsStart ? uri : uri.substring(0, hostsStart) + uri.substring(at + 1);
  }
}
