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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;

/**
 * RFC-4180 streaming CSV parser and header decoder for AWS {@code neptune-export} CSV files
 * (supporting both Gremlin {@code ~id/~label/~from/~to} and openCypher {@code
 * :ID/:LABEL/:START_ID/:END_ID/:TYPE} formats, typed property headers like {@code age:long} or
 * {@code tags:string[]}, and semicolon-delimited multi-values with {@code \;} escaping).
 */
public final class NeptuneCsvParser {

  private NeptuneCsvParser() {}

  /** Role of a CSV column in a {@code neptune-export} file. */
  public enum ColumnRole {
    SYSTEM_ID,
    SYSTEM_LABEL,
    SYSTEM_FROM,
    SYSTEM_TO,
    PROPERTY
  }

  /** Parsed metadata for a single column in a {@code neptune-export} CSV header. */
  public static final class CsvColumnHeader implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String rawHeader;
    private final String propertyName;
    private final String neptuneType;
    private final boolean multiValued;
    private final ColumnRole role;

    public CsvColumnHeader(
        String rawHeader,
        String propertyName,
        String neptuneType,
        boolean multiValued,
        ColumnRole role) {
      this.rawHeader = rawHeader;
      this.propertyName = propertyName;
      this.neptuneType = neptuneType;
      this.multiValued = multiValued;
      this.role = role;
    }

    public String rawHeader() {
      return rawHeader;
    }

    public String propertyName() {
      return propertyName;
    }

    public String neptuneType() {
      return neptuneType;
    }

    public boolean isMultiValued() {
      return multiValued;
    }

    public ColumnRole role() {
      return role;
    }
  }

  /** Parses the header cells of a {@code neptune-export} CSV file. */
  public static List<CsvColumnHeader> parseHeaders(List<String> rawHeaders) {
    List<CsvColumnHeader> parsed = new ArrayList<>(rawHeaders.size());
    for (int i = 0; i < rawHeaders.size(); i++) {
      String h = rawHeaders.get(i) == null ? "" : rawHeaders.get(i).trim();
      if (i == 0 && h.startsWith("\uFEFF")) {
        h = h.substring(1).trim();
      }
      parsed.add(parseSingleHeader(h));
    }
    return parsed;
  }

  /**
   * Parses one Neptune CSV column header (e.g., {@code ~id}, {@code age:long}, {@code
   * tags:string[]}).
   */
  public static CsvColumnHeader parseSingleHeader(String rawHeader) {
    String h = rawHeader == null ? "" : rawHeader.trim();
    String upper = h.toUpperCase(Locale.ROOT);

    if ("~ID".equals(upper) || ":ID".equals(upper) || upper.startsWith(":ID(")) {
      return new CsvColumnHeader(h, "~id", "STRING", false, ColumnRole.SYSTEM_ID);
    }
    if ("~LABEL".equals(upper) || ":LABEL".equals(upper) || ":TYPE".equals(upper)) {
      return new CsvColumnHeader(h, "~label", "STRING", false, ColumnRole.SYSTEM_LABEL);
    }
    if ("~FROM".equals(upper) || ":START_ID".equals(upper) || upper.startsWith(":START_ID(")) {
      return new CsvColumnHeader(h, "~from", "STRING", false, ColumnRole.SYSTEM_FROM);
    }
    if ("~TO".equals(upper) || ":END_ID".equals(upper) || upper.startsWith(":END_ID(")) {
      return new CsvColumnHeader(h, "~to", "STRING", false, ColumnRole.SYSTEM_TO);
    }

    int colonIdx = h.lastIndexOf(':');
    if (colonIdx <= 0) {
      return new CsvColumnHeader(h, h, "STRING", false, ColumnRole.PROPERTY);
    }

    String propName = h.substring(0, colonIdx).trim();
    String typeSpec = h.substring(colonIdx + 1).trim();
    boolean isArray = false;

    // Handle Gremlin cardinality qualifiers like "string(set)", "string(list)", "string(single)"
    int parenIdx = typeSpec.indexOf('(');
    if (parenIdx >= 0) {
      String qualifier = typeSpec.substring(parenIdx).toLowerCase(Locale.ROOT);
      if (qualifier.contains("set") || qualifier.contains("list")) {
        isArray = true;
      }
      typeSpec = typeSpec.substring(0, parenIdx).trim();
    }

    if (typeSpec.endsWith("[]")) {
      isArray = true;
      typeSpec = typeSpec.substring(0, typeSpec.length() - 2).trim();
    }

    String normalizedType = typeSpec.isEmpty() ? "STRING" : typeSpec.toUpperCase(Locale.ROOT);
    if ("VECTOR".equals(normalizedType)) {
      isArray = true;
    } else if (isArray && !normalizedType.endsWith("[]")) {
      normalizedType = normalizedType + "[]";
    }

    return new CsvColumnHeader(h, propName, normalizedType, isArray, ColumnRole.PROPERTY);
  }

  /**
   * Reads the next RFC-4180 CSV record from {@code reader}, handling quoted fields, {@code ""}
   * escaped quotes, and embedded newlines inside quoted fields. Returns {@code null} at EOF.
   */
  @Nullable
  public static List<String> readNextRecord(BufferedReader reader) throws IOException {
    String line = reader.readLine();
    while (line != null && line.isEmpty()) {
      line = reader.readLine();
    }
    if (line == null) {
      return null;
    }

    List<String> fields = new ArrayList<>();
    StringBuilder current = new StringBuilder();
    boolean inQuotes = false;
    boolean fieldWasQuoted = false;

    while (true) {
      int len = line.length();
      for (int i = 0; i < len; i++) {
        char c = line.charAt(i);
        if (inQuotes) {
          if (c == '"') {
            if (i + 1 < len && line.charAt(i + 1) == '"') {
              current.append('"');
              i++;
            } else {
              inQuotes = false;
            }
          } else {
            current.append(c);
          }
        } else {
          if (c == '"') {
            inQuotes = true;
            fieldWasQuoted = true;
          } else if (c == ',') {
            fields.add(finalizeField(current, fieldWasQuoted));
            current.setLength(0);
            fieldWasQuoted = false;
          } else {
            current.append(c);
          }
        }
      }

      if (!inQuotes) {
        fields.add(finalizeField(current, fieldWasQuoted));
        return fields;
      }

      // Multiline quoted field: continue reading next line.
      String nextLine = reader.readLine();
      if (nextLine == null) {
        fields.add(finalizeField(current, fieldWasQuoted));
        return fields;
      }
      current.append('\n');
      line = nextLine;
    }
  }

  @Nullable
  private static String finalizeField(StringBuilder current, boolean wasQuoted) {
    if (!wasQuoted && current.length() == 0) {
      return null;
    }
    return current.toString();
  }

  /**
   * Splits a Neptune semicolon-delimited multi-value or multi-label string (respecting {@code \;}
   * backslash escapes).
   */
  public static List<String> splitNeptuneSemicolonList(String raw) {
    List<String> result = new ArrayList<>();
    if (raw == null || raw.isEmpty()) {
      return result;
    }
    StringBuilder token = new StringBuilder();
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      if (c == '\\' && i + 1 < raw.length() && raw.charAt(i + 1) == ';') {
        token.append(';');
        i++;
      } else if (c == ';') {
        result.add(token.toString());
        token.setLength(0);
      } else {
        token.append(c);
      }
    }
    result.add(token.toString());
    return result;
  }
}
