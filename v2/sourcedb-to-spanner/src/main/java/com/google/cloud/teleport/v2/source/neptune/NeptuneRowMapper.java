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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.source.neptune.NeptuneCsvParser.CsvColumnHeader;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.commons.codec.binary.Hex;

/**
 * Maps a parsed {@code neptune-export} CSV row into an Avro-backed {@link SourceRow} conforming to
 * a static {@link NeptuneTableSpec} (hybrid typed columns + optional JSON/JSONB overflow).
 */
public final class NeptuneRowMapper implements Serializable {

  private static final ObjectMapper JSON_MAPPER =
      new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

  private final SourceSchemaReference schemaReference;
  private final NeptuneTableSpec tableSpec;

  public NeptuneRowMapper(SourceSchemaReference schemaReference, NeptuneTableSpec tableSpec) {
    this.schemaReference = schemaReference;
    this.tableSpec = tableSpec;
  }

  /**
   * Maps a parsed CSV row into a {@link SourceRow}, or returns {@code null} if the row's label does
   * not match {@link NeptuneTableSpec#sourceTableName()}.
   */
  @Nullable
  public SourceRow mapCsvRow(
      List<CsvColumnHeader> headers, List<String> cells, long readTimeMicros) {
    String sysId = null;
    String sysLabel = null;
    String sysFrom = null;
    String sysTo = null;

    Map<String, CsvPropertyCell> propCells = new TreeMap<>();
    int count = Math.min(headers.size(), cells.size());
    for (int i = 0; i < count; i++) {
      CsvColumnHeader header = headers.get(i);
      String value = cells.get(i);
      switch (header.role()) {
        case SYSTEM_ID:
          sysId = value;
          break;
        case SYSTEM_LABEL:
          sysLabel = value;
          break;
        case SYSTEM_FROM:
          sysFrom = value;
          break;
        case SYSTEM_TO:
          sysTo = value;
          break;
        case PROPERTY:
          if (!header.propertyName().isEmpty()) {
            propCells.put(header.propertyName(), new CsvPropertyCell(header, value));
          }
          break;
      }
    }

    if (!tableSpec.matchAllLabels() && !matchesTargetLabel(sysLabel, tableSpec.sourceTableName())) {
      return null;
    }

    SourceTableSchema tableSchema = tableSpec.sourceTableSchema();
    Schema payloadSchema = tableSchema.getAvroPayload();
    SourceRow.Builder rowBuilder =
        SourceRow.builder(schemaReference, tableSchema, null, readTimeMicros);

    Set<String> consumedPropKeys = new HashSet<>();
    String overflowCol = tableSpec.overflowPropertiesColumnName();

    for (Schema.Field field : payloadSchema.getFields()) {
      String fieldName = field.name();
      Schema fieldSchema = unwrapNullable(field.schema());

      if (overflowCol != null && fieldName.equals(overflowCol)) {
        continue;
      }

      Object avroValue;
      if (fieldName.equals(tableSpec.idColumnName())) {
        avroValue = convertStringToAvroValue(sysId, fieldSchema, false);
      } else if (tableSpec.fromIdColumnName() != null
          && fieldName.equals(tableSpec.fromIdColumnName())) {
        avroValue = convertStringToAvroValue(sysFrom, fieldSchema, false);
      } else if (tableSpec.toIdColumnName() != null
          && fieldName.equals(tableSpec.toIdColumnName())) {
        avroValue = convertStringToAvroValue(sysTo, fieldSchema, false);
      } else if (tableSpec.labelColumnName() != null
          && fieldName.equals(tableSpec.labelColumnName())) {
        if (fieldSchema.getType() == Schema.Type.ARRAY) {
          if (sysLabel == null) {
            avroValue = null;
          } else {
            List<String> labels = splitLabels(sysLabel);
            if (tableSpec.lowercaseLabels()) {
              List<String> lowered = new ArrayList<>(labels.size());
              for (String l : labels) {
                lowered.add(l.toLowerCase(Locale.ROOT));
              }
              avroValue = lowered;
            } else {
              avroValue = labels;
            }
          }
        } else {
          String effectiveLabel =
              (sysLabel != null && tableSpec.lowercaseLabels())
                  ? sysLabel.toLowerCase(Locale.ROOT)
                  : sysLabel;
          avroValue = convertStringToAvroValue(effectiveLabel, fieldSchema, false);
        }
      } else {
        CsvPropertyCell cell = findPropertyCell(propCells, fieldName, consumedPropKeys);
        if (cell == null || cell.rawValue == null) {
          avroValue = null;
        } else {
          avroValue =
              convertStringToAvroValue(cell.rawValue, fieldSchema, cell.header.isMultiValued());
        }
      }
      rowBuilder.setField(fieldName, avroValue);
    }

    if (overflowCol != null && payloadSchema.getField(overflowCol) != null) {
      Map<String, Object> extraProps = new TreeMap<>();
      for (Map.Entry<String, CsvPropertyCell> entry : propCells.entrySet()) {
        if (!consumedPropKeys.contains(entry.getKey()) && entry.getValue().rawValue != null) {
          String jsonKey =
              tableSpec.lowercaseOverflowPropertyKeys()
                  ? entry.getKey().toLowerCase(Locale.ROOT)
                  : entry.getKey();
          extraProps.put(jsonKey, parseForJsonOverflow(entry.getValue()));
        }
      }
      rowBuilder.setField(overflowCol, extraProps.isEmpty() ? null : toJsonString(extraProps));
    }

    return rowBuilder.build();
  }

  private static boolean matchesTargetLabel(@Nullable String rawLabel, String targetLabel) {
    if (rawLabel == null || rawLabel.isBlank()) {
      return false;
    }
    if (rawLabel.equals(targetLabel)) {
      return true;
    }
    for (String part : splitLabels(rawLabel)) {
      if (part.equals(targetLabel)) {
        return true;
      }
    }
    return false;
  }

  private static List<String> splitLabels(String rawLabel) {
    List<String> labels = new ArrayList<>();
    for (String part : rawLabel.split("::|;")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        labels.add(trimmed);
      }
    }
    return labels;
  }

  @Nullable
  private static CsvPropertyCell findPropertyCell(
      Map<String, CsvPropertyCell> propCells, String fieldName, Set<String> consumedPropKeys) {
    if (propCells.containsKey(fieldName)) {
      consumedPropKeys.add(fieldName);
      return propCells.get(fieldName);
    }
    for (Map.Entry<String, CsvPropertyCell> entry : propCells.entrySet()) {
      if (entry.getKey().equalsIgnoreCase(fieldName)) {
        consumedPropKeys.add(entry.getKey());
        return entry.getValue();
      }
    }
    return null;
  }

  @Nullable
  static Object convertStringToAvroValue(
      @Nullable String rawValue, Schema targetSchema, boolean headerIsMultiValued) {
    if (rawValue == null) {
      return null;
    }

    if (targetSchema.getType() == Schema.Type.ARRAY) {
      if (rawValue.isEmpty()) {
        return new ArrayList<>();
      }
      Schema elemSchema = unwrapNullable(targetSchema.getElementType());
      List<String> rawItems = parseArrayStrings(rawValue);
      List<Object> converted = new ArrayList<>(rawItems.size());
      for (String item : rawItems) {
        converted.add(convertScalarStringToAvro(item, elemSchema));
      }
      return converted;
    }

    if ("json".equals(targetSchema.getProp("logicalType"))) {
      String trimmed = rawValue.trim();
      if ((trimmed.startsWith("{") && trimmed.endsWith("}"))
          || (trimmed.startsWith("[") && trimmed.endsWith("]"))) {
        return trimmed;
      }
      if (headerIsMultiValued) {
        return toJsonString(NeptuneCsvParser.splitNeptuneSemicolonList(rawValue));
      }
      return toJsonString(rawValue);
    }

    return convertScalarStringToAvro(rawValue, targetSchema);
  }

  private static List<String> parseArrayStrings(String rawValue) {
    String trimmed = rawValue.trim();
    // Support both Neptune CSV semicolon lists ("a;b;c") and JSON array syntax ("[0.1, 0.2, 0.3]")
    if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
      try {
        List<?> parsed = JSON_MAPPER.readValue(trimmed, List.class);
        List<String> out = new ArrayList<>(parsed.size());
        for (Object item : parsed) {
          out.add(item == null ? null : String.valueOf(item));
        }
        return out;
      } catch (Exception ignored) {
        // Fall through to semicolon list parsing.
      }
    }
    return NeptuneCsvParser.splitNeptuneSemicolonList(rawValue);
  }

  @Nullable
  private static Object convertScalarStringToAvro(@Nullable String rawValue, Schema schema) {
    if (rawValue == null) {
      return null;
    }
    String trimmed = rawValue.trim();

    if (schema.getLogicalType() instanceof LogicalTypes.Date) {
      if (trimmed.isEmpty()) {
        return null;
      }
      LocalDate localDate = parseLocalDate(trimmed);
      return (int) localDate.toEpochDay();
    }
    if (schema.getLogicalType() instanceof LogicalTypes.TimestampMicros) {
      if (trimmed.isEmpty()) {
        return null;
      }
      Instant instant = parseInstant(trimmed);
      return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1_000L;
    }
    if ("json".equals(schema.getProp("logicalType"))) {
      if ((trimmed.startsWith("{") && trimmed.endsWith("}"))
          || (trimmed.startsWith("[") && trimmed.endsWith("]"))) {
        return trimmed;
      }
      return toJsonString(rawValue);
    }
    if ("number".equals(schema.getProp("logicalType"))) {
      if (trimmed.isEmpty()) {
        return null;
      }
      return new BigDecimal(trimmed).toPlainString();
    }

    switch (schema.getType()) {
      case BOOLEAN:
        if (trimmed.isEmpty()) {
          return null;
        }
        return "true".equalsIgnoreCase(trimmed) || "1".equals(trimmed);
      case INT:
        return trimmed.isEmpty() ? null : Integer.parseInt(trimmed);
      case LONG:
        return trimmed.isEmpty() ? null : Long.parseLong(trimmed);
      case FLOAT:
        return trimmed.isEmpty() ? null : Float.valueOf(normalizeSpecialFloat(trimmed));
      case DOUBLE:
        return trimmed.isEmpty() ? null : Double.valueOf(normalizeSpecialFloat(trimmed));
      case BYTES:
        return parseByteBuffer(trimmed);
      case STRING:
        return rawValue;
      default:
        return rawValue;
    }
  }

  private static Object parseForJsonOverflow(CsvPropertyCell cell) {
    String raw = cell.rawValue;
    String type = cell.header.neptuneType();
    if (cell.header.isMultiValued()) {
      List<String> parts = parseArrayStrings(raw);
      String elemType = type.endsWith("[]") ? type.substring(0, type.length() - 2) : type;
      List<Object> typedList = new ArrayList<>(parts.size());
      for (String p : parts) {
        typedList.add(parseJsonScalar(p, elemType));
      }
      return typedList;
    }
    return parseJsonScalar(raw, type);
  }

  @Nullable
  private static Object parseJsonScalar(@Nullable String raw, String neptuneType) {
    if (raw == null) {
      return null;
    }
    String trimmed = raw.trim();
    try {
      switch (neptuneType) {
        case "BOOL":
        case "BOOLEAN":
          return "true".equalsIgnoreCase(trimmed) || "1".equals(trimmed);
        case "BYTE":
        case "SHORT":
        case "INT":
        case "INTEGER":
        case "LONG":
        case "UNSIGNEDBYTE":
        case "UNSIGNEDSHORT":
        case "UNSIGNEDINT":
          return Long.parseLong(trimmed);
        case "FLOAT":
        case "DOUBLE":
          double d = Double.parseDouble(normalizeSpecialFloat(trimmed));
          return Double.isFinite(d) ? d : trimmed;
        case "UNSIGNEDLONG":
        case "BIGINTEGER":
        case "BIGDECIMAL":
          return new BigDecimal(trimmed);
        default:
          return raw;
      }
    } catch (Exception e) {
      return raw;
    }
  }

  private static String normalizeSpecialFloat(String raw) {
    if ("INF".equalsIgnoreCase(raw) || "+INF".equalsIgnoreCase(raw)) {
      return "Infinity";
    }
    if ("-INF".equalsIgnoreCase(raw)) {
      return "-Infinity";
    }
    return raw;
  }

  private static ByteBuffer parseByteBuffer(String s) {
    if (s.isEmpty()) {
      return ByteBuffer.wrap(new byte[0]);
    }
    if (s.startsWith("0x") || s.startsWith("0X")) {
      try {
        String hex = s.substring(2);
        if (hex.length() % 2 == 1) {
          hex = "0" + hex;
        }
        return ByteBuffer.wrap(Hex.decodeHex(hex));
      } catch (Exception e) {
        throw new IllegalArgumentException("Invalid hex binary value: " + s, e);
      }
    }
    return ByteBuffer.wrap(Base64.getDecoder().decode(s));
  }

  private static LocalDate parseLocalDate(String s) {
    if (s.length() == 10 && s.charAt(4) == '-' && s.charAt(7) == '-') {
      return LocalDate.parse(s, DateTimeFormatter.ISO_LOCAL_DATE);
    }
    return parseInstant(s).atOffset(ZoneOffset.UTC).toLocalDate();
  }

  private static Instant parseInstant(String s) {
    if (s.length() == 10 && s.charAt(4) == '-' && s.charAt(7) == '-') {
      return LocalDate.parse(s, DateTimeFormatter.ISO_LOCAL_DATE)
          .atStartOfDay(ZoneOffset.UTC)
          .toInstant();
    }
    return OffsetDateTime.parse(s, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
  }

  private static String toJsonString(Object obj) {
    try {
      return JSON_MAPPER.writeValueAsString(obj);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to serialize Neptune CSV property to JSON", e);
    }
  }

  private static Schema unwrapNullable(Schema schema) {
    if (schema.getType() == Schema.Type.UNION) {
      for (Schema branch : schema.getTypes()) {
        if (branch.getType() != Schema.Type.NULL) {
          return branch;
        }
      }
    }
    return schema;
  }

  private static final class CsvPropertyCell {
    final CsvColumnHeader header;
    @Nullable final String rawValue;

    CsvPropertyCell(CsvColumnHeader header, @Nullable String rawValue) {
      this.header = header;
      this.rawValue = rawValue;
    }
  }
}
