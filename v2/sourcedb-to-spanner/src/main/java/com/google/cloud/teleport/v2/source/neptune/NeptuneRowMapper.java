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
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.commons.codec.binary.Hex;

/**
 * Maps a projected Gremlin Property Graph vertex/edge map into an Avro-backed {@link SourceRow}
 * conforming to a static {@link NeptuneTableSpec} (hybrid typed columns + optional JSON overflow).
 */
public final class NeptuneRowMapper implements Serializable {

  public static final String KEY_ID = "id";
  public static final String KEY_LABEL = "label";
  public static final String KEY_FROM = "from";
  public static final String KEY_TO = "to";
  public static final String KEY_PROPS = "props";

  private static final ObjectMapper JSON_MAPPER =
      new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

  private final SourceSchemaReference schemaReference;
  private final NeptuneTableSpec tableSpec;

  public NeptuneRowMapper(SourceSchemaReference schemaReference, NeptuneTableSpec tableSpec) {
    this.schemaReference = schemaReference;
    this.tableSpec = tableSpec;
  }

  /**
   * Converts a Gremlin projected map ({@code id}, {@code label}, optional {@code from}/{@code to},
   * and {@code props}) into a {@link SourceRow}.
   */
  public SourceRow map(Map<String, Object> projectedElement, long readTimeMicros) {
    SourceTableSchema tableSchema = tableSpec.sourceTableSchema();
    Schema payloadSchema = tableSchema.getAvroPayload();
    SourceRow.Builder rowBuilder =
        SourceRow.builder(schemaReference, tableSchema, null, readTimeMicros);

    @SuppressWarnings("unchecked")
    Map<Object, Object> rawProps =
        projectedElement.get(KEY_PROPS) instanceof Map<?, ?>
            ? (Map<Object, Object>) projectedElement.get(KEY_PROPS)
            : Map.of();

    Map<String, Object> propsByName = new TreeMap<>();
    for (Map.Entry<Object, Object> entry : rawProps.entrySet()) {
      propsByName.put(String.valueOf(entry.getKey()), entry.getValue());
    }

    Set<String> consumedPropKeys = new HashSet<>();
    String overflowCol = tableSpec.overflowPropertiesColumnName();

    for (Schema.Field field : payloadSchema.getFields()) {
      String fieldName = field.name();
      Schema fieldSchema = unwrapNullable(field.schema());

      if (overflowCol != null && fieldName.equals(overflowCol)) {
        // Populated after all typed columns have been consumed.
        continue;
      }

      Object rawValue;
      if (fieldName.equals(tableSpec.idColumnName())) {
        rawValue = projectedElement.get(KEY_ID);
      } else if (tableSpec.fromIdColumnName() != null
          && fieldName.equals(tableSpec.fromIdColumnName())) {
        rawValue = projectedElement.get(KEY_FROM);
      } else if (tableSpec.toIdColumnName() != null
          && fieldName.equals(tableSpec.toIdColumnName())) {
        rawValue = projectedElement.get(KEY_TO);
      } else if (tableSpec.labelColumnName() != null
          && fieldName.equals(tableSpec.labelColumnName())) {
        rawValue = projectedElement.get(KEY_LABEL);
        if (fieldSchema.getType() == Schema.Type.ARRAY && rawValue != null) {
          rawValue = splitLabels(String.valueOf(rawValue));
        }
      } else {
        rawValue = findPropertyValue(propsByName, fieldName, consumedPropKeys);
      }

      Object avroValue = convertToAvroValue(rawValue, fieldSchema);
      rowBuilder.setField(fieldName, avroValue);
    }

    if (overflowCol != null && payloadSchema.getField(overflowCol) != null) {
      Map<String, Object> extraProps = new TreeMap<>();
      for (Map.Entry<String, Object> entry : propsByName.entrySet()) {
        if (!consumedPropKeys.contains(entry.getKey())) {
          extraProps.put(entry.getKey(), normalizeForJson(entry.getValue()));
        }
      }
      if (extraProps.isEmpty()) {
        rowBuilder.setField(overflowCol, null);
      } else {
        rowBuilder.setField(overflowCol, toJsonString(extraProps));
      }
    }

    return rowBuilder.build();
  }

  @Nullable
  private static Object findPropertyValue(
      Map<String, Object> propsByName, String fieldName, Set<String> consumedPropKeys) {
    if (propsByName.containsKey(fieldName)) {
      consumedPropKeys.add(fieldName);
      return propsByName.get(fieldName);
    }
    for (Map.Entry<String, Object> entry : propsByName.entrySet()) {
      if (entry.getKey().equalsIgnoreCase(fieldName)) {
        consumedPropKeys.add(entry.getKey());
        return entry.getValue();
      }
    }
    return null;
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
  static Object convertToAvroValue(@Nullable Object rawValue, Schema targetSchema) {
    if (rawValue == null) {
      return null;
    }

    if (targetSchema.getType() == Schema.Type.ARRAY) {
      Schema elemSchema = unwrapNullable(targetSchema.getElementType());
      List<Object> items = new ArrayList<>();
      if (rawValue instanceof Collection<?>) {
        for (Object item : (Collection<?>) rawValue) {
          items.add(convertScalarToAvroValue(item, elemSchema));
        }
      } else if (rawValue.getClass().isArray()) {
        int len = java.lang.reflect.Array.getLength(rawValue);
        for (int i = 0; i < len; i++) {
          items.add(convertScalarToAvroValue(java.lang.reflect.Array.get(rawValue, i), elemSchema));
        }
      } else {
        items.add(convertScalarToAvroValue(rawValue, elemSchema));
      }
      return items;
    }

    // For JSON fields, preserve multi-element lists/maps as JSON rather than unwrapping.
    if ("json".equals(targetSchema.getProp("logicalType"))) {
      Object normalized = normalizeForJson(rawValue);
      return (normalized instanceof String && isJsonLiteral((String) normalized))
          ? normalized
          : toJsonString(normalized);
    }

    // TinkerPop valueMap() wraps every vertex property value in a List; unwrap single-value lists.
    Object scalar = unwrapSingleValue(rawValue);
    return convertScalarToAvroValue(scalar, targetSchema);
  }

  @Nullable
  private static Object convertScalarToAvroValue(@Nullable Object value, Schema schema) {
    if (value == null) {
      return null;
    }

    if (schema.getLogicalType() instanceof LogicalTypes.Date) {
      LocalDate localDate = toLocalDate(value);
      return (int) localDate.toEpochDay();
    }
    if (schema.getLogicalType() instanceof LogicalTypes.TimestampMicros) {
      Instant instant = toInstant(value);
      return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1_000L;
    }
    if ("json".equals(schema.getProp("logicalType"))) {
      Object normalized = normalizeForJson(value);
      return (normalized instanceof String && isJsonLiteral((String) normalized))
          ? normalized
          : toJsonString(normalized);
    }
    if ("number".equals(schema.getProp("logicalType"))) {
      if (value instanceof BigDecimal) {
        return ((BigDecimal) value).toPlainString();
      }
      if (value instanceof BigInteger) {
        return value.toString();
      }
      return new BigDecimal(value.toString().trim()).toPlainString();
    }

    switch (schema.getType()) {
      case BOOLEAN:
        return toBoolean(value);
      case INT:
        return toLong(value).intValue();
      case LONG:
        return toLong(value);
      case FLOAT:
        return toFloat(value);
      case DOUBLE:
        return toDouble(value);
      case BYTES:
        return toByteBuffer(value);
      case STRING:
        return toStringValue(value);
      default:
        return value.toString();
    }
  }

  private static Boolean toBoolean(Object value) {
    if (value instanceof Boolean) {
      return (Boolean) value;
    }
    String s = value.toString().trim();
    if ("1".equals(s) || "true".equalsIgnoreCase(s)) {
      return Boolean.TRUE;
    }
    if ("0".equals(s) || "false".equalsIgnoreCase(s)) {
      return Boolean.FALSE;
    }
    return Boolean.parseBoolean(s);
  }

  private static Long toLong(Object value) {
    if (value instanceof Number) {
      return ((Number) value).longValue();
    }
    return Long.parseLong(value.toString().trim());
  }

  private static Float toFloat(Object value) {
    if (value instanceof Float) {
      return (Float) value;
    }
    if (value instanceof Number) {
      return ((Number) value).floatValue();
    }
    return Float.valueOf(normalizeSpecialFloat(value.toString().trim()));
  }

  private static Double toDouble(Object value) {
    if (value instanceof Double) {
      return (Double) value;
    }
    if (value instanceof Number) {
      return ((Number) value).doubleValue();
    }
    return Double.valueOf(normalizeSpecialFloat(value.toString().trim()));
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

  private static ByteBuffer toByteBuffer(Object value) {
    if (value instanceof ByteBuffer) {
      return ((ByteBuffer) value).duplicate();
    }
    if (value instanceof byte[]) {
      return ByteBuffer.wrap((byte[]) value);
    }
    String s = value.toString().trim();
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

  private static String toStringValue(Object value) {
    if (value instanceof Date) {
      return ((Date) value)
          .toInstant()
          .atOffset(ZoneOffset.UTC)
          .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }
    if (value instanceof Instant) {
      return ((Instant) value)
          .atOffset(ZoneOffset.UTC)
          .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }
    if (value instanceof ByteBuffer) {
      ByteBuffer dup = ((ByteBuffer) value).duplicate();
      byte[] bytes = new byte[dup.remaining()];
      dup.get(bytes);
      return Hex.encodeHexString(bytes);
    }
    if (value instanceof byte[]) {
      return Hex.encodeHexString((byte[]) value);
    }
    return value.toString();
  }

  private static LocalDate toLocalDate(Object value) {
    if (value instanceof LocalDate) {
      return (LocalDate) value;
    }
    if (value instanceof Date) {
      return ((Date) value).toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
    }
    if (value instanceof Instant) {
      return ((Instant) value).atOffset(ZoneOffset.UTC).toLocalDate();
    }
    String s = value.toString().trim();
    if (s.length() == 10 && s.charAt(4) == '-' && s.charAt(7) == '-') {
      return LocalDate.parse(s, DateTimeFormatter.ISO_LOCAL_DATE);
    }
    return toInstant(s).atOffset(ZoneOffset.UTC).toLocalDate();
  }

  private static Instant toInstant(Object value) {
    if (value instanceof Instant) {
      return (Instant) value;
    }
    if (value instanceof Date) {
      return ((Date) value).toInstant();
    }
    if (value instanceof OffsetDateTime) {
      return ((OffsetDateTime) value).toInstant();
    }
    if (value instanceof ZonedDateTime) {
      return ((ZonedDateTime) value).toInstant();
    }
    if (value instanceof LocalDate) {
      return ((LocalDate) value).atStartOfDay(ZoneOffset.UTC).toInstant();
    }
    String s = value.toString().trim();
    if (s.length() == 10 && s.charAt(4) == '-' && s.charAt(7) == '-') {
      return LocalDate.parse(s, DateTimeFormatter.ISO_LOCAL_DATE)
          .atStartOfDay(ZoneOffset.UTC)
          .toInstant();
    }
    return OffsetDateTime.parse(s, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
  }

  @Nullable
  private static Object unwrapSingleValue(@Nullable Object value) {
    if (value instanceof List<?>) {
      List<?> list = (List<?>) value;
      if (list.isEmpty()) {
        return null;
      }
      return list.size() == 1 ? list.get(0) : list;
    }
    return value;
  }

  @Nullable
  private static Object normalizeForJson(@Nullable Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof List<?>) {
      List<?> list = (List<?>) value;
      if (list.size() == 1) {
        return normalizeForJson(list.get(0));
      }
      List<Object> normalizedList = new ArrayList<>(list.size());
      for (Object item : list) {
        normalizedList.add(normalizeForJson(item));
      }
      return normalizedList;
    }
    if (value instanceof Collection<?>) {
      List<Object> normalizedList = new ArrayList<>();
      for (Object item : (Collection<?>) value) {
        normalizedList.add(normalizeForJson(item));
      }
      return normalizedList;
    }
    if (value instanceof Map<?, ?>) {
      Map<String, Object> normalizedMap = new TreeMap<>();
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        normalizedMap.put(String.valueOf(entry.getKey()), normalizeForJson(entry.getValue()));
      }
      return normalizedMap;
    }
    if (value instanceof Date) {
      return ((Date) value).toInstant().toString();
    }
    if (value instanceof Instant || value instanceof LocalDate) {
      return value.toString();
    }
    if (value instanceof byte[]) {
      return Base64.getEncoder().encodeToString((byte[]) value);
    }
    if (value instanceof ByteBuffer) {
      ByteBuffer dup = ((ByteBuffer) value).duplicate();
      byte[] bytes = new byte[dup.remaining()];
      dup.get(bytes);
      return Base64.getEncoder().encodeToString(bytes);
    }
    if (value instanceof Object[]) {
      return normalizeForJson(Arrays.asList((Object[]) value));
    }
    return value;
  }

  private static boolean isJsonLiteral(String s) {
    String trimmed = s.trim();
    return (trimmed.startsWith("{") && trimmed.endsWith("}"))
        || (trimmed.startsWith("[") && trimmed.endsWith("]"));
  }

  private static String toJsonString(Object obj) {
    try {
      return JSON_MAPPER.writeValueAsString(obj);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to serialize Neptune property value to JSON", e);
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
}
