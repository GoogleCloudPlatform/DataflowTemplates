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

import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapping;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider.Type;
import com.google.common.collect.ImmutableMap;

/**
 * Provides unified Avro type mappings for Amazon Neptune Property Graph datatypes per {@code
 * neptune_datatype_mapping_matrix.csv}, plus helper translation from target Spanner types (both
 * GoogleSQL and PostgreSQL dialects) for DDL-driven hybrid schema projection.
 */
public final class NeptuneMappingsProvider {

  private static final ImmutableMap<String, UnifiedTypeMapping> MAPPING =
      ImmutableMap.<String, UnifiedTypeMapping>builder()
          // Numeric Types (Property Graph & Neptune Analytics)
          .put("BYTE", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("SHORT", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("INT", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("INTEGER", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("LONG", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("UNSIGNEDBYTE", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("UNSIGNEDSHORT", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("UNSIGNEDINT", UnifiedMappingProvider.getMapping(Type.LONG))
          .put("UNSIGNEDLONG", UnifiedMappingProvider.getMapping(Type.NUMBER))
          .put("FLOAT", UnifiedMappingProvider.getMapping(Type.FLOAT))
          .put("DOUBLE", UnifiedMappingProvider.getMapping(Type.DOUBLE))
          .put("BIGINTEGER", UnifiedMappingProvider.getMapping(Type.NUMBER))
          .put("BIGDECIMAL", UnifiedMappingProvider.getMapping(Type.NUMBER))
          // Boolean Types
          .put("BOOL", UnifiedMappingProvider.getMapping(Type.BOOLEAN))
          .put("BOOLEAN", UnifiedMappingProvider.getMapping(Type.BOOLEAN))
          // Character/String, Spatial, Network, Identifier & System Types
          .put("STRING", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("CHAR", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("UUID", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("~ID", UnifiedMappingProvider.getMapping(Type.STRING))
          .put(":ID", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("~LABEL", UnifiedMappingProvider.getMapping(Type.STRING))
          .put(":LABEL", UnifiedMappingProvider.getMapping(Type.STRING))
          .put(":TYPE", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("~FROM", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("~TO", UnifiedMappingProvider.getMapping(Type.STRING))
          .put(":START_ID", UnifiedMappingProvider.getMapping(Type.STRING))
          .put(":END_ID", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("POINT", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("INETADDRESS", UnifiedMappingProvider.getMapping(Type.STRING))
          // Binary/LOB Types
          .put("BYTEBUFFER", UnifiedMappingProvider.getMapping(Type.BYTES))
          .put("BYTES", UnifiedMappingProvider.getMapping(Type.BYTES))
          // Temporal Types
          .put("DATE", UnifiedMappingProvider.getMapping(Type.TIMESTAMP))
          .put("DATETIME", UnifiedMappingProvider.getMapping(Type.TIMESTAMP))
          .put("LOCALDATE", UnifiedMappingProvider.getMapping(Type.DATE))
          .put("LOCALDATETIME", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("TIME", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("LOCALTIME", UnifiedMappingProvider.getMapping(Type.STRING))
          .put("DURATION", UnifiedMappingProvider.getMapping(Type.STRING))
          // Array/Collection & JSON Types
          .put("BOOL[]", UnifiedMappingProvider.getArrayMapping(Type.BOOLEAN))
          .put("BOOLEAN[]", UnifiedMappingProvider.getArrayMapping(Type.BOOLEAN))
          .put("BYTE[]", UnifiedMappingProvider.getArrayMapping(Type.LONG))
          .put("SHORT[]", UnifiedMappingProvider.getArrayMapping(Type.LONG))
          .put("INT[]", UnifiedMappingProvider.getArrayMapping(Type.LONG))
          .put("INTEGER[]", UnifiedMappingProvider.getArrayMapping(Type.LONG))
          .put("LONG[]", UnifiedMappingProvider.getArrayMapping(Type.LONG))
          .put("FLOAT[]", UnifiedMappingProvider.getArrayMapping(Type.FLOAT))
          .put("VECTOR", UnifiedMappingProvider.getArrayMapping(Type.FLOAT))
          .put("DOUBLE[]", UnifiedMappingProvider.getArrayMapping(Type.DOUBLE))
          .put("STRING[]", UnifiedMappingProvider.getArrayMapping(Type.STRING))
          .put("SET", UnifiedMappingProvider.getArrayMapping(Type.STRING))
          .put("DATE[]", UnifiedMappingProvider.getArrayMapping(Type.TIMESTAMP))
          .put("DATETIME[]", UnifiedMappingProvider.getArrayMapping(Type.TIMESTAMP))
          .put("LOCALDATE[]", UnifiedMappingProvider.getArrayMapping(Type.DATE))
          .put("BIGDECIMAL[]", UnifiedMappingProvider.getArrayMapping(Type.NUMBER))
          .put("BYTES[]", UnifiedMappingProvider.getArrayMapping(Type.BYTES))
          .put("JSON[]", UnifiedMappingProvider.getArrayMapping(Type.JSON))
          .put("LIST", UnifiedMappingProvider.getMapping(Type.JSON))
          .put("MAP", UnifiedMappingProvider.getMapping(Type.JSON))
          .put("ANY", UnifiedMappingProvider.getMapping(Type.JSON))
          .put("JSON", UnifiedMappingProvider.getMapping(Type.JSON))
          .put("VERTEXPROPERTY", UnifiedMappingProvider.getMapping(Type.JSON))
          .put("NULL", UnifiedMappingProvider.getMapping(Type.STRING))
          .build();

  /** Returns the immutable mapping from uppercase Neptune type names to unified Avro mappings. */
  public static ImmutableMap<String, UnifiedTypeMapping> getMapping() {
    return MAPPING;
  }

  /**
   * Maps a target Cloud Spanner column {@link com.google.cloud.teleport.v2.spanner.type.Type} (for
   * either GoogleSQL or PostgreSQL dialect) to the canonical Neptune Property Graph source type
   * name used to construct the static Avro {@code SourceTableSchema}.
   */
  public static String spannerTypeToNeptuneSourceType(
      com.google.cloud.teleport.v2.spanner.type.Type spannerType) {
    switch (spannerType.getCode()) {
      case BOOL:
      case PG_BOOL:
        return "BOOL";
      case INT64:
      case PG_INT8:
        return "LONG";
      case FLOAT32:
      case PG_FLOAT4:
        return "FLOAT";
      case FLOAT64:
      case PG_FLOAT8:
        return "DOUBLE";
      case NUMERIC:
      case PG_NUMERIC:
        return "BIGDECIMAL";
      case STRING:
      case PG_VARCHAR:
      case PG_TEXT:
        return "STRING";
      case UUID:
      case PG_UUID:
        return "UUID";
      case BYTES:
      case PG_BYTEA:
        return "BYTES";
      case DATE:
      case PG_DATE:
        return "LOCALDATE";
      case TIMESTAMP:
      case PG_TIMESTAMPTZ:
      case PG_COMMIT_TIMESTAMP:
        return "DATETIME";
      case JSON:
      case PG_JSONB:
        return "JSON";
      case ARRAY:
      case PG_ARRAY:
        return spannerArrayElementToNeptuneSourceType(spannerType.getArrayElementType());
      default:
        return "STRING";
    }
  }

  private static String spannerArrayElementToNeptuneSourceType(
      com.google.cloud.teleport.v2.spanner.type.Type elementType) {
    switch (elementType.getCode()) {
      case BOOL:
      case PG_BOOL:
        return "BOOL[]";
      case INT64:
      case PG_INT8:
        return "LONG[]";
      case FLOAT32:
      case PG_FLOAT4:
        return "FLOAT[]";
      case FLOAT64:
      case PG_FLOAT8:
        return "DOUBLE[]";
      case NUMERIC:
      case PG_NUMERIC:
        return "BIGDECIMAL[]";
      case STRING:
      case PG_VARCHAR:
      case PG_TEXT:
      case UUID:
      case PG_UUID:
        return "STRING[]";
      case BYTES:
      case PG_BYTEA:
        return "BYTES[]";
      case DATE:
      case PG_DATE:
        return "LOCALDATE[]";
      case TIMESTAMP:
      case PG_TIMESTAMPTZ:
      case PG_COMMIT_TIMESTAMP:
        return "DATETIME[]";
      case JSON:
      case PG_JSONB:
        return "JSON[]";
      default:
        return "STRING[]";
    }
  }

  private NeptuneMappingsProvider() {}
}
