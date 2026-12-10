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
package com.google.cloud.teleport.v2.source.oracle;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import org.apache.avro.Schema;
import org.junit.Test;

/** Unit tests for {@link OracleSrcToSpSourceConnector}. */
public class OracleSrcToSpSourceConnectorTest {

  @Test
  public void testGetTypeMapping() {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    assertThat(connector.getTypeMapping().get("TIMESTAMP"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH TIME ZONE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH LOCAL TIME ZONE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("DATE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP));
  }

  @Test
  public void testMultiColumnTimestampNanoSourceTableSchema() {
    OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("events")
            .addSourceColumnNameToSourceColumnType(
                "ts1", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "ts2", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tstz1", new SourceColumnType("TIMESTAMP WITH TIME ZONE", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tsltz1",
                new SourceColumnType("TIMESTAMP WITH LOCAL TIME ZONE", new Long[] {9L}, null))
            .setEstimatedRowSize(0L)
            .build();

    Schema payloadSchema = tableSchema.avroSchema().getField("payload").schema();
    for (String col : new String[] {"ts1", "ts2", "tstz1", "tsltz1"}) {
      Schema nonNullSchema =
          payloadSchema.getField(col).schema().getTypes().stream()
              .filter(s -> s.getType() != Schema.Type.NULL)
              .findFirst()
              .orElseThrow();
      assertThat(nonNullSchema).isEqualTo(TimestampNano.SCHEMA);
    }
  }
}
