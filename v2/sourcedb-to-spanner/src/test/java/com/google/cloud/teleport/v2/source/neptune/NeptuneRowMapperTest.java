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

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.source.neptune.NeptuneTableSpec.EntityKind;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.avro.GenericRecordTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.spanner.type.Type;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link NeptuneRowMapper} and DDL-driven hybrid schema conversion to Cloud Spanner
 * values for both GoogleSQL and PostgreSQL dialects.
 */
@RunWith(JUnit4.class)
public class NeptuneRowMapperTest {

  private static final SourceSchemaReference SCHEMA_REF =
      SourceSchemaReference.ofNeptune(
          NeptuneSchemaReference.builder().setGraphName("test_graph").setHost("localhost").build());

  @Test
  public void testHybridVertexMapping_GoogleSqlAllTypesAndOverflow() throws Exception {
    Ddl ddl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("Person")
            .column("id")
            .string()
            .max()
            .notNull()
            .endColumn()
            .column("label")
            .array(Type.string())
            .endColumn()
            .column("active")
            .bool()
            .endColumn()
            .column("age")
            .int64()
            .endColumn()
            .column("score_f32")
            .float32()
            .endColumn()
            .column("score_f64")
            .float64()
            .endColumn()
            .column("unsigned_big")
            .numeric()
            .endColumn()
            .column("birth_date")
            .date()
            .endColumn()
            .column("created_at")
            .timestamp()
            .endColumn()
            .column("raw_bytes")
            .bytes()
            .max()
            .endColumn()
            .column("tags")
            .array(Type.string())
            .endColumn()
            .column("embedding")
            .parseType("ARRAY<FLOAT32>(vector_length=>3)")
            .endColumn()
            .column("absent_col")
            .string()
            .max()
            .endColumn()
            .column("properties")
            .json()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ISchemaMapper mapper = new IdentityMapper(ddl);
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    NeptuneTableSpec spec =
        NeptuneSchemaDiscovery.buildHybridTableSpec("Person", ddl, mapper, config);
    assertThat(spec.entityKind()).isEqualTo(EntityKind.VERTEX);
    assertThat(spec.overflowPropertiesColumnName()).isEqualTo("properties");

    Map<Object, Object> props = new LinkedHashMap<>();
    props.put("active", List.of(true));
    props.put("age", List.of((short) 42));
    props.put("score_f32", List.of("INF"));
    props.put("score_f64", List.of(3.14159));
    props.put("unsigned_big", List.of("18446744073709551615"));
    props.put("birth_date", List.of("0001-01-01"));
    props.put(
        "created_at", List.of(java.util.Date.from(Instant.parse("2026-12-07T04:28:08.123Z"))));
    props.put("raw_bytes", List.of("SGVsbG8=")); // Base64 "Hello"
    props.put("tags", Arrays.asList("vip", "beta"));
    props.put("embedding", Arrays.asList(0.1f, -0.5f, 1.0f));
    // Extra schemaless properties -> should pack into "properties" JSON column
    props.put("nickname", List.of("Ace"));
    props.put("extra_rank", List.of(7));

    Map<String, Object> projected = new LinkedHashMap<>();
    projected.put(NeptuneRowMapper.KEY_ID, "v-1");
    projected.put(NeptuneRowMapper.KEY_LABEL, "Person::Employee");
    projected.put(NeptuneRowMapper.KEY_PROPS, props);

    NeptuneRowMapper rowMapper = new NeptuneRowMapper(SCHEMA_REF, spec);
    SourceRow row = rowMapper.map(projected, 1_700_000_000_000_000L);

    // Verify GCS Avro record can be built without error (gcs-spanner-dv compatibility)
    GenericRecord gcsRecord = row.toGcsRecord();
    assertThat(gcsRecord.get("tableName").toString()).isEqualTo("Person");

    GenericRecordTypeConvertor convertor = new GenericRecordTypeConvertor(mapper, "", null, null);
    Map<String, Value> spannerValues = convertor.transformChangeEvent(row.getPayload(), "Person");

    assertThat(spannerValues.get("id")).isEqualTo(Value.string("v-1"));
    assertThat(spannerValues.get("label"))
        .isEqualTo(Value.stringArray(Arrays.asList("Person", "Employee")));
    assertThat(spannerValues.get("active")).isEqualTo(Value.bool(true));
    assertThat(spannerValues.get("age")).isEqualTo(Value.int64(42L));
    assertThat(spannerValues.get("score_f32")).isEqualTo(Value.float32(Float.POSITIVE_INFINITY));
    assertThat(spannerValues.get("score_f64")).isEqualTo(Value.float64(3.14159));
    assertThat(spannerValues.get("unsigned_big"))
        .isEqualTo(Value.numeric(new BigDecimal("18446744073709551615.000000000")));
    assertThat(spannerValues.get("birth_date"))
        .isEqualTo(Value.date(Date.fromYearMonthDay(1, 1, 1)));
    assertThat(spannerValues.get("created_at"))
        .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2026-12-07T04:28:08.123Z")));
    assertThat(spannerValues.get("raw_bytes")).isEqualTo(Value.bytes(ByteArray.copyFrom("Hello")));
    assertThat(spannerValues.get("tags"))
        .isEqualTo(Value.stringArray(Arrays.asList("vip", "beta")));
    assertThat(spannerValues.get("embedding"))
        .isEqualTo(Value.float32Array(new float[] {0.1f, -0.5f, 1.0f}));
    assertThat(spannerValues.get("absent_col")).isEqualTo(Value.string(null));
    assertThat(spannerValues.get("properties"))
        .isEqualTo(Value.json("{\"extra_rank\":7,\"nickname\":\"Ace\"}"));
  }

  @Test
  public void testHybridEdgeMapping_PostgreSqlDialectWithArraysAndJsonbOverflow() throws Exception {
    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("KNOWS")
            .column("id")
            .pgVarchar()
            .notNull()
            .endColumn()
            .column("from_id")
            .pgVarchar()
            .notNull()
            .endColumn()
            .column("to_id")
            .pgVarchar()
            .notNull()
            .endColumn()
            .column("since")
            .pgInt8()
            .endColumn()
            .column("weights")
            .type(Type.pgArray(Type.pgFloat4()))
            .endColumn()
            .column("labels_arr")
            .type(Type.pgArray(Type.pgVarchar()))
            .endColumn()
            .column("event_dates")
            .type(Type.pgArray(Type.pgDate()))
            .endColumn()
            .column("properties")
            .pgJsonb()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ISchemaMapper mapper = new IdentityMapper(pgDdl);
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    NeptuneTableSpec spec =
        NeptuneSchemaDiscovery.buildHybridTableSpec("KNOWS", pgDdl, mapper, config);
    // Auto-detected as EDGE because both from_id and to_id exist in DDL.
    assertThat(spec.entityKind()).isEqualTo(EntityKind.EDGE);

    Map<Object, Object> props = new LinkedHashMap<>();
    props.put("since", 2021);
    props.put("weights", Arrays.asList(0.25f, 0.75f));
    props.put("labels_arr", Arrays.asList("friend", "colleague"));
    props.put("event_dates", Arrays.asList("0001-01-01", "2026-12-07"));
    props.put("source_system", "crm");

    Map<String, Object> projected = new LinkedHashMap<>();
    projected.put(NeptuneRowMapper.KEY_ID, "e-100");
    projected.put(NeptuneRowMapper.KEY_LABEL, "KNOWS");
    projected.put(NeptuneRowMapper.KEY_FROM, "v-1");
    projected.put(NeptuneRowMapper.KEY_TO, "v-2");
    projected.put(NeptuneRowMapper.KEY_PROPS, props);

    SourceRow row = new NeptuneRowMapper(SCHEMA_REF, spec).map(projected, 1_700_000_000_000_000L);
    GenericRecordTypeConvertor convertor = new GenericRecordTypeConvertor(mapper, "", null, null);
    Map<String, Value> spannerValues = convertor.transformChangeEvent(row.getPayload(), "KNOWS");

    assertThat(spannerValues.get("id")).isEqualTo(Value.string("e-100"));
    assertThat(spannerValues.get("from_id")).isEqualTo(Value.string("v-1"));
    assertThat(spannerValues.get("to_id")).isEqualTo(Value.string("v-2"));
    assertThat(spannerValues.get("since")).isEqualTo(Value.int64(2021L));
    assertThat(spannerValues.get("weights"))
        .isEqualTo(Value.float32Array(new float[] {0.25f, 0.75f}));
    assertThat(spannerValues.get("labels_arr"))
        .isEqualTo(Value.stringArray(Arrays.asList("friend", "colleague")));
    assertThat(spannerValues.get("event_dates"))
        .isEqualTo(
            Value.dateArray(
                Arrays.asList(Date.fromYearMonthDay(1, 1, 1), Date.fromYearMonthDay(2026, 12, 7))));
    assertThat(spannerValues.get("properties"))
        .isEqualTo(Value.pgJsonb("{\"source_system\":\"crm\"}"));
  }
}
