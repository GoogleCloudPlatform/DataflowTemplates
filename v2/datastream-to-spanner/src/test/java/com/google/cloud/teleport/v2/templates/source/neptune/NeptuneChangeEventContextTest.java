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

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import java.io.IOException;
import java.util.Map;
import org.json.JSONObject;
import org.junit.Test;

/** Unit tests for {@link NeptuneChangeEventContext}. */
public final class NeptuneChangeEventContextTest {

  private JsonNode getJsonNode(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    return mapper.readTree(json);
  }

  private Ddl buildPersonDdl(Dialect dialect) {
    Ddl.Builder builder = Ddl.builder(dialect);
    if (dialect == Dialect.POSTGRESQL) {
      return builder
          .createTable("Person")
          .column("neptune_id")
          .pgVarchar()
          .max()
          .notNull()
          .endColumn()
          .column("name")
          .pgVarchar()
          .max()
          .endColumn()
          .column("age")
          .pgInt8()
          .endColumn()
          .primaryKey()
          .asc("neptune_id")
          .end()
          .endTable()
          .createTable("shadow_Person")
          .column("neptune_id")
          .pgVarchar()
          .max()
          .notNull()
          .endColumn()
          .column("timestamp")
          .pgInt8()
          .endColumn()
          .column("commit_num")
          .pgInt8()
          .endColumn()
          .column("op_num")
          .pgInt8()
          .endColumn()
          .primaryKey()
          .asc("neptune_id")
          .end()
          .endTable()
          .build();
    }
    return builder
        .createTable("Person")
        .column("neptune_id")
        .string()
        .max()
        .notNull()
        .endColumn()
        .column("name")
        .string()
        .max()
        .endColumn()
        .column("age")
        .int64()
        .endColumn()
        .primaryKey()
        .asc("neptune_id")
        .end()
        .endTable()
        .createTable("shadow_Person")
        .column("neptune_id")
        .string()
        .max()
        .notNull()
        .endColumn()
        .column("timestamp")
        .int64()
        .endColumn()
        .column("commit_num")
        .int64()
        .endColumn()
        .column("op_num")
        .int64()
        .endColumn()
        .primaryKey()
        .asc("neptune_id")
        .end()
        .endTable()
        .build();
  }

  @Test
  public void testGenerateShadowAndDataMutationGoogleSql() throws Exception {
    Ddl ddl = buildPersonDdl(Dialect.GOOGLE_STANDARD_SQL);
    JSONObject event = new JSONObject();
    event.put(Constants.EVENT_SOURCE_TYPE_KEY, "neptune");
    event.put(Constants.EVENT_TABLE_NAME_KEY, "Person");
    event.put(Constants.EVENT_CHANGE_TYPE_KEY, Constants.INSERT_EVENT);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY, 1796655221L);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY, 1L);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY, 5L);
    event.put("neptune_id", "v-1");
    event.put("name", "Diana");
    event.put("age", 34L);

    ChangeEventContext ctx =
        new NeptuneDsToSpSourceConnector()
            .createChangeEventContext(getJsonNode(event.toString()), ddl, ddl, "shadow_");

    assertThat(ctx, instanceOf(NeptuneChangeEventContext.class));
    assertEquals("shadow_Person", ctx.getShadowTable());

    Mutation dataMutation = ctx.getDataMutation();
    assertEquals(Mutation.Op.INSERT_OR_UPDATE, dataMutation.getOperation());
    assertEquals(Value.string("Diana"), dataMutation.asMap().get("name"));
    assertEquals(Value.int64(34L), dataMutation.asMap().get("age"));

    Mutation shadowMutation = ctx.getShadowTableMutation();
    Map<String, Value> shadowMap = shadowMutation.asMap();
    assertEquals(Value.string("v-1"), shadowMap.get("neptune_id"));
    assertEquals(Value.int64(1796655221L), shadowMap.get("timestamp"));
    assertEquals(Value.int64(1L), shadowMap.get("commit_num"));
    assertEquals(Value.int64(5L), shadowMap.get("op_num"));
  }

  @Test
  public void testGenerateShadowMutationPostgresDialectAndNullSequenceFallback() throws Exception {
    Ddl ddl = buildPersonDdl(Dialect.POSTGRESQL);
    JSONObject event = new JSONObject();
    event.put(Constants.EVENT_SOURCE_TYPE_KEY, "neptune");
    event.put(Constants.EVENT_TABLE_NAME_KEY, "Person");
    event.put(Constants.EVENT_CHANGE_TYPE_KEY, Constants.DELETE_EVENT);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY, 1796655300L);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY, JSONObject.NULL);
    event.put(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY, JSONObject.NULL);
    event.put("neptune_id", "v-1");

    ChangeEventContext ctx =
        new NeptuneDsToSpSourceConnector()
            .createChangeEventContext(getJsonNode(event.toString()), ddl, ddl, "shadow_");

    assertEquals(Mutation.Op.DELETE, ctx.getDataMutation().getOperation());
    Map<String, Value> shadowMap = ctx.getShadowTableMutation().asMap();
    assertEquals(Value.int64(1796655300L), shadowMap.get("timestamp"));
    assertEquals(Value.int64(-1L), shadowMap.get("commit_num"));
    assertEquals(Value.int64(-1L), shadowMap.get("op_num"));
  }
}
