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
import static org.junit.Assert.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.datastream.v1.model.MysqlSourceConfig;
import com.google.api.services.datastream.v1.model.SourceConfig;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventConvertorTest;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import java.io.IOException;
import org.json.JSONObject;
import org.junit.Test;

/** Unit tests for {@link NeptuneDsToSpSourceConnector}. */
public final class NeptuneDsToSpSourceConnectorTest {

  private final NeptuneDsToSpSourceConnector connector = new NeptuneDsToSpSourceConnector();

  private JsonNode getJsonNode(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    return mapper.readTree(json);
  }

  @Test
  public void testGetSourceType() {
    assertEquals("neptune", connector.getSourceType());
  }

  @Test
  public void testMatchesSourceConfigAlwaysFalse() {
    SourceConfig mysqlConfig = new SourceConfig().setMysqlSourceConfig(new MysqlSourceConfig());
    assertFalse(connector.matchesSourceConfig(mysqlConfig));
    assertFalse(connector.matchesSourceConfig(new SourceConfig()));
  }

  @Test
  public void testGetSortOrder() {
    assertEquals(
        NeptuneDsToSpSourceConnector.NEPTUNE_SORT_ORDER,
        connector.getSortOrder(Dialect.GOOGLE_STANDARD_SQL));
    assertEquals(
        NeptuneDsToSpSourceConnector.NEPTUNE_SORT_ORDER_PG_DIALECT,
        connector.getSortOrder(Dialect.POSTGRESQL));
  }

  @Test
  public void testCreateChangeEventContext() throws Exception {
    Ddl ddl = ChangeEventConvertorTest.getTestDdl();
    JSONObject changeEvent = ChangeEventConvertorTest.getTestChangeEvent("Users2");
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY, 1796655221L);
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY, 1L);
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY, 7L);
    changeEvent.put(Constants.EVENT_SOURCE_TYPE_KEY, "neptune");

    ChangeEventContext context =
        connector.createChangeEventContext(
            getJsonNode(changeEvent.toString()), ddl, ddl, "shadow_");

    assertThat(context, instanceOf(NeptuneChangeEventContext.class));
  }

  @Test
  public void testCreateChangeEventSequenceFromChangeEventContext() throws Exception {
    Ddl ddl = ChangeEventConvertorTest.getTestDdl();
    JSONObject changeEvent = ChangeEventConvertorTest.getTestChangeEvent("Users2");
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY, 1796655221L);
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY, 2L);
    changeEvent.put(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY, 5L);
    changeEvent.put(Constants.EVENT_SOURCE_TYPE_KEY, "neptune");

    ChangeEventContext context =
        connector.createChangeEventContext(
            getJsonNode(changeEvent.toString()), ddl, ddl, "shadow_");
    ChangeEventSequence sequence =
        connector.createChangeEventSequenceFromChangeEventContext(context);

    assertThat(sequence, instanceOf(NeptuneChangeEventSequence.class));
    NeptuneChangeEventSequence neptuneSeq = (NeptuneChangeEventSequence) sequence;
    assertEquals(Long.valueOf(1796655221L), neptuneSeq.getTimestamp());
    assertEquals(Long.valueOf(2L), neptuneSeq.getCommitNum());
    assertEquals(Long.valueOf(5L), neptuneSeq.getOpNum());
  }

  @Test
  public void testCreateChangeEventSequenceFromShadowTableWithSql() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl =
        Ddl.builder()
            .createTable("shadow_Person")
            .column("neptune_id")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("neptune_id")
            .end()
            .endTable()
            .build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_Person");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of("v-1"));
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY))
        .thenReturn("commit_num");
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY))
        .thenReturn("op_num");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(1796655221L);
    when(mockRow.getLong("commit_num")).thenReturn(1L);
    when(mockRow.getLong("op_num")).thenReturn(5L);

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getCurrentRowAsStruct()).thenReturn(mockRow);
    when(transactionContext.executeQuery(any(Statement.class))).thenReturn(mockResultSet);

    ChangeEventSequence sequence =
        connector.createChangeEventSequenceFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ true);

    assertThat(sequence, instanceOf(NeptuneChangeEventSequence.class));
    NeptuneChangeEventSequence neptuneSeq = (NeptuneChangeEventSequence) sequence;
    assertEquals(Long.valueOf(1L), neptuneSeq.getCommitNum());
    assertEquals(Long.valueOf(5L), neptuneSeq.getOpNum());
  }

  @Test
  public void testCreateChangeEventSequenceFromShadowTableDirectRead() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_Person");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of("v-1"));
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY))
        .thenReturn("commit_num");
    when(mockContext.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY))
        .thenReturn("op_num");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(1796655221L);
    when(mockRow.getLong("commit_num")).thenReturn(3L);
    when(mockRow.getLong("op_num")).thenReturn(9L);

    when(transactionContext.readRow(any(), any(), any())).thenReturn(mockRow);

    ChangeEventSequence sequence =
        connector.createChangeEventSequenceFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertThat(sequence, instanceOf(NeptuneChangeEventSequence.class));
    NeptuneChangeEventSequence neptuneSeq = (NeptuneChangeEventSequence) sequence;
    assertEquals(Long.valueOf(3L), neptuneSeq.getCommitNum());
    assertEquals(Long.valueOf(9L), neptuneSeq.getOpNum());
  }
}
