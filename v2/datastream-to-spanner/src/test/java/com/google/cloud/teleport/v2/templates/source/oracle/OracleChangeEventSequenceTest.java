/*
 * Copyright (C) 2021 Google LLC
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
package com.google.cloud.teleport.v2.templates.source.oracle;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.SortKeys;
import java.io.IOException;
import java.util.Arrays;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;

/** Unit tests for testing change event comparison logic in Oracle database. */
public final class OracleChangeEventSequenceTest {

  private final long previousEventTimestamp = 1615159727L;

  private final long eventTimestamp = 1615159728L;

  private JsonNode getJsonNode(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    return mapper.readTree(json);
  }

  private static OracleChangeEventSequence withSortKeys(
      long timestamp, long scn, String sortKeysJson) {
    return new OracleChangeEventSequence(timestamp, scn, SortKeys.parse(sortKeysJson));
  }

  @Test
  public void canOrderBasedOnTimestamp() {
    OracleChangeEventSequence oldEvent = new OracleChangeEventSequence(previousEventTimestamp, 2L);
    OracleChangeEventSequence newEvent = new OracleChangeEventSequence(eventTimestamp, 2L);

    assertTrue(oldEvent.compareTo(newEvent) < 0);
    assertTrue(newEvent.compareTo(oldEvent) > 0);
  }

  @Test
  public void canOrderBasedOnScn() {
    OracleChangeEventSequence oldEvent = new OracleChangeEventSequence(eventTimestamp, 2L);
    OracleChangeEventSequence newEvent = new OracleChangeEventSequence(eventTimestamp, 3L);

    assertTrue(oldEvent.compareTo(newEvent) < 0);
    assertTrue(newEvent.compareTo(oldEvent) > 0);
  }

  @Test
  public void canOrderDumpEventAndCDCEventAtSameTimestamp() {
    OracleChangeEventSequence dumpEvent = new OracleChangeEventSequence(eventTimestamp, -1L);
    OracleChangeEventSequence cdcEvent = new OracleChangeEventSequence(eventTimestamp, 3L);

    assertTrue(dumpEvent.compareTo(cdcEvent) < 0);
    assertTrue(cdcEvent.compareTo(dumpEvent) > 0);
  }

  @Test
  public void sortKeysOrderLogMinerIntraTransactionEventsByScnSqn() {
    // Same (timestamp, scn) with LogMiner RSID_V2 string; scn_sqn (index 3) orders INSERT < UPDATE
    // < DELETE. Numeric ordering ensures 10 > 2.
    OracleChangeEventSequence insert =
        withSortKeys(
            eventTimestamp, 2299408374L, "[1615159728000,2299408374,\"0xffffff.ffffffff.ffff\",2]");
    OracleChangeEventSequence update =
        withSortKeys(
            eventTimestamp,
            2299408374L,
            "[1615159728000,2299408374,\"0xffffff.ffffffff.ffff\",10]");
    OracleChangeEventSequence delete =
        withSortKeys(
            eventTimestamp,
            2299408374L,
            "[1615159728000,2299408374,\"0xffffff.ffffffff.ffff\",11]");

    assertTrue(insert.compareTo(update) < 0);
    assertTrue(update.compareTo(delete) < 0);
    assertTrue(delete.compareTo(insert) > 0);
  }

  @Test
  public void sortKeysOrderLogMinerLegacyHexRsIdAndSsn() {
    // Legacy LogMiner sort_keys carry padded/spaced hex rs_id and ssn.
    OracleChangeEventSequence olderRsId =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\" 0x000c58.00571deb.01cc \",0]");
    OracleChangeEventSequence newerRsId =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\" 0x000c58.00571e2b.0184 \",0]");
    OracleChangeEventSequence sameRsIdHigherSsn =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"0x000c58.00571e2b.0184\",1]");
    OracleChangeEventSequence unpaddedSameRsId =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"0xc58.571E2B.184\",1]");

    assertTrue(olderRsId.compareTo(newerRsId) < 0);
    assertTrue(newerRsId.compareTo(sameRsIdHigherSsn) < 0);
    assertEquals(0, sameRsIdHigherSsn.compareTo(unpaddedSameRsId));
  }

  @Test
  public void sortKeysOrderLogMinerBackfillBeforeCdcAtSameScn() {
    OracleChangeEventSequence emptyBackfill =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"\",0]");
    OracleChangeEventSequence zeroRbaBackfill =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"0x0.0.0\",0]");
    OracleChangeEventSequence paddedZeroRbaBackfill =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"0x000000.00000000.0000\",0]");
    OracleChangeEventSequence cdc =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\" 0x000001.00000001.0001 \",0]");

    assertEquals(0, emptyBackfill.compareTo(zeroRbaBackfill));
    assertEquals(0, zeroRbaBackfill.compareTo(paddedZeroRbaBackfill));
    assertTrue(emptyBackfill.compareTo(cdc) < 0);
    assertTrue(zeroRbaBackfill.compareTo(cdc) < 0);
    assertTrue(cdc.compareTo(emptyBackfill) > 0);
  }

  @Test
  public void sortKeysOrderOblpAndSixLongLogMinerArrays() {
    // OBLP: [ts_ms, scn, sub_scn, ssn], with -1 for backfill.
    OracleChangeEventSequence oblpBackfill =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,-1,0]");
    OracleChangeEventSequence oblpInsert =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,0,0]");
    OracleChangeEventSequence oblpUpdate =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,1,0]");
    OracleChangeEventSequence oblpDelete =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,1,1]");

    assertTrue(oblpBackfill.compareTo(oblpInsert) < 0);
    assertTrue(oblpInsert.compareTo(oblpUpdate) < 0);
    assertTrue(oblpUpdate.compareTo(oblpDelete) < 0);

    // 6-long numeric LogMiner sort_keys: [ts_ms, scn, rsid_seq, rsid_block, rsid_offset, ssn].
    OracleChangeEventSequence sixLong1 =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,17,34,51,1]");
    OracleChangeEventSequence sixLong2 =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,17,34,51,2]");
    assertTrue(sixLong1.compareTo(sixLong2) < 0);
  }

  @Test
  public void sortKeysPreserveSubSecondTimestampPrecision() {
    // Both events share second-precision timestamp 1615159728, but sort_keys[0] carries ms.
    OracleChangeEventSequence earlierMs =
        withSortKeys(eventTimestamp, 200L, "[1615159728100,200,0,0]");
    OracleChangeEventSequence laterMs =
        withSortKeys(eventTimestamp, 100L, "[1615159728900,100,0,0]");

    assertTrue(earlierMs.compareTo(laterMs) < 0);
    assertTrue(laterMs.compareTo(earlierMs) > 0);
  }

  @Test
  public void missingSortKeysFallsBackToTimestampAndScn() {
    OracleChangeEventSequence withoutSortKeys = new OracleChangeEventSequence(eventTimestamp, 100L);
    OracleChangeEventSequence newerScnWithSortKeys =
        withSortKeys(eventTimestamp, 101L, "[1615159728000,101,\"0xffffff.ffffffff.ffff\",1]");
    OracleChangeEventSequence sameScnWithSortKeys =
        withSortKeys(eventTimestamp, 100L, "[1615159728000,100,\"0xffffff.ffffffff.ffff\",1]");
    OracleChangeEventSequence olderScnWithSortKeys =
        withSortKeys(eventTimestamp, 99L, "[1615159728000,99,\"0xffffff.ffffffff.ffff\",5]");

    assertTrue(withoutSortKeys.compareTo(newerScnWithSortKeys) < 0);
    assertEquals(0, withoutSortKeys.compareTo(sameScnWithSortKeys));
    assertTrue(withoutSortKeys.compareTo(olderScnWithSortKeys) > 0);
  }

  @Test
  public void testCreateFromChangeEventWithSortKeysArrayAndString() throws Exception {
    JSONObject arrayJson = new JSONObject();
    arrayJson.put(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY, eventTimestamp);
    arrayJson.put(OracleDsToSpSourceConnector.ORACLE_SCN_KEY, 2299408374L);
    arrayJson.put(
        SortKeys.SORT_KEYS_KEY,
        new JSONArray("[1615159728000,2299408374,\"0xffffff.ffffffff.ffff\",51]"));

    ChangeEventContext arrayCtx = mock(ChangeEventContext.class);
    when(arrayCtx.getChangeEvent()).thenReturn(getJsonNode(arrayJson.toString()));

    OracleChangeEventSequence fromArray = OracleChangeEventSequence.createFromChangeEvent(arrayCtx);
    assertEquals(Long.valueOf(eventTimestamp), fromArray.getTimestamp());
    assertEquals(Long.valueOf(2299408374L), fromArray.getSCN());
    assertEquals(
        "[1615159728000, 2299408374, 0xffffff.ffffffff.ffff, 51]",
        fromArray.getSortKeys().toString());

    // String-serialized sort_keys (e.g. DLQ record) is also parsed.
    JSONObject stringJson = new JSONObject();
    stringJson.put(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY, eventTimestamp);
    stringJson.put(SortKeys.SORT_KEYS_KEY, "[1615159728000,100,10,0]");
    ChangeEventContext stringCtx = mock(ChangeEventContext.class);
    when(stringCtx.getChangeEvent()).thenReturn(getJsonNode(stringJson.toString()));

    OracleChangeEventSequence fromString =
        OracleChangeEventSequence.createFromChangeEvent(stringCtx);
    assertEquals(OracleChangeEventSequence.DEFAULT_SCN, fromString.getSCN());
    assertEquals("[1615159728000, 100, 10, 0]", fromString.getSortKeys().toString());
  }

  @Test
  public void testCreateFromShadowTableWithSortKeysColumn() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_oracle");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_SCN_KEY))
        .thenReturn("scn");
    when(mockContext.getSortKeysShadowColumn(shadowTableDdl)).thenReturn("sort_keys");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(eventTimestamp);
    when(mockRow.getLong("scn")).thenReturn(2299408374L);
    when(mockRow.isNull("sort_keys")).thenReturn(false);
    when(mockRow.getString("sort_keys"))
        .thenReturn("[1615159728000,2299408374,\"0xffffff.ffffffff.ffff\",51]");
    when(transactionContext.readRow(
            eq("shadow_table_oracle"), any(), eq(Arrays.asList("timestamp", "scn", "sort_keys"))))
        .thenReturn(mockRow);

    OracleChangeEventSequence result =
        OracleChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertNotNull(result);
    assertEquals(
        "[1615159728000, 2299408374, 0xffffff.ffffffff.ffff, 51]", result.getSortKeys().toString());
  }

  @Test
  public void testCreateFromShadowTableWithNullSortKeysValue() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_oracle");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_SCN_KEY))
        .thenReturn("scn");
    when(mockContext.getSortKeysShadowColumn(shadowTableDdl)).thenReturn("sort_keys");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(eventTimestamp);
    when(mockRow.getLong("scn")).thenReturn(100L);
    when(mockRow.isNull("sort_keys")).thenReturn(true);
    when(transactionContext.readRow(
            eq("shadow_table_oracle"), any(), eq(Arrays.asList("timestamp", "scn", "sort_keys"))))
        .thenReturn(mockRow);

    OracleChangeEventSequence result =
        OracleChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertNotNull(result);
    assertNull(result.getSortKeys());
  }

  @Test
  public void testCreateFromShadowTableWithUseSqlStatements_Oracle() throws Exception {
    // Arrange
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl =
        Ddl.builder()
            .createTable("shadow_table_oracle")
            .column("id")
            .int64()
            .endColumn()
            .column("shadow_timestamp")
            .int64()
            .endColumn()
            .column("scn")
            .int64()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();
    boolean useSqlStatements = true;

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_oracle");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY))
        .thenReturn("shadow_timestamp");
    when(mockContext.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_SCN_KEY))
        .thenReturn("scn");

    // Mock the behavior of the transaction context
    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("id")).thenReturn(1L);
    when(mockRow.getLong("shadow_timestamp")).thenReturn(1615159728L);
    when(mockRow.getLong("scn")).thenReturn(100L);

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getCurrentRowAsStruct()).thenReturn(mockRow);
    when(transactionContext.executeQuery(any(Statement.class))).thenReturn(mockResultSet);

    // Act
    OracleChangeEventSequence result =
        OracleChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, useSqlStatements);

    // Assert
    assertNotNull(result);
    assertEquals((Object) 1615159728L, result.getTimestamp());
    assertEquals((Object) 100L, result.getSCN());
    assertNull(result.getSortKeys());
  }

  @Test
  public void testToString() {
    OracleChangeEventSequence sequence = new OracleChangeEventSequence(12345L, 99L);
    assertEquals(
        "OracleChangeEventSequence{timestamp=12345, scn=99, sortKeys=null}", sequence.toString());
  }
}
