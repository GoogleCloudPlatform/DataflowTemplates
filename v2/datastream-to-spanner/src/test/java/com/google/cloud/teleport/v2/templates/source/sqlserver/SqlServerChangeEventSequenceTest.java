/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.templates.source.sqlserver;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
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
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceComparisonException;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceCreationException;
import com.google.cloud.teleport.v2.templates.datastream.SortKeys;
import java.io.IOException;
import java.util.Arrays;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;

/** Unit tests for testing change event comparison and sequence logic in SQL Server database. */
public final class SqlServerChangeEventSequenceTest {

  private final long previousEventTimestamp = 1615159727L;
  private final long eventTimestamp = 1615159728L;
  private final String lsn1 = "00000021:0000010f:0001";
  private final String lsn2 = "00000021:0000010f:0002";

  private JsonNode getJsonNode(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    return mapper.readTree(json);
  }

  @Test
  public void equalLsnIgnoresTimestamp() {
    // Events in one Datastream read share a timestamp that is not the commit time; the LSN decides.
    SqlServerChangeEventSequence event1 =
        new SqlServerChangeEventSequence(previousEventTimestamp, lsn1);
    SqlServerChangeEventSequence event2 = new SqlServerChangeEventSequence(eventTimestamp, lsn1);

    assertEquals(0, event1.compareTo(event2));
    assertEquals(0, event2.compareTo(event1));
  }

  @Test
  public void eventsWithoutLsnOrderByTimestamp() {
    SqlServerChangeEventSequence oldEvent =
        new SqlServerChangeEventSequence(previousEventTimestamp, "");
    SqlServerChangeEventSequence newEvent = new SqlServerChangeEventSequence(eventTimestamp, null);

    assertTrue(oldEvent.compareTo(newEvent) < 0);
    assertTrue(newEvent.compareTo(oldEvent) > 0);
  }

  @Test
  public void canOrderBasedOnLsn() {
    SqlServerChangeEventSequence oldEvent = new SqlServerChangeEventSequence(eventTimestamp, lsn1);
    SqlServerChangeEventSequence newEvent = new SqlServerChangeEventSequence(eventTimestamp, lsn2);

    assertTrue(oldEvent.compareTo(newEvent) < 0);
    assertTrue(newEvent.compareTo(oldEvent) > 0);
  }

  @Test
  public void lsnWinsOverTimestampForCdcEvents() {
    // Datastream stamped the INSERT later than its own UPDATE/DELETE (seen in load test).
    SqlServerChangeEventSequence insert =
        new SqlServerChangeEventSequence(1795685652L, "00000055000049E8000C");
    SqlServerChangeEventSequence update =
        new SqlServerChangeEventSequence(1795685523L, "000000620000C1C80002");
    SqlServerChangeEventSequence delete =
        new SqlServerChangeEventSequence(1795685528L, "000000650000DA200002");
    assertTrue(insert.compareTo(update) < 0);
    assertTrue(update.compareTo(delete) < 0);
    assertTrue(delete.compareTo(insert) > 0);
  }

  @Test
  public void backfillAndCdcOrderByLsnWhenTimestampsInvert() {
    // Backfill LSN "XXXXXXXX:XXXXXXXX:XXXX" and change-table LSN (plain hex) are the same LSN.
    SqlServerChangeEventSequence backfill =
        new SqlServerChangeEventSequence(200L, "0000002E:00001890:0002", /* isUpsert= */ true);
    SqlServerChangeEventSequence cdcUpdate =
        new SqlServerChangeEventSequence(100L, "0000002E000019000002", /* isUpsert= */ true);
    assertTrue(backfill.compareTo(cdcUpdate) < 0);
    assertTrue(cdcUpdate.compareTo(backfill) > 0);

    SqlServerChangeEventSequence olderCdc =
        new SqlServerChangeEventSequence(300L, "0000002E000018800002", /* isUpsert= */ true);
    assertTrue(olderCdc.compareTo(backfill) < 0);
    assertTrue(backfill.compareTo(olderCdc) > 0);
  }

  @Test
  public void orderingIsTransitiveAcrossBackfillAndCdc() {
    SqlServerChangeEventSequence cdcInsert =
        new SqlServerChangeEventSequence(200L, "00000055000049E8000C", /* isUpsert= */ true);
    SqlServerChangeEventSequence cdcUpdate =
        new SqlServerChangeEventSequence(100L, "000000620000C1C80002", /* isUpsert= */ true);
    SqlServerChangeEventSequence backfill =
        new SqlServerChangeEventSequence(150L, "0000002E:00001890:0002", /* isUpsert= */ true);
    SqlServerChangeEventSequence emptyLsnBackfill =
        new SqlServerChangeEventSequence(150L, "", /* isUpsert= */ true);

    assertTrue(backfill.compareTo(cdcInsert) < 0);
    assertTrue(cdcInsert.compareTo(cdcUpdate) < 0);
    assertTrue(backfill.compareTo(cdcUpdate) < 0);
    assertTrue(emptyLsnBackfill.compareTo(backfill) < 0);
    assertTrue(emptyLsnBackfill.compareTo(cdcInsert) < 0);
    assertTrue(emptyLsnBackfill.compareTo(cdcUpdate) < 0);
  }

  @Test
  public void colonFormatCdcEventsOrderByLsnWhenTimestampsInvert() {
    // Transaction-log CDC events carry colon-separated LSNs.
    SqlServerChangeEventSequence older =
        new SqlServerChangeEventSequence(200L, "00000021:0000010f:0001", /* isUpsert= */ true);
    SqlServerChangeEventSequence newer =
        new SqlServerChangeEventSequence(100L, "00000021:0000010f:0002", /* isUpsert= */ false);
    assertTrue(older.compareTo(newer) < 0);
    assertTrue(newer.compareTo(older) > 0);
  }

  @Test
  public void lsnComparisonIgnoresHexCase() {
    SqlServerChangeEventSequence older =
        new SqlServerChangeEventSequence(200L, "0000002e:00001890:0001", /* isUpsert= */ true);
    SqlServerChangeEventSequence newer =
        new SqlServerChangeEventSequence(100L, "0000002E:00001890:0002", /* isUpsert= */ true);
    SqlServerChangeEventSequence newerPlain =
        new SqlServerChangeEventSequence(100L, "0000002e000018900002", /* isUpsert= */ true);
    assertTrue(older.compareTo(newer) < 0);
    assertTrue(newer.compareTo(older) > 0);
    assertTrue(older.compareTo(newerPlain) < 0);
    assertEquals(0, newer.compareTo(newerPlain));
  }

  @Test
  public void emptyLsnIsOlderThanCdcEventWithEarlierTimestamp() {
    SqlServerChangeEventSequence emptyLsnBackfill =
        new SqlServerChangeEventSequence(200L, "", /* isUpsert= */ true);
    SqlServerChangeEventSequence cdcEvent =
        new SqlServerChangeEventSequence(100L, "0000002E000019000002", /* isUpsert= */ false);
    assertTrue(emptyLsnBackfill.compareTo(cdcEvent) < 0);
    assertTrue(cdcEvent.compareTo(emptyLsnBackfill) > 0);
  }

  @Test
  public void zeroLsnIsOlderThanCdcEvent() {
    SqlServerChangeEventSequence noCdcLsn =
        new SqlServerChangeEventSequence(200L, "00000000:00000000:0000", /* isUpsert= */ true);
    SqlServerChangeEventSequence cdcEvent =
        new SqlServerChangeEventSequence(100L, "00000021000001100001", /* isUpsert= */ true);
    assertTrue(noCdcLsn.compareTo(cdcEvent) < 0);
    assertTrue(cdcEvent.compareTo(noCdcLsn) > 0);
  }

  @Test
  public void sameLsnInsertAfterDeleteIsApplied() {
    // Multi-row UPDATE of a unique column: SQL Server CDC records DELETE + INSERT of the same row
    // with the same LSN. The DELETE was applied first and is now in the shadow table.
    String lsn = "0000002B000004D80003";
    SqlServerChangeEventSequence shadowAfterDelete = new SqlServerChangeEventSequence(100L, lsn);
    SqlServerChangeEventSequence insert =
        new SqlServerChangeEventSequence(100L, lsn, /* isUpsert= */ true);
    assertTrue(shadowAfterDelete.compareTo(insert) < 0);
  }

  @Test
  public void sameLsnDeleteAfterInsertIsSkipped() {
    // Same split UPDATE, but the INSERT was applied first and is now in the shadow table.
    String lsn = "0000002B000004D80003";
    SqlServerChangeEventSequence shadowAfterInsert = new SqlServerChangeEventSequence(100L, lsn);
    SqlServerChangeEventSequence delete =
        new SqlServerChangeEventSequence(200L, lsn, /* isUpsert= */ false);
    assertTrue(shadowAfterInsert.compareTo(delete) >= 0);
  }

  @Test
  public void sameLsnDeleteIsOlderThanInsert() {
    String lsn = "0000002B000004D80003";
    SqlServerChangeEventSequence delete =
        new SqlServerChangeEventSequence(200L, lsn, /* isUpsert= */ false);
    SqlServerChangeEventSequence insert =
        new SqlServerChangeEventSequence(100L, lsn, /* isUpsert= */ true);
    assertTrue(delete.compareTo(insert) < 0);
    assertTrue(insert.compareTo(delete) > 0);
  }

  @Test
  public void shadowTableSequencesWithSameLsnAreEqual() {
    // Used by the cross-database lock validation, which re-reads the same shadow row.
    SqlServerChangeEventSequence first = new SqlServerChangeEventSequence(100L, lsn1);
    SqlServerChangeEventSequence second = new SqlServerChangeEventSequence(100L, lsn1);
    assertEquals(0, first.compareTo(second));
  }

  @Test
  public void normalizeLsn() {
    assertEquals("", SqlServerChangeEventSequence.normalizeLsn(null));
    assertEquals("", SqlServerChangeEventSequence.normalizeLsn(""));
    assertEquals(
        "0000002E000018900002",
        SqlServerChangeEventSequence.normalizeLsn("0000002e:00001890:0002"));
    assertEquals("0000002E000018900002", SqlServerChangeEventSequence.normalizeLsn("2e:1890:2"));
    assertEquals(
        "0000002E000018900002", SqlServerChangeEventSequence.normalizeLsn("0000002e000018900002"));
  }

  @Test
  public void equalTimestampAndLsn() {
    SqlServerChangeEventSequence event1 = new SqlServerChangeEventSequence(eventTimestamp, lsn1);
    SqlServerChangeEventSequence event2 = new SqlServerChangeEventSequence(eventTimestamp, lsn1);

    assertEquals(0, event1.compareTo(event2));
  }

  @Test
  public void canOrderDumpEventAndCdcEventAtSameTimestamp() {
    SqlServerChangeEventSequence dumpEvent = new SqlServerChangeEventSequence(eventTimestamp, "");
    SqlServerChangeEventSequence cdcEvent = new SqlServerChangeEventSequence(eventTimestamp, lsn1);

    assertTrue(dumpEvent.compareTo(cdcEvent) < 0);
    assertTrue(cdcEvent.compareTo(dumpEvent) > 0);
  }

  @Test
  public void compareToThrowsExceptionOnDifferentType() {
    SqlServerChangeEventSequence sequence = new SqlServerChangeEventSequence(eventTimestamp, lsn1);
    ChangeEventSequence dummy = mock(ChangeEventSequence.class);

    assertThrows(ChangeEventSequenceComparisonException.class, () -> sequence.compareTo(dummy));
  }

  @Test
  public void testCreateFromChangeEvent() throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY, lsn1);

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));

    SqlServerChangeEventSequence sequence =
        SqlServerChangeEventSequence.createFromChangeEvent(mockContext);

    assertNotNull(sequence);
    assertEquals((Long) eventTimestamp, sequence.getTimestamp());
    assertEquals(lsn1, sequence.getLSN());
    // Backfill events have no change type and are upserts.
    assertTrue(sequence.isUpsert());
  }

  @Test
  public void testCreateFromChangeEventSetsUpsertFromChangeType() throws Exception {
    assertTrue(sequenceForChangeType("INSERT").isUpsert());
    assertTrue(sequenceForChangeType("UPDATE-INSERT").isUpsert());
    assertTrue(sequenceForChangeType("UPDATE").isUpsert());
    assertFalse(sequenceForChangeType("DELETE").isUpsert());
    assertFalse(sequenceForChangeType("UPDATE-DELETE").isUpsert());
  }

  private SqlServerChangeEventSequence sequenceForChangeType(String changeType) throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY, lsn1);
    json.put(Constants.EVENT_CHANGE_TYPE_KEY, changeType);
    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));
    return SqlServerChangeEventSequence.createFromChangeEvent(mockContext);
  }

  @Test
  public void testCreateFromChangeEventWithNullLsn() throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY, JSONObject.NULL);

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));

    SqlServerChangeEventSequence sequence =
        SqlServerChangeEventSequence.createFromChangeEvent(mockContext);

    assertNotNull(sequence);
    assertEquals((Long) eventTimestamp, sequence.getTimestamp());
    assertEquals("", sequence.getLSN());
  }

  @Test
  public void testCreateFromChangeEventWithMissingLsn() throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));

    SqlServerChangeEventSequence sequence =
        SqlServerChangeEventSequence.createFromChangeEvent(mockContext);

    assertNotNull(sequence);
    assertEquals((Long) eventTimestamp, sequence.getTimestamp());
    assertEquals("", sequence.getLSN());
  }

  @Test
  public void testCreateFromShadowTableWithUseSqlStatements() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl =
        Ddl.builder()
            .createTable("shadow_table_sqlserver")
            .column("id")
            .int64()
            .endColumn()
            .column("timestamp")
            .int64()
            .endColumn()
            .column("change_lsn")
            .string()
            .max()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY))
        .thenReturn("change_lsn");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(eventTimestamp);
    when(mockRow.getString("change_lsn")).thenReturn(lsn1);

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(true);
    when(mockResultSet.getCurrentRowAsStruct()).thenReturn(mockRow);
    when(transactionContext.executeQuery(any(Statement.class))).thenReturn(mockResultSet);

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ true);

    assertNotNull(result);
    assertEquals((Long) eventTimestamp, result.getTimestamp());
    assertEquals(lsn1, result.getLSN());
  }

  @Test
  public void testCreateFromShadowTableWithUseSqlStatementsEmptyResultSet() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl =
        Ddl.builder()
            .createTable("shadow_table_sqlserver")
            .column("id")
            .int64()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY))
        .thenReturn("change_lsn");

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.next()).thenReturn(false);
    when(transactionContext.executeQuery(any(Statement.class))).thenReturn(mockResultSet);

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ true);

    assertNull(result);
  }

  @Test
  public void testCreateFromShadowTableDirectRead() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY))
        .thenReturn("change_lsn");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(eventTimestamp);
    when(mockRow.getString("change_lsn")).thenReturn(lsn1);

    when(transactionContext.readRow(any(), any(), any())).thenReturn(mockRow);

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertNotNull(result);
    assertEquals((Long) eventTimestamp, result.getTimestamp());
    assertEquals(lsn1, result.getLSN());
  }

  @Test
  public void testCreateFromShadowTableDirectReadNullRow() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY))
        .thenReturn("change_lsn");

    when(transactionContext.readRow(any(), any(), any())).thenReturn(null);

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertNull(result);
  }

  @Test
  public void testCreateFromShadowTableThrowsException() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(any())).thenThrow(new RuntimeException("database error"));

    assertThrows(
        ChangeEventSequenceCreationException.class,
        () ->
            SqlServerChangeEventSequence.createFromShadowTable(
                transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false));
  }

  private static SqlServerChangeEventSequence withSortKeys(
      long timestamp, String lsn, boolean isUpsert, String sortKeys) {
    return new SqlServerChangeEventSequence(timestamp, lsn, isUpsert, SortKeys.parse(sortKeys));
  }

  @Test
  public void sortKeysWinOverTimestamp() {
    // INSERT stamped later than its own UPDATE/DELETE, with Datastream sort_keys
    // [db creation date, LSN high, LSN mid, LSN low, 0 for DELETE / 1 otherwise].
    SqlServerChangeEventSequence insert =
        withSortKeys(1795685652L, "00000055000049E8000C", true, "[1795651200,85,18920,12,1]");
    SqlServerChangeEventSequence update =
        withSortKeys(1795685523L, "000000620000C1C80002", true, "[1795651200,98,49608,2,1]");
    SqlServerChangeEventSequence delete =
        withSortKeys(1795685528L, "000000650000DA200002", false, "[1795651200,101,55840,2,0]");
    assertTrue(insert.compareTo(update) < 0);
    assertTrue(update.compareTo(delete) < 0);
    assertTrue(delete.compareTo(insert) > 0);
  }

  @Test
  public void sortKeysOrderBackfillAgainstCdc() {
    // Backfill sort_keys hold the LSN at read time; a later CDC change has a bigger LSN even when
    // its timestamp is older.
    SqlServerChangeEventSequence backfill =
        withSortKeys(300L, "0000002E:00001890:0002", true, "[1795651200,46,6288,2,1]");
    SqlServerChangeEventSequence cdcUpdate =
        withSortKeys(200L, "0000002E000019000002", true, "[1795651200,46,6400,2,1]");
    SqlServerChangeEventSequence cdcBeforeBackfill =
        withSortKeys(400L, "0000002E000018000002", true, "[1795651200,46,6144,2,1]");
    assertTrue(backfill.compareTo(cdcUpdate) < 0);
    assertTrue(cdcUpdate.compareTo(backfill) > 0);
    assertTrue(cdcBeforeBackfill.compareTo(backfill) < 0);
  }

  @Test
  public void sortKeysOrderDeleteBeforeInsertAtSameLsn() {
    // Shadow table row of the DELETE vs the INSERT of a split UPDATE, both with sort_keys.
    SqlServerChangeEventSequence shadowAfterDelete =
        withSortKeys(eventTimestamp, lsn1, false, "[1795651200,33,271,1,0]");
    SqlServerChangeEventSequence insert =
        withSortKeys(eventTimestamp, lsn1, true, "[1795651200,33,271,1,1]");
    assertTrue(shadowAfterDelete.compareTo(insert) < 0);
    // INSERT applied first: the shadow row holds the INSERT's sort_keys, the DELETE is older.
    SqlServerChangeEventSequence shadowAfterInsert =
        withSortKeys(eventTimestamp, lsn1, false, "[1795651200,33,271,1,1]");
    SqlServerChangeEventSequence delete =
        withSortKeys(eventTimestamp, lsn1, false, "[1795651200,33,271,1,0]");
    assertTrue(shadowAfterInsert.compareTo(delete) > 0);
  }

  @Test
  public void equalSortKeysAreEqual() {
    SqlServerChangeEventSequence event1 =
        withSortKeys(eventTimestamp, lsn1, true, "[1795651200,33,271,1,1]");
    SqlServerChangeEventSequence event2 =
        withSortKeys(previousEventTimestamp, lsn2, true, "[1795651200,33,271,1,1]");
    assertEquals(0, event1.compareTo(event2));
  }

  @Test
  public void missingSortKeysFallsBackToLsn() {
    // Shadow row written by an older template version has no sort_keys.
    SqlServerChangeEventSequence shadowWithoutSortKeys =
        new SqlServerChangeEventSequence(1795685652L, "00000055000049E8000C");
    SqlServerChangeEventSequence delete =
        withSortKeys(1795685528L, "000000650000DA200002", false, "[1795651200,101,55840,2,0]");
    assertTrue(shadowWithoutSortKeys.compareTo(delete) < 0);
    assertTrue(delete.compareTo(shadowWithoutSortKeys) > 0);
  }

  @Test
  public void testCreateFromChangeEventWithSortKeys() throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY, "0000002E00000B800002");
    json.put(SortKeys.SORT_KEYS_KEY, new JSONArray("[1795651200,46,2944,2,1]"));

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromChangeEvent(mockContext);

    assertEquals("[1795651200, 46, 2944, 2, 1]", result.getSortKeys().toString());
  }

  @Test
  public void testCreateFromChangeEventWithSortKeysAsString() throws Exception {
    JSONObject json = new JSONObject();
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY, eventTimestamp);
    json.put(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY, "0000002E00000B800002");
    json.put(SortKeys.SORT_KEYS_KEY, "[1795651200,46,2944,2,1]");

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getChangeEvent()).thenReturn(getJsonNode(json.toString()));

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromChangeEvent(mockContext);

    assertEquals("[1795651200, 46, 2944, 2, 1]", result.getSortKeys().toString());
  }

  @Test
  public void testCreateFromShadowTableWithSortKeysColumn() throws Exception {
    TransactionContext transactionContext = mock(TransactionContext.class);
    Ddl shadowTableDdl = Ddl.builder().build();

    ChangeEventContext mockContext = mock(ChangeEventContext.class);
    when(mockContext.getShadowTable()).thenReturn("shadow_table_sqlserver");
    when(mockContext.getPrimaryKey()).thenReturn(Key.of(1L));
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY))
        .thenReturn("timestamp");
    when(mockContext.getSafeShadowColumn(SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY))
        .thenReturn("change_lsn");
    when(mockContext.getSortKeysShadowColumn(shadowTableDdl)).thenReturn("sort_keys");

    Struct mockRow = mock(Struct.class);
    when(mockRow.getLong("timestamp")).thenReturn(eventTimestamp);
    when(mockRow.getString("change_lsn")).thenReturn("0000002E00000B800002");
    when(mockRow.isNull("sort_keys")).thenReturn(false);
    when(mockRow.getString("sort_keys")).thenReturn("[1795651200,46,2944,2,1]");
    when(transactionContext.readRow(
            eq("shadow_table_sqlserver"),
            any(),
            eq(Arrays.asList("timestamp", "change_lsn", "sort_keys"))))
        .thenReturn(mockRow);

    SqlServerChangeEventSequence result =
        SqlServerChangeEventSequence.createFromShadowTable(
            transactionContext, mockContext, shadowTableDdl, /* useSqlStatements= */ false);

    assertNotNull(result);
    assertEquals("[1795651200, 46, 2944, 2, 1]", result.getSortKeys().toString());
  }

  @Test
  public void testToString() {
    SqlServerChangeEventSequence sequence = new SqlServerChangeEventSequence(12345L, "test-lsn");
    assertEquals(
        "SqlServerChangeEventSequence{timestamp=12345, lsn=test-lsn, isUpsert=false, sortKeys=null}",
        sequence.toString());
  }
}
