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

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.cloud.teleport.v2.spanner.migrations.convertors.ChangeEventTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import com.google.cloud.teleport.v2.spanner.migrations.spanner.SpannerReadUtils;
import com.google.cloud.teleport.v2.spanner.source.SourceConstants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceComparisonException;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceCreationException;
import com.google.cloud.teleport.v2.templates.datastream.SortKeys;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Implementation of ChangeEventSequence for SqlServer database which stores change event sequence
 * information and implements the Comparator method.
 */
class SqlServerChangeEventSequence extends ChangeEventSequence {

  // Timestamp for change event
  private final Long timestamp;

  // SqlServer LSN for change event
  private final String lsn;

  // LSN as fixed-width uppercase hex without ':' so that string order is LSN order.
  private final String normalizedLsn;

  /*
   * Whether this sequence belongs to an INSERT/UPDATE/backfill event. False for DELETE events and
   * for sequences read from the shadow table, where the change type is not stored.
   */
  private final boolean isUpsert;

  SqlServerChangeEventSequence(Long timestamp, String lsn) {
    this(timestamp, lsn, /* isUpsert= */ false, /* sortKeys= */ null);
  }

  SqlServerChangeEventSequence(Long timestamp, String lsn, boolean isUpsert) {
    this(timestamp, lsn, isUpsert, /* sortKeys= */ null);
  }

  SqlServerChangeEventSequence(Long timestamp, String lsn, boolean isUpsert, SortKeys sortKeys) {
    super(SourceConstants.SQLSERVER_SOURCE_TYPE, sortKeys);
    this.timestamp = timestamp;
    this.lsn = lsn;
    this.normalizedLsn = normalizeLsn(lsn);
    this.isUpsert = isUpsert;
  }

  /*
   * Creates SqlServerChangeEventSequence from change event
   */
  public static SqlServerChangeEventSequence createFromChangeEvent(ChangeEventContext ctx)
      throws ChangeEventConvertorException {

    /* Backfill events from SqlServer "can" have only timestamp metadata filled in.
     * Set LSN to a smaller value than any real value
     */
    String lsn =
        ChangeEventTypeConvertor.toString(
            ctx.getChangeEvent(),
            SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY,
            /* requiredField= */ false);
    if (lsn == null) {
      lsn = "";
    }

    String changeType = ChangeEventContext.getChangeType(ctx.getChangeEvent());
    boolean isDelete =
        Constants.DELETE_EVENT.equalsIgnoreCase(changeType)
            || Constants.UPDATE_DELETE_EVENT.equalsIgnoreCase(changeType);

    // Change events from SqlServer have timestamp and lsn filled in always.
    return new SqlServerChangeEventSequence(
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY,
            /* requiredField= */ true),
        lsn,
        /* isUpsert= */ !isDelete,
        SortKeys.fromChangeEvent(ctx.getChangeEvent()));
  }

  /*
   * Creates a SqlServerChangeEventSequence by reading from a shadow table.
   */
  public static SqlServerChangeEventSequence createFromShadowTable(
      final TransactionContext transactionContext,
      ChangeEventContext context,
      Ddl shadowTableDdl,
      boolean useSqlStatements)
      throws ChangeEventSequenceCreationException {

    try {
      String shadowTable = context.getShadowTable();
      Key primaryKey = context.getPrimaryKey();
      // Read columns from shadow table
      List<String> readColumnList =
          new ArrayList<>(
              Arrays.asList(
                  context.getSafeShadowColumn(
                      SqlServerDsToSpSourceConnector.SQLSERVER_TIMESTAMP_KEY),
                  context.getSafeShadowColumn(
                      SqlServerDsToSpSourceConnector.SQLSERVER_CHANGE_LSN_KEY)));
      String sortKeysColumn = context.getSortKeysShadowColumn(shadowTableDdl);
      if (sortKeysColumn != null) {
        readColumnList.add(sortKeysColumn);
      }
      Struct row;
      // TODO: After beam release, use the latest client lib version which supports setting lock
      // hints via the read api. SQL string generation should be removed.
      if (useSqlStatements) {
        Statement sql =
            SpannerReadUtils.generateReadSQLWithExclusiveLock(
                shadowTable, readColumnList, primaryKey, shadowTableDdl);
        ResultSet resultSet = transactionContext.executeQuery(sql);
        if (!resultSet.next()) {
          return null;
        }
        row = resultSet.getCurrentRowAsStruct();
      } else {
        // Use direct row read
        row = transactionContext.readRow(shadowTable, primaryKey, readColumnList);
      }
      // This is the first event for the primary key and hence the latest event.
      if (row == null) {
        return null;
      }

      SortKeys sortKeys =
          sortKeysColumn == null || row.isNull(sortKeysColumn)
              ? null
              : SortKeys.parse(row.getString(sortKeysColumn));
      return new SqlServerChangeEventSequence(
          row.getLong(readColumnList.get(0)),
          row.getString(readColumnList.get(1)),
          /* isUpsert= */ false,
          sortKeys);
    } catch (Exception e) {
      throw new ChangeEventSequenceCreationException(e);
    }
  }

  Long getTimestamp() {
    return timestamp;
  }

  String getLSN() {
    return lsn;
  }

  boolean isUpsert() {
    return isUpsert;
  }

  /*
   * Orders by Datastream sort_keys when both sequences have them; for SQL Server they are
   * [database creation time, LSN high, LSN mid, LSN low, DELETE ? 0 : 1].
   *
   * <p>Without sort_keys on both sides (shadow table rows written before sort_keys were stored, or
   * shadow tables created by older template versions), the same order is rebuilt from the LSN and
   * the change type. Timestamp is not used when an LSN is present: Datastream's SQL Server
   * change-table reader does not stamp each event with its own commit time (events in a read share
   * one timestamp, which can be later than the commit and can move backwards between reads).
   *
   * <ul>
   *   <li>LSNs are normalized before comparing. CDC events from change tables carry plain hex
   *       ("0000002E000019000002"), while backfill and transaction-log CDC events carry
   *       "0000002E:00001890:0002", possibly in lower case. These are the same 10-byte LSN.
   *   <li>Equal LSNs: SQL Server CDC records a multi-row UPDATE of a unique column as a DELETE and
   *       an INSERT of the same row with the same LSN. The DELETE comes first, so an INSERT/UPDATE
   *       event is newer than a DELETE event or a shadow table entry with the same LSN, and a
   *       DELETE event is not newer than either. Otherwise, if the DELETE is applied first, the
   *       INSERT would be skipped and the row would be missing in Spanner.
   *   <li>Events without an LSN are older than any event with one, and are ordered by timestamp
   *       among themselves.
   * </ul>
   */
  @Override
  public int compareTo(ChangeEventSequence o) {
    if (!(o instanceof SqlServerChangeEventSequence)) {
      throw new ChangeEventSequenceComparisonException(
          "Expected: SqlServerChangeEventSequence; Received: " + o.getClass().getSimpleName());
    }
    SqlServerChangeEventSequence other = (SqlServerChangeEventSequence) o;

    Integer sortKeysComparisonResult = compareSortKeys(other);
    if (sortKeysComparisonResult != null) {
      return sortKeysComparisonResult;
    }

    int lsnComparisonResult = this.normalizedLsn.compareTo(other.normalizedLsn);
    if (lsnComparisonResult != 0) {
      return lsnComparisonResult;
    }
    if (this.normalizedLsn.isEmpty()) {
      return this.timestamp.compareTo(other.getTimestamp());
    }
    return Boolean.compare(this.isUpsert, other.isUpsert());
  }

  /*
   * Returns the LSN as uppercase hex without ':', with each part of "XXXXXXXX:XXXXXXXX:XXXX"
   * zero-padded to 8, 8 and 4 digits, so that string order matches LSN order. Returns "" for an
   * empty or missing LSN.
   */
  static String normalizeLsn(String lsn) {
    if (lsn == null || lsn.isEmpty()) {
      return "";
    }
    String[] parts = lsn.split(":", -1);
    if (parts.length == 3) {
      return (padLeft(parts[0], 8) + padLeft(parts[1], 8) + padLeft(parts[2], 4))
          .toUpperCase(Locale.ROOT);
    }
    return lsn.replace(":", "").toUpperCase(Locale.ROOT);
  }

  private static String padLeft(String part, int width) {
    if (part.length() >= width) {
      return part;
    }
    return "0".repeat(width - part.length()) + part;
  }

  @Override
  public String toString() {
    return "SqlServerChangeEventSequence{"
        + "timestamp="
        + timestamp
        + ", lsn="
        + lsn
        + ", isUpsert="
        + isUpsert
        + ", sortKeys="
        + getSortKeys()
        + '}';
  }
}
