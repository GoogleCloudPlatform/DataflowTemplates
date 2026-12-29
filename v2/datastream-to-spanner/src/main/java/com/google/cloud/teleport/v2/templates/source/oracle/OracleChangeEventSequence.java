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

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.convertors.ChangeEventTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.InvalidChangeEventException;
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
import javax.annotation.Nullable;

/**
 * Implementation of ChangeEventSequence for Oracle database which stores change event sequence
 * information and implements the Comparator method.
 */
class OracleChangeEventSequence extends ChangeEventSequence {

  static final Long DEFAULT_SCN = -1L;

  // Timestamp for change event
  private final Long timestamp;

  // Oracle SCN for change event
  private final Long scn;

  OracleChangeEventSequence(Long timestamp, Long scn) {
    this(timestamp, scn, /* sortKeys= */ null);
  }

  OracleChangeEventSequence(Long timestamp, Long scn, @Nullable SortKeys sortKeys) {
    super(SourceConstants.ORACLE_SOURCE_TYPE, sortKeys);
    this.timestamp = timestamp;
    this.scn = scn;
  }

  /*
   * Creates OracleChangeEventSequence from change event
   */
  public static OracleChangeEventSequence createFromChangeEvent(ChangeEventContext ctx)
      throws ChangeEventConvertorException, InvalidChangeEventException {

    /* Backfill events from Oracle "can" have only timestamp metadata filled in.
     * Set SCN to a smaller value than any real value
     */
    Long scn =
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            OracleDsToSpSourceConnector.ORACLE_SCN_KEY,
            /* requiredField= */ false);
    if (scn == null) {
      scn = DEFAULT_SCN;
    }

    // Change events from Oracle have timestamp and SCN filled in always.
    return new OracleChangeEventSequence(
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY,
            /* requiredField= */ true),
        scn,
        SortKeys.fromChangeEvent(ctx.getChangeEvent()));
  }

  /*
   * Creates a OracleChangeEventSequence by reading from a shadow table.
   */
  public static OracleChangeEventSequence createFromShadowTable(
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
                  context.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_TIMESTAMP_KEY),
                  context.getSafeShadowColumn(OracleDsToSpSourceConnector.ORACLE_SCN_KEY)));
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
      return new OracleChangeEventSequence(
          row.getLong(readColumnList.get(0)), row.getLong(readColumnList.get(1)), sortKeys);
    } catch (Exception e) {
      throw new ChangeEventSequenceCreationException(e);
    }
  }

  Long getTimestamp() {
    return timestamp;
  }

  Long getSCN() {
    return scn;
  }

  /**
   * Compares Oracle LogMiner {@code rs_id} strings (such as {@code " 0x000c58.00571deb.01cc "},
   * {@code "0xffffff.ffffffff.ffff"}, or {@code ""}/{@code "0x0.0.0"} for backfill). Trims
   * whitespace, treats empty and zero RBAs as the lowest sentinel, and compares 3-part hex RBAs
   * numerically segment by segment.
   */
  static int compareRsIdStrings(String s1, String s2) {
    String a = s1 == null ? "" : s1.trim();
    String b = s2 == null ? "" : s2.trim();
    long[] hexA = tryParseHexRsId(a);
    long[] hexB = tryParseHexRsId(b);
    boolean aZero = a.isEmpty() || isZeroHexRsId(hexA);
    boolean bZero = b.isEmpty() || isZeroHexRsId(hexB);
    if (aZero && bZero) {
      return 0;
    }
    if (aZero) {
      return -1;
    }
    if (bZero) {
      return 1;
    }
    if (hexA != null && hexB != null) {
      for (int i = 0; i < 3; i++) {
        int cmp = Long.compareUnsigned(hexA[i], hexB[i]);
        if (cmp != 0) {
          return cmp;
        }
      }
      return 0;
    }
    // Keep parsed 3-part hex RBAs and unparsed non-empty strings in separate rank buckets to
    // guarantee comparator transitivity.
    if (hexA != null) {
      return 1;
    }
    if (hexB != null) {
      return -1;
    }
    return a.compareTo(b);
  }

  private static boolean isZeroHexRsId(@Nullable long[] hexParts) {
    return hexParts != null && hexParts[0] == 0L && hexParts[1] == 0L && hexParts[2] == 0L;
  }

  @Nullable
  private static long[] tryParseHexRsId(String value) {
    if (!value.startsWith("0x") && !value.startsWith("0X")) {
      return null;
    }
    String[] parts = value.substring(2).split("\\.", -1);
    if (parts.length != 3) {
      return null;
    }
    long[] parsed = new long[3];
    for (int i = 0; i < 3; i++) {
      if (parts[i].isEmpty()) {
        return null;
      }
      try {
        parsed[i] = Long.parseUnsignedLong(parts[i], 16);
      } catch (NumberFormatException e) {
        return null;
      }
    }
    return parsed;
  }

  /**
   * Orders by second-precision {@code timestamp} first, then by Datastream {@code sort_keys}
   * starting from index 1 ({@code scn}, {@code rs_id}/{@code sub_scn}, {@code scn_sqn}/{@code ssn},
   * ...) when both sequences have them:
   *
   * <ul>
   *   <li>LogMiner CDC: {@code [ts_ms, scn, "0xffffff.ffffffff.ffff", scn_sqn]} or {@code [ts_ms,
   *       scn, " 0x<seq>.<block>.<offset> ", ssn]} (or 6-long numeric arrays).
   *   <li>LogMiner backfill: {@code [ts_ms, scn, "", 0]}.
   *   <li>Binary Log Parser (OBLP): {@code [ts_ms, scn, sub_scn, ssn]} ({@code -1} for backfill).
   * </ul>
   *
   * <p>Comparing second-precision {@code timestamp} instead of {@code sort_keys[0]} ({@code ts_ms})
   * avoids a same-second backfill-vs-CDC inversion: Oracle backfill populates {@code sort_keys[0]}
   * with millisecond DB clock precision (e.g. {@code T.408}), whereas Oracle redo log CDC events
   * carry 1-second resolution ({@code T.000}). When either sequence lacks {@code sort_keys} (or has
   * fewer than 2 elements), falls back to {@code scn}.
   */
  @Override
  public int compareTo(ChangeEventSequence o) {
    if (!(o instanceof OracleChangeEventSequence)) {
      throw new ChangeEventSequenceComparisonException(
          "Expected: OracleChangeEventSequence; Received: " + o.getClass().getSimpleName());
    }
    OracleChangeEventSequence other = (OracleChangeEventSequence) o;

    int timestampComparisonResult = this.timestamp.compareTo(other.getTimestamp());
    if (timestampComparisonResult != 0) {
      return timestampComparisonResult;
    }

    Integer sortKeysComparisonResult =
        compareSortKeysFromIndex(
            other, /* startIndex= */ 1, OracleChangeEventSequence::compareRsIdStrings);
    return (sortKeysComparisonResult != null)
        ? sortKeysComparisonResult
        : this.scn.compareTo(other.getSCN());
  }

  @Override
  public String toString() {
    return "OracleChangeEventSequence{"
        + "timestamp="
        + timestamp
        + ", scn="
        + scn
        + ", sortKeys="
        + getSortKeys()
        + '}';
  }
}
