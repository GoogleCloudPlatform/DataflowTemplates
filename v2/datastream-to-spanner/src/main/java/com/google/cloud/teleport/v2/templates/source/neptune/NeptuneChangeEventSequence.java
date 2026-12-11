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

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.convertors.ChangeEventTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import com.google.cloud.teleport.v2.spanner.migrations.spanner.SpannerReadUtils;
import com.google.cloud.teleport.v2.spanner.source.SourceConstants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceComparisonException;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceCreationException;
import java.util.Arrays;
import java.util.List;

/**
 * Implementation of {@link ChangeEventSequence} for Amazon Neptune Streams, ordered by {@code
 * (commitNum, opNum, timestamp)}.
 */
class NeptuneChangeEventSequence extends ChangeEventSequence {

  private final Long timestamp;
  private final Long commitNum;
  private final Long opNum;

  NeptuneChangeEventSequence(Long timestamp, Long commitNum, Long opNum) {
    super(SourceConstants.NEPTUNE_SOURCE_TYPE);
    this.timestamp = timestamp;
    this.commitNum = commitNum;
    this.opNum = opNum;
  }

  /** Creates a {@link NeptuneChangeEventSequence} from a Neptune change event context. */
  public static NeptuneChangeEventSequence createFromChangeEvent(ChangeEventContext ctx)
      throws ChangeEventConvertorException {
    Long timestamp =
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY,
            /* requiredField= */ true);
    Long commitNum =
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY,
            /* requiredField= */ false);
    if (commitNum == null) {
      commitNum = -1L;
    }
    Long opNum =
        ChangeEventTypeConvertor.toLong(
            ctx.getChangeEvent(),
            NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY,
            /* requiredField= */ false);
    if (opNum == null) {
      opNum = -1L;
    }
    return new NeptuneChangeEventSequence(timestamp, commitNum, opNum);
  }

  /** Creates a {@link NeptuneChangeEventSequence} by reading from the shadow table. */
  public static NeptuneChangeEventSequence createFromShadowTable(
      final TransactionContext transactionContext,
      ChangeEventContext context,
      Ddl shadowTableDdl,
      boolean useSqlStatements)
      throws ChangeEventSequenceCreationException {
    try {
      String shadowTable = context.getShadowTable();
      Key primaryKey = context.getPrimaryKey();
      List<String> readColumnList =
          Arrays.asList(
              context.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY),
              context.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY),
              context.getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY));
      Struct row;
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
        row = transactionContext.readRow(shadowTable, primaryKey, readColumnList);
      }
      if (row == null) {
        return null;
      }
      return new NeptuneChangeEventSequence(
          row.getLong(readColumnList.get(0)),
          row.getLong(readColumnList.get(1)),
          row.getLong(readColumnList.get(2)));
    } catch (Exception e) {
      throw new ChangeEventSequenceCreationException(e);
    }
  }

  Long getTimestamp() {
    return timestamp;
  }

  Long getCommitNum() {
    return commitNum;
  }

  Long getOpNum() {
    return opNum;
  }

  @Override
  public int compareTo(ChangeEventSequence o) {
    if (!(o instanceof NeptuneChangeEventSequence)) {
      throw new ChangeEventSequenceComparisonException(
          "Expected: NeptuneChangeEventSequence; Received: " + o.getClass().getSimpleName());
    }
    NeptuneChangeEventSequence other = (NeptuneChangeEventSequence) o;

    int commitComparison = this.commitNum.compareTo(other.getCommitNum());
    if (commitComparison != 0) {
      return commitComparison;
    }
    int opComparison = this.opNum.compareTo(other.getOpNum());
    if (opComparison != 0) {
      return opComparison;
    }
    return this.timestamp.compareTo(other.getTimestamp());
  }

  @Override
  public String toString() {
    return "NeptuneChangeEventSequence{"
        + "timestamp="
        + timestamp
        + ", commitNum="
        + commitNum
        + ", opNum="
        + opNum
        + '}';
  }
}
