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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.api.services.datastream.v1.model.SourceConfig;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.DroppedTableException;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.InvalidChangeEventException;
import com.google.cloud.teleport.v2.spanner.source.SourceConstants;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceCreationException;
import com.google.cloud.teleport.v2.templates.source.IDsToSpSourceConnector;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;

/** Amazon Neptune implementation of {@link IDsToSpSourceConnector}. */
public class NeptuneDsToSpSourceConnector implements IDsToSpSourceConnector {

  /* Event metadata keys and shadow table column definitions for Amazon Neptune Streams. */
  public static final String NEPTUNE_TIMESTAMP_KEY = "_metadata_timestamp";
  public static final Pair<String, String> NEPTUNE_TIMESTAMP_SHADOW_INFO =
      Pair.of("timestamp", "INT64");
  public static final Pair<String, String> NEPTUNE_TIMESTAMP_SHADOW_INFO_PG_DIALECT =
      Pair.of("timestamp", "bigint");

  public static final String NEPTUNE_COMMIT_NUM_KEY = "_metadata_commit_num";
  public static final Pair<String, String> NEPTUNE_COMMIT_NUM_SHADOW_INFO =
      Pair.of("commit_num", "INT64");
  public static final Pair<String, String> NEPTUNE_COMMIT_NUM_SHADOW_INFO_PG_DIALECT =
      Pair.of("commit_num", "bigint");

  public static final String NEPTUNE_OP_NUM_KEY = "_metadata_op_num";
  public static final Pair<String, String> NEPTUNE_OP_NUM_SHADOW_INFO = Pair.of("op_num", "INT64");
  public static final Pair<String, String> NEPTUNE_OP_NUM_SHADOW_INFO_PG_DIALECT =
      Pair.of("op_num", "bigint");

  /* Mapping from event metadata keys to shadow table columns for GoogleSQL dialect. */
  public static final Map<String, Pair<String, String>> NEPTUNE_SORT_ORDER =
      ImmutableMap.of(
          NEPTUNE_TIMESTAMP_KEY,
          NEPTUNE_TIMESTAMP_SHADOW_INFO,
          NEPTUNE_COMMIT_NUM_KEY,
          NEPTUNE_COMMIT_NUM_SHADOW_INFO,
          NEPTUNE_OP_NUM_KEY,
          NEPTUNE_OP_NUM_SHADOW_INFO);

  /* Mapping from event metadata keys to shadow table columns for PostgreSQL dialect. */
  public static final Map<String, Pair<String, String>> NEPTUNE_SORT_ORDER_PG_DIALECT =
      ImmutableMap.of(
          NEPTUNE_TIMESTAMP_KEY,
          NEPTUNE_TIMESTAMP_SHADOW_INFO_PG_DIALECT,
          NEPTUNE_COMMIT_NUM_KEY,
          NEPTUNE_COMMIT_NUM_SHADOW_INFO_PG_DIALECT,
          NEPTUNE_OP_NUM_KEY,
          NEPTUNE_OP_NUM_SHADOW_INFO_PG_DIALECT);

  @Override
  public String getSourceType() {
    return SourceConstants.NEPTUNE_SOURCE_TYPE;
  }

  @Override
  public boolean matchesSourceConfig(SourceConfig sourceConfig) {
    // Amazon Neptune streams directly via NeptuneStreamsIO rather than Google Cloud Datastream.
    return false;
  }

  @Override
  public Map<String, Pair<String, String>> getSortOrder(Dialect dialect) {
    if (dialect == Dialect.POSTGRESQL) {
      return NEPTUNE_SORT_ORDER_PG_DIALECT;
    }
    return NEPTUNE_SORT_ORDER;
  }

  @Override
  public ChangeEventContext createChangeEventContext(
      JsonNode changeEvent, Ddl ddl, Ddl shadowTableDdl, String shadowTablePrefix)
      throws ChangeEventConvertorException, InvalidChangeEventException, DroppedTableException {
    return new NeptuneChangeEventContext(changeEvent, ddl, shadowTableDdl, shadowTablePrefix);
  }

  @Override
  public ChangeEventSequence createChangeEventSequenceFromChangeEventContext(
      ChangeEventContext changeEventContext)
      throws ChangeEventConvertorException, InvalidChangeEventException {
    return NeptuneChangeEventSequence.createFromChangeEvent(changeEventContext);
  }

  @Override
  public ChangeEventSequence createChangeEventSequenceFromShadowTable(
      TransactionContext transactionContext,
      ChangeEventContext changeEventContext,
      Ddl shadowDdl,
      boolean useSqlStatements)
      throws ChangeEventSequenceCreationException, InvalidChangeEventException {
    return NeptuneChangeEventSequence.createFromShadowTable(
        transactionContext, changeEventContext, shadowDdl, useSqlStatements);
  }
}
