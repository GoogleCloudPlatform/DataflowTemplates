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
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.convertors.ChangeEventTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.DroppedTableException;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.InvalidChangeEventException;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventConvertor;

/**
 * Amazon Neptune implementation of {@link ChangeEventContext} that populates shadow table mutations
 * with Neptune Streams ordering coordinates (timestamp, commit_num, op_num).
 */
public class NeptuneChangeEventContext extends ChangeEventContext {

  public NeptuneChangeEventContext(
      JsonNode changeEvent, Ddl ddl, Ddl shadowTableDdl, String shadowTablePrefix)
      throws ChangeEventConvertorException, InvalidChangeEventException, DroppedTableException {
    super(
        changeEvent,
        ddl,
        ddl.dialect() == Dialect.POSTGRESQL
            ? NeptuneDsToSpSourceConnector.NEPTUNE_SORT_ORDER_PG_DIALECT
            : NeptuneDsToSpSourceConnector.NEPTUNE_SORT_ORDER);
    this.shadowTablePrefix = shadowTablePrefix;
    this.shadowTable = shadowTablePrefix + this.dataTable;

    convertChangeEventToMutation(ddl, shadowTableDdl);
  }

  @Override
  protected Mutation generateShadowTableMutation(Ddl ddl, Ddl shadowDdl)
      throws ChangeEventConvertorException {
    Mutation.WriteBuilder builder =
        ChangeEventConvertor.changeEventToShadowTableMutationBuilder(
            shadowDdl, changeEvent, shadowTablePrefix);

    Long timestamp =
        ChangeEventTypeConvertor.toLong(
            changeEvent,
            NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY,
            /* requiredField= */ true);
    builder
        .set(getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_TIMESTAMP_KEY))
        .to(Value.int64(timestamp));

    Long commitNum =
        ChangeEventTypeConvertor.toLong(
            changeEvent,
            NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY,
            /* requiredField= */ false);
    if (commitNum == null) {
      commitNum = -1L;
    }
    builder
        .set(getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_COMMIT_NUM_KEY))
        .to(Value.int64(commitNum));

    Long opNum =
        ChangeEventTypeConvertor.toLong(
            changeEvent,
            NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY,
            /* requiredField= */ false);
    if (opNum == null) {
      opNum = -1L;
    }
    builder
        .set(getSafeShadowColumn(NeptuneDsToSpSourceConnector.NEPTUNE_OP_NUM_KEY))
        .to(Value.int64(opNum));

    return builder.build();
  }
}
