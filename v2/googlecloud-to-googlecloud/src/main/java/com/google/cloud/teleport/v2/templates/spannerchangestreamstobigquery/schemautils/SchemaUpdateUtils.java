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
package com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.schemautils;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.Mod;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.ModColumnType;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.TrackedSpannerColumn;
import com.google.cloud.teleport.v2.templates.spannerchangestreamstobigquery.model.TrackedSpannerTable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.spanner.SpannerAccessor;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ValueCaptureType;
import org.json.JSONObject;

/**
 * The {@link SchemaUpdateUtils} provides methods that detects schema updates and updates stored
 * schema information.
 */
public class SchemaUpdateUtils {

  private static JSONObject parseNewValuesJson(@Nullable String newValuesJson) {
    if (newValuesJson == null || newValuesJson.isEmpty()) {
      return new JSONObject();
    }
    return new JSONObject(newValuesJson);
  }

  // Detect if a table/column in the mod is not in the stored schema information.
  public static boolean detectDiffColumnInMod(
      Mod mod, Map<String, TrackedSpannerTable> spannerTableByName) {
    TrackedSpannerTable spannerTable = spannerTableByName.get(mod.getTableName());
    if (spannerTable == null) {
      return true;
    }
    Set<String> keySetOfNewValuesJsonObject = parseNewValuesJson(mod.getNewValuesJson()).keySet();
    Set<String> nonPkColumnsNamesSet = spannerTable.getNonPkColumnsNamesSet();
    // Returns true if the stored schema doesn't contain a column in the mod
    return !nonPkColumnsNamesSet.containsAll(keySetOfNewValuesJsonObject);
  }

  // Update the stored schema information (spannerTableByName) by fetching from the mod.
  public static void updateStoredSchemaNewRow(
      Mod mod, Map<String, TrackedSpannerTable> spannerTableByName, Dialect dialect) {
    JSONObject keysJsonObject = new JSONObject(mod.getKeysJson());
    JSONObject newValuesJsonObject = parseNewValuesJson(mod.getNewValuesJson());
    String spannerTableName = mod.getTableName();
    Map<String, ModColumnType> modColumnTypeMap = mod.getRowTypeAsMap();
    // Create a new table for spannerTableName if it's not in spannerTableByName.
    if (!spannerTableByName.containsKey(spannerTableName)) {
      // Create an empty list of pk columns for the new table.
      List<TrackedSpannerColumn> pkColumns = new ArrayList<>();
      // Create an empty list of non-pk columns for the new table.
      List<TrackedSpannerColumn> nonPkColumns = new ArrayList<>();
      // Introduce the new table into spannerTableByName.
      TrackedSpannerTable spannerTableObj =
          new TrackedSpannerTable(spannerTableName, pkColumns, nonPkColumns);
      spannerTableByName.put(spannerTableName, spannerTableObj);
      // Populate pk columns from Mod to TrackedSpannerTable.
      for (String pkColumnName : keysJsonObject.keySet()) {
        ModColumnType spannerColumn = modColumnTypeMap.get(pkColumnName);
        String typeStr =
            TypesUtils.extractTypeFromTypeCode(new JSONObject(spannerColumn.getType().getCode()));
        spannerTableByName
            .get(spannerTableName)
            .addTrackedSpannerColumn(
                pkColumnName, typeStr, -1, (int) spannerColumn.getOrdinalPosition(), dialect);
      }
    }

    // Populate nonPkColumns from Mod to TrackedSpannerTable.
    Set<String> nonPkColumnsSet =
        spannerTableByName.get(spannerTableName).getNonPkColumnsNamesSet();
    for (String nonPkColumnName : newValuesJsonObject.keySet()) {
      if (!nonPkColumnsSet.contains(nonPkColumnName)) {
        ModColumnType spannerColumn = modColumnTypeMap.get(nonPkColumnName);
        String typeStr =
            TypesUtils.extractTypeFromTypeCode(new JSONObject(spannerColumn.getType().getCode()));
        spannerTableByName
            .get(spannerTableName)
            .addTrackedSpannerColumn(
                spannerColumn.getName(),
                typeStr,
                (int) spannerColumn.getOrdinalPosition(),
                -1,
                dialect);
      }
    }
  }

  // For NEW_VALUES and OLD_AND_NEW_VALUES, update the stored schema information
  // by looking up INFORMATION_SCHEMA at the mod's commit timestamp iff col in mod
  // is not a subset of the current stored schema information.
  // For NEW_ROW, update the stored schema information by fetching from the mod.
  public static Map<String, TrackedSpannerTable> updateStoredSchemaIfNeeded(
      SpannerAccessor spannerAccessor,
      String spannerChangeStream,
      Dialect dialect,
      Mod mod,
      Map<String, TrackedSpannerTable> spannerTableByName,
      RpcPriority rpcPriority) {
    if (!spannerTableByName.containsKey(mod.getTableName())
        || SchemaUpdateUtils.detectDiffColumnInMod(mod, spannerTableByName)) {
      if (mod.getValueCaptureType() != ValueCaptureType.NEW_ROW
          && mod.getValueCaptureType() != ValueCaptureType.NEW_ROW_AND_OLD_VALUES) {
        com.google.cloud.Timestamp spannerCommitTimestamp =
            com.google.cloud.Timestamp.ofTimeSecondsAndNanos(
                mod.getCommitTimestampSeconds(), mod.getCommitTimestampNanos());
        // TODO:b/322630434 Consider updating the schema only for one table at a time.
        spannerTableByName =
            new SpannerChangeStreamsUtils(
                    spannerAccessor.getDatabaseClient(),
                    spannerChangeStream,
                    dialect,
                    rpcPriority,
                    spannerCommitTimestamp)
                .getSpannerTableByName();
      } else {
        updateStoredSchemaNewRow(mod, spannerTableByName, dialect);
      }
    }
    return spannerTableByName;
  }
}
