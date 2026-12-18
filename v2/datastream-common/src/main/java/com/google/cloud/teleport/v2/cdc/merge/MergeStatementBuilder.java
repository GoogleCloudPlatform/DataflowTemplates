/*
 * Copyright (C) 2018 Google LLC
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
package com.google.cloud.teleport.v2.cdc.merge;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.text.StringSubstitutor;

/** Class {@link MergeStatementBuilder}. */
public class MergeStatementBuilder implements Serializable {

  public static final String STAGING_TABLE_NAME = "staging";
  public static final String REPLICA_TABLE_NAME = "replica";

  private final MergeConfiguration configuration;

  public MergeStatementBuilder(MergeConfiguration configuration) {
    this.configuration = configuration;
  }

  public String buildMergeStatement(
      String replicaTable,
      String stagingTable,
      List<String> primaryKeyFields,
      List<String> orderByFields,
      String deletedFieldName,
      List<String> allFields) {
    // Key/Value Map used to replace values in template
    Map<String, String> mergeQueryValues = new HashMap<>();

    mergeQueryValues.put("replicaTable", replicaTable);
    mergeQueryValues.put("replicaAlias", REPLICA_TABLE_NAME);
    mergeQueryValues.put("stagingAlias", STAGING_TABLE_NAME);
    mergeQueryValues.put("deleteColumn", quoteIdentifier(deletedFieldName));

    mergeQueryValues.put(
        "stagingViewSql",
        buildLatestViewOfStagingTable(
            stagingTable,
            allFields,
            primaryKeyFields,
            orderByFields,
            deletedFieldName,
            configuration.partitionRetention()));

    mergeQueryValues.put(
        "joinCondition",
        buildJoinConditions(primaryKeyFields, REPLICA_TABLE_NAME, STAGING_TABLE_NAME));
    mergeQueryValues.put("sortFieldsCompareSql", buildSortFieldComparisons(orderByFields));
    mergeQueryValues.put("mergeUpdateSql", buildUpdateStatement(allFields));
    mergeQueryValues.put("mergeInsertSql", buildInsertStatement(allFields));

    // Values are complete SQL fragments; do not expand placeholders inside them (e.g. from names).
    return new StringSubstitutor(mergeQueryValues, "{", "}")
        .setDisableSubstitutionInValues(true)
        .replace(configuration.mergeQueryTemplate());
  }

  public static String getPrimarySortField(List<String> orderByFields) {
    return orderByFields.get(0);
  }

  /** Returns {@code name} as a backtick-quoted BigQuery identifier. */
  static String quoteIdentifier(String name) {
    // BigQuery quoted identifiers use string-literal escaping; backslashes are escaped first.
    return "`"
        + name.replace("\\", "\\\\").replace("`", "\\`").replace("\r", "\\r").replace("\n", "\\n")
        + "`";
  }

  /*
   * The sort fields should sort based on the first field, and fall back
   * to the next fields only if all the preceding fields are equal (as a tie-breaker).
   */
  static String buildSortFieldComparisons(List<String> orderByFields) {
    List<String> comparisonClauses = new ArrayList<>();
    for (int i = 0; i < orderByFields.size(); i++) {
      String field = quoteIdentifier(orderByFields.get(i));
      List<String> precedingFields = orderByFields.subList(0, i);
      String currentFieldComparison =
          String.format("%s.%s < %s.%s", REPLICA_TABLE_NAME, field, STAGING_TABLE_NAME, field);
      String precedingFieldsComparison =
          precedingFields.stream()
              .map(MergeStatementBuilder::quoteIdentifier)
              .map(
                  precedingField ->
                      String.format(
                          "%s.%s = %s.%s",
                          REPLICA_TABLE_NAME, precedingField, STAGING_TABLE_NAME, precedingField))
              .collect(Collectors.joining(" AND "));
      String fieldClause =
          precedingFieldsComparison.isEmpty()
              ? String.format("(%s)", currentFieldComparison)
              : String.format("((%s) AND %s)", precedingFieldsComparison, currentFieldComparison);
      comparisonClauses.add(fieldClause);
    }
    String joinedComparisonClauses = String.join(" OR ", comparisonClauses);
    return String.format("(%s)", joinedComparisonClauses);
  }

  public static final String LATEST_FROM_STAGING_TEMPLATE = "SELECT %s FROM (%s) WHERE row_num=1";

  private String buildLatestViewOfStagingTable(
      String stagingTable,
      List<String> allFields,
      List<String> primaryKeyFields,
      List<String> orderByFields,
      String deletedFieldName,
      Integer daysOfRetention) {
    String commaSeparatedFields = joinStringFields(",", allFields);

    return String.format(
        LATEST_FROM_STAGING_TEMPLATE,
        commaSeparatedFields,
        buildPartitionedByPKAndSorted(
            stagingTable, allFields, primaryKeyFields, orderByFields, deletedFieldName));
  }

  private static String joinStringFields(String delimiter, List<String> fields) {
    return fields.stream()
        .map(MergeStatementBuilder::quoteIdentifier)
        .collect(Collectors.joining(delimiter));
  }

  public static final String PARTITION_BY_PK_AND_SORT_TEMPLATE =
      String.join(
          "",
          "SELECT %s, ROW_NUMBER() OVER (",
          "PARTITION BY %s ",
          "ORDER BY %s%s) as row_num ",
          "FROM `%s` %s");

  private String buildPartitionedByPKAndSorted(
      String stagingTable,
      List<String> allFields,
      List<String> primaryKeyFields,
      List<String> orderByFields,
      String deletedFieldName) {
    String commaSeparatedFields = joinStringFields(",", allFields);
    String commaSeparatedPKFields = joinStringFields(", ", primaryKeyFields);
    return String.format(
        PARTITION_BY_PK_AND_SORT_TEMPLATE,
        commaSeparatedFields,
        commaSeparatedPKFields,
        buildOrderByFieldsSql(orderByFields),
        buildDeletedFieldSql(deletedFieldName),
        stagingTable,
        buildRetentionWhereClause(deletedFieldName));
  }

  private String buildOrderByFieldsSql(List<String> orderByFields) {
    String orderByFieldSql = "";

    for (String field : orderByFields) {
      if (orderByFieldSql == "") {
        orderByFieldSql = String.format("%s DESC", quoteIdentifier(field));
      } else {
        orderByFieldSql = orderByFieldSql + String.format(", %s DESC", quoteIdentifier(field));
      }
    }

    return orderByFieldSql;
  }

  private String buildDeletedFieldSql(String deletedFieldName) {
    return String.format(", %s ASC", quoteIdentifier(deletedFieldName));
  }

  // The logic is overly complex to help ensure the BigQuery query plan correctly
  // uses the _PARTITIONTIME field.
  // Use of Coalesce retrieves data in the buffer (null time) as now. This does not affect
  // the query plan.
  // WHERE (AFTER_YESTERDAY) AND (AFTER_TODAY OR (AFTER_YESTERDAY AND IS_DELETED))
  // The first block pre-filters all the data we might need ie (IN_BUFFER OR AFTER_YESTERDAY)
  // The second block re-filters that data for all recent changes or older deletes.
  // This ensures out of order deletes are not mishandled.
  public static final String RETENTION_WHERE_TEMPLATE =
      String.join(
          "",
          "WHERE ",
          "COALESCE(_PARTITIONTIME, CURRENT_TIMESTAMP()) >= ",
          "TIMESTAMP(DATE_ADD(CURRENT_DATE(), INTERVAL -%s DAY)) ",
          "AND (COALESCE(_PARTITIONTIME, CURRENT_TIMESTAMP()) >= ",
          "TIMESTAMP(DATE_ADD(CURRENT_DATE(), INTERVAL -%s DAY))",
          "    OR (_PARTITIONTIME >= TIMESTAMP(DATE_ADD(CURRENT_DATE(), INTERVAL -%s DAY))",
          "        AND %s))");

  String buildRetentionWhereClause(String deletedFieldName) {
    if (configuration.supportPartitionedTables()) {
      return String.format(
          RETENTION_WHERE_TEMPLATE,
          configuration.partitionRetention() + 1,
          configuration.partitionRetention(),
          configuration.partitionRetention() + 1,
          quoteIdentifier(deletedFieldName));
    } else {
      return "";
    }
  }

  static String buildJoinConditions(
      List<String> primaryKeyFields, final String leftTableName, final String rightTableName) {
    List<String> equalityConditions =
        primaryKeyFields.stream()
            .map(MergeStatementBuilder::quoteIdentifier)
            .map(col -> String.format("%s.%s = %s.%s", leftTableName, col, rightTableName, col))
            .collect(Collectors.toList());
    return String.join(" AND ", equalityConditions);
  }

  static final String UPDATE_STATEMENT = "UPDATE SET %s";

  static String buildUpdateStatement(List<String> allFields) {
    List<String> assignmentStatements =
        allFields.stream()
            .map(MergeStatementBuilder::quoteIdentifier)
            .map(column -> String.format("%s = %s.%s", column, STAGING_TABLE_NAME, column))
            .collect(Collectors.toList());

    return String.format(UPDATE_STATEMENT, String.join(", ", assignmentStatements));
  }

  static final String INSERT_STATEMENT = "INSERT(%s) VALUES (%s)";

  static String buildInsertStatement(List<String> allFields) {
    List<String> changelogPrefixedFields =
        allFields.stream()
            .map(f -> String.format("%s.%s", STAGING_TABLE_NAME, quoteIdentifier(f)))
            .collect(Collectors.toList());
    return String.format(
        INSERT_STATEMENT,
        String.join(", ", joinStringFields(",", allFields)),
        String.join(", ", changelogPrefixedFields));
  }
}
