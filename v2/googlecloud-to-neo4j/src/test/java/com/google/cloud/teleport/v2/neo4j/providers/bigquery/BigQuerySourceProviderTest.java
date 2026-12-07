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
package com.google.cloud.teleport.v2.neo4j.providers.bigquery;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.teleport.v2.neo4j.model.helpers.StepSequence;
import com.google.cloud.teleport.v2.neo4j.model.helpers.TargetQuerySpec.TargetQuerySpecBuilder;
import com.google.cloud.teleport.v2.neo4j.model.sources.BigQuerySource;
import com.google.cloud.teleport.v2.neo4j.transforms.Aggregation;
import com.google.cloud.teleport.v2.neo4j.transforms.SourceTransformations;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.neo4j.importer.v1.pipeline.NodeTargetStep;
import org.neo4j.importer.v1.pipeline.RelationshipTargetStep;
import org.neo4j.importer.v1.pipeline.TargetStep;
import org.neo4j.importer.v1.targets.NodeKeyConstraint;
import org.neo4j.importer.v1.targets.NodeMatchMode;
import org.neo4j.importer.v1.targets.NodeReference;
import org.neo4j.importer.v1.targets.NodeSchema;
import org.neo4j.importer.v1.targets.NodeTarget;
import org.neo4j.importer.v1.targets.PropertyMapping;
import org.neo4j.importer.v1.targets.RelationshipKeyConstraint;
import org.neo4j.importer.v1.targets.RelationshipSchema;
import org.neo4j.importer.v1.targets.RelationshipTarget;
import org.neo4j.importer.v1.targets.WriteMode;

public class BigQuerySourceProviderTest {

  @Rule
  public final transient TestPipeline pipeline =
      TestPipeline.create().enableAbandonedNodeEnforcement(false);

  @Test
  public void metadataDependencyDoesNotQueryBigQuery() {
    var provider =
        new BigQuerySourceProvider(new BigQuerySource("a-source", "SELECT 1"), new StepSequence());

    PCollection<Row> metadata = pipeline.apply("metadata", provider.queryMetadata());

    assertThat(metadata.getSchema().getFieldCount()).isEqualTo(0);
  }

  @Test
  public void querySourceRowsForTargetDoesNotGroupByAggregationFields() {
    var step =
        nodeTargetStep(
            List.of(
                new PropertyMapping("id", "id", null),
                new PropertyMapping("display_name", "name", null),
                new PropertyMapping("max_id", "max_id", null)),
            sourceTransformations(false, new Aggregation("MAX(id)", "max_id")));

    var sql = sqlFor(step, "SELECT id, display_name FROM `project.dataset.users`");

    assertThat(sql)
        .isEqualTo(
            "SELECT `id`, `display_name`, MAX(id) AS `max_id` FROM "
                + "(SELECT id, display_name FROM `project.dataset.users`) "
                + "GROUP BY `id`, `display_name`");
  }

  @Test
  public void querySourceRowsForTargetDoesNotGroupByAggregationFieldsWithGroupingEnabled() {
    var step =
        nodeTargetStep(
            List.of(
                new PropertyMapping("id", "id", null),
                new PropertyMapping("display_name", "name", null),
                new PropertyMapping("count", "count", null)),
            sourceTransformations(true, new Aggregation("COUNT(*)", "count")));

    var sql = sqlFor(step, "SELECT id, display_name FROM `project.dataset.users`");

    assertThat(sql)
        .isEqualTo(
            "SELECT `id`, `display_name`, COUNT(*) AS `count` FROM "
                + "(SELECT id, display_name FROM `project.dataset.users`) "
                + "GROUP BY `id`, `display_name`");
  }

  @Test
  public void querySourceRowsForTargetEscapesAggregationFieldNames() {
    var step =
        nodeTargetStep(
            List.of(
                new PropertyMapping("select", "select", null),
                new PropertyMapping("where", "where", null)),
            sourceTransformations(false, new Aggregation("COUNT(age)", "where")));

    var sql = sqlFor(step, "SELECT `select`, `age` FROM `project.dataset.users`");

    assertThat(sql)
        .isEqualTo(
            "SELECT `select`, COUNT(age) AS `where` FROM "
                + "(SELECT `select`, `age` FROM `project.dataset.users`) "
                + "GROUP BY `select`");
  }

  @Test
  public void querySourceRowsForTargetKeepsRelationshipEndpointKeys() {
    var step =
        relationshipTargetStep(
            List.of(
                new PropertyMapping("ID", "id", null),
                new PropertyMapping("CONTRACT_DATE", "contractDate", null),
                new PropertyMapping("ENTRIES", "entries", null)),
            sourceTransformations(false, new Aggregation("COUNT(*)", "ENTRIES")),
            relationshipNodeTarget("Person", new PropertyMapping("PERSON_ID", "id", null)),
            relationshipNodeTarget("Company", new PropertyMapping("COMPANY_ID", "id", null)));

    var sql = sqlFor(step, "SELECT ID, PERSON_ID, COMPANY_ID, CONTRACT_DATE FROM TABLE");

    assertThat(sql)
        .isEqualTo(
            "SELECT `ID`, `CONTRACT_DATE`, `PERSON_ID`, `COMPANY_ID`, COUNT(*) AS `ENTRIES` FROM "
                + "(SELECT ID, PERSON_ID, COMPANY_ID, CONTRACT_DATE FROM TABLE) "
                + "GROUP BY `ID`, `CONTRACT_DATE`, `PERSON_ID`, `COMPANY_ID` "
                + "ORDER BY `COMPANY_ID`");
  }

  private static String sqlFor(TargetStep step, String sourceQuery) {
    var provider =
        new BigQuerySourceProvider(new BigQuerySource("a-source", sourceQuery), new StepSequence());
    var transform =
        provider.querySourceRowsForTarget(new TargetQuerySpecBuilder().targetStep(step).build());
    assertThat(transform).isInstanceOf(BqQueryToRow.class);
    return ((BqQueryToRow) transform).getQuerySpec().getSql();
  }

  private static NodeTargetStep nodeTargetStep(
      List<PropertyMapping> properties, SourceTransformations transformations) {
    return new NodeTargetStep(
        new NodeTarget(
            true,
            "Person",
            "a-source",
            null,
            WriteMode.CREATE,
            List.of(transformations),
            List.of("Person"),
            properties,
            new NodeSchema(null, List.of(), null, null, null, null, null, null, null)),
        Set.of());
  }

  private static RelationshipTargetStep relationshipTargetStep(
      List<PropertyMapping> properties,
      SourceTransformations transformations,
      NodeTarget startNode,
      NodeTarget endNode) {
    var target =
        new RelationshipTarget(
            true,
            "WORKS_AT",
            "a-source",
            null,
            "WORKS_AT",
            WriteMode.CREATE,
            NodeMatchMode.MERGE,
            List.of(transformations),
            new NodeReference(startNode.getName()),
            new NodeReference(endNode.getName()),
            properties,
            new RelationshipSchema(
                null,
                List.of(new RelationshipKeyConstraint("key-ID", List.of("id"), null)),
                null,
                null,
                null,
                null,
                null,
                null,
                null));
    return new RelationshipTargetStep(
        target,
        new NodeTargetStep(startNode, Set.of()),
        new NodeTargetStep(endNode, Set.of()),
        Set.of());
  }

  private static NodeTarget relationshipNodeTarget(String label, PropertyMapping... keyProperties) {
    return new NodeTarget(
        true,
        label,
        "a-source",
        null,
        WriteMode.MERGE,
        List.of(),
        List.of(label),
        List.of(keyProperties),
        new NodeSchema(
            null,
            List.of(
                new NodeKeyConstraint(
                    "key-" + label,
                    label,
                    Stream.of(keyProperties).map(PropertyMapping::getTargetProperty).toList(),
                    null)),
            null,
            null,
            null,
            null,
            null,
            null,
            null));
  }

  private static SourceTransformations sourceTransformations(
      boolean enableGrouping, Aggregation... aggregations) {
    return new SourceTransformations(enableGrouping, List.of(aggregations), null, List.of(), -1);
  }
}
