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
package com.google.cloud.teleport.v2.templates.neptune;

import static com.google.common.truth.Truth.assertThat;
import static org.apache.beam.it.truthmatchers.PipelineAsserts.assertThatResult;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Struct;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.teleport.metadata.DirectRunnerTest;
import com.google.cloud.teleport.metadata.TemplateIntegrationTest;
import com.google.cloud.teleport.v2.templates.SourceDbToSpanner;
import com.google.cloud.teleport.v2.templates.SourceDbToSpannerITBase;
import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.beam.it.common.PipelineLauncher;
import org.apache.beam.it.common.PipelineOperator;
import org.apache.beam.it.common.utils.ResourceManagerUtils;
import org.apache.beam.it.gcp.spanner.SpannerResourceManager;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * End-to-end POC integration test for {@link SourceDbToSpanner} migrating an Amazon Neptune
 * Property Graph (simulated via embedded Apache TinkerPop Gremlin Server) into Cloud Spanner
 * GoogleSQL with {@code CREATE PROPERTY GRAPH} and GQL traversal verification.
 */
@Category({TemplateIntegrationTest.class, DirectRunnerTest.class})
@TemplateIntegrationTest(SourceDbToSpanner.class)
@RunWith(JUnit4.class)
public class NeptuneDataTypesIT extends SourceDbToSpannerITBase {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneDataTypesIT.class);

  private static final String SPANNER_DDL_RESOURCE =
      "neptune/NeptuneDataTypesIT/neptune-GOOGLE_STANDARD_SQL-spanner-schema.sql";

  private PipelineLauncher.LaunchInfo jobInfo;
  private NeptuneResourceManager neptuneResourceManager;
  private SpannerResourceManager spannerResourceManager;

  @Before
  public void setUp() {
    neptuneResourceManager = setUpNeptuneResourceManager();
    spannerResourceManager = setUpSpannerResourceManager();
  }

  @After
  public void cleanUp() {
    ResourceManagerUtils.cleanResources(spannerResourceManager, neptuneResourceManager);
  }

  @Test
  public void testNeptunePropertyGraphToSpannerGraphEndToEnd() throws Exception {
    seedPropertyGraph();
    createSpannerDDL(spannerResourceManager, SPANNER_DDL_RESOURCE);

    Map<String, String> jobParams =
        Map.of(
            "numPartitions", "4",
            "fetchSize", "2",
            "maxConnections", "4");

    jobInfo =
        launchDataflowJob(
            getClass().getSimpleName(),
            null,
            null,
            neptuneResourceManager,
            spannerResourceManager,
            jobParams,
            null);

    PipelineOperator.Result result =
        pipelineOperator().waitUntilDone(createConfig(jobInfo, Duration.ofMinutes(15L)));
    assertThatResult(result).isLaunchFinished();

    assertZeroDlqFiles(jobInfo);
    validatePersonVertices();
    validateOrganizationVertices();
    validateKnowsEdges();
    validateWorksAtEdges();
    validateSpannerGraphGqlTraversal();
  }

  private void seedPropertyGraph() {
    neptuneResourceManager.executeTraversal(
        g -> {
          Vertex alice =
              g.addV("Person")
                  .property(T.id, "person-1")
                  .property("name", "Alice \uD83D\uDE80")
                  .property("age_byte", (byte) 127)
                  .property("rank_short", (short) 32767)
                  .property("score_int", 2147483647)
                  .property("visits_long", 9223372036854775807L)
                  .property("balance_unsigned", "18446744073709551615")
                  .property("rating_f32", 3.4028235e38f)
                  .property("rating_f64", 1.7976931348623157e308d)
                  .property("active", true)
                  .property("external_uuid", "123e4567-e89b-12d3-a456-426614174000")
                  .property("avatar_bytes", "SGVsbG8gTmVwdHVuZQ==")
                  .property("birth_date", "0001-01-01")
                  .property(
                      "created_at", java.util.Date.from(Instant.parse("2026-12-07T04:28:08.123Z")))
                  .property("duration_str", "P1Y2M3DT4H5M6.789S")
                  .property("location_wkt", "POINT(-122.4194 37.7749)")
                  .property(VertexProperty.Cardinality.set, "tags", "eng")
                  .property(VertexProperty.Cardinality.set, "tags", "graph")
                  .property(VertexProperty.Cardinality.list, "scores", -100L)
                  .property(VertexProperty.Cardinality.list, "scores", 0L)
                  .property(VertexProperty.Cardinality.list, "scores", 9223372036854775807L)
                  .property(VertexProperty.Cardinality.list, "embedding", 0.25f)
                  .property(VertexProperty.Cardinality.list, "embedding", -0.5f)
                  .property(VertexProperty.Cardinality.list, "embedding", 1.0f)
                  .property("metadata", "{\"level\":3,\"tier\":\"gold\"}")
                  .property("department", "Core")
                  .next();

          Vertex bob =
              g.addV("Person")
                  .property(T.id, "person-2")
                  .property("name", "Bob \u65E5\u672C\u8A9E")
                  .property("age_byte", (byte) -128)
                  .property("rank_short", (short) -32768)
                  .property("score_int", -2147483648)
                  .property("visits_long", -9223372036854775808L)
                  .property("balance_unsigned", "1234567890.123456789")
                  .property("rating_f32", -3.4028235e38f)
                  .property("rating_f64", -1.7976931348623157e308d)
                  .property("active", false)
                  .property("external_uuid", "00000000-0000-0000-0000-000000000000")
                  .property("avatar_bytes", "0xdeadbeef")
                  .property("birth_date", "2024-02-29")
                  .property(
                      "created_at", java.util.Date.from(Instant.parse("1970-01-01T00:00:00Z")))
                  .property("duration_str", "PT0S")
                  .property("location_wkt", "")
                  .property(VertexProperty.Cardinality.set, "tags", "ml")
                  .property(VertexProperty.Cardinality.list, "scores", 42L)
                  .property(VertexProperty.Cardinality.list, "embedding", 0.0f)
                  .property(VertexProperty.Cardinality.list, "embedding", 0.0f)
                  .property(VertexProperty.Cardinality.list, "embedding", 0.0f)
                  .property("metadata", "[1,\"two\",true]")
                  .next();

          // Sparse vertex exercising absent/NULL properties + schemaless JSON overflow.
          Vertex carol =
              g.addV("Person")
                  .property(T.id, "person-3")
                  .property("name", "Carol")
                  .property("active", true)
                  .property("birth_date", "9999-12-31")
                  .property("extra_note", "advisor")
                  .next();

          // Fourth vertex ensures multi-page cursor pagination with fetchSize=2.
          g.addV("Person")
              .property(T.id, "person-4")
              .property("name", "")
              .property("age_byte", (byte) 0)
              .property("rank_short", (short) 0)
              .property("score_int", 0)
              .property("visits_long", 0L)
              .property("balance_unsigned", "0")
              .property("rating_f32", 0.0f)
              .property("rating_f64", 0.0d)
              .property("active", false)
              .property("external_uuid", "ffffffff-ffff-ffff-ffff-ffffffffffff")
              .next();

          Vertex google =
              g.addV("Organization")
                  .property(T.id, "org-1")
                  .property("org_name", "Google")
                  .property("founded_year", 1998)
                  .property(
                      "founded_at", java.util.Date.from(Instant.parse("1998-09-04T00:00:00Z")))
                  .property("hq", "Mountain View")
                  .next();

          Vertex acme =
              g.addV("Organization")
                  .property(T.id, "org-2")
                  .property("org_name", "Acme Corp")
                  .property("founded_year", 2020)
                  .property(
                      "founded_at", java.util.Date.from(Instant.parse("2020-01-15T12:00:00Z")))
                  .next();

          g.addE("KNOWS")
              .from(alice)
              .to(bob)
              .property(T.id, "e-knows-1")
              .property("since", 2020L)
              .property("strength", 0.95d)
              .property("verified", true)
              .property("created_at", java.util.Date.from(Instant.parse("2020-05-01T10:30:00Z")))
              .property("context", "work")
              .iterate();

          g.addE("KNOWS")
              .from(bob)
              .to(carol)
              .property(T.id, "e-knows-2")
              .property("since", 2023L)
              .property("strength", 0.6d)
              .property("verified", false)
              .iterate();

          g.addE("WORKS_AT")
              .from(bob)
              .to(google)
              .property(T.id, "e-works-1")
              .property("role", "Staff Engineer")
              .property("start_date", "2021-03-15")
              .property("remote", true)
              .iterate();

          g.addE("WORKS_AT")
              .from(carol)
              .to(acme)
              .property(T.id, "e-works-2")
              .property("role", "Advisor")
              .property("start_date", "2024-02-29")
              .iterate();
        });
  }

  private void validatePersonVertices() {
    List<Struct> rows =
        spannerResourceManager.readTableRecords(
            "Person",
            "id",
            "name",
            "age_byte",
            "rank_short",
            "score_int",
            "visits_long",
            "balance_unsigned",
            "rating_f32",
            "rating_f64",
            "active",
            "external_uuid",
            "avatar_bytes",
            "birth_date",
            "created_at",
            "duration_str",
            "location_wkt",
            "tags",
            "scores",
            "embedding",
            "metadata",
            "properties");
    assertThat(rows).hasSize(4);

    Map<String, Struct> byId = indexById(rows);

    Struct alice = byId.get("person-1");
    assertThat(alice).isNotNull();
    assertThat(alice.getString("name")).isEqualTo("Alice \uD83D\uDE80");
    assertThat(alice.getLong("age_byte")).isEqualTo(127L);
    assertThat(alice.getLong("rank_short")).isEqualTo(32767L);
    assertThat(alice.getLong("score_int")).isEqualTo(2147483647L);
    assertThat(alice.getLong("visits_long")).isEqualTo(9223372036854775807L);
    assertThat(alice.getBigDecimal("balance_unsigned"))
        .isEqualTo(new BigDecimal("18446744073709551615"));
    assertThat(alice.getFloat("rating_f32")).isEqualTo(3.4028235e38f);
    assertThat(alice.getDouble("rating_f64")).isEqualTo(1.7976931348623157e308d);
    assertThat(alice.getBoolean("active")).isTrue();
    assertThat(alice.getUuid("external_uuid"))
        .isEqualTo(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"));
    assertThat(alice.getBytes("avatar_bytes"))
        .isEqualTo(ByteArray.copyFrom("Hello Neptune".getBytes(StandardCharsets.UTF_8)));
    assertThat(alice.getDate("birth_date")).isEqualTo(Date.fromYearMonthDay(1, 1, 1));
    assertThat(alice.getTimestamp("created_at"))
        .isEqualTo(Timestamp.parseTimestamp("2026-12-07T04:28:08.123Z"));
    assertThat(alice.getString("duration_str")).isEqualTo("P1Y2M3DT4H5M6.789S");
    assertThat(alice.getString("location_wkt")).isEqualTo("POINT(-122.4194 37.7749)");
    assertThat(alice.getStringList("tags")).containsExactly("eng", "graph");
    assertThat(alice.getLongList("scores"))
        .containsExactly(-100L, 0L, 9223372036854775807L)
        .inOrder();
    assertThat(alice.getFloatList("embedding")).containsExactly(0.25f, -0.5f, 1.0f).inOrder();
    assertThat(alice.getJson("metadata")).isEqualTo("{\"level\":3,\"tier\":\"gold\"}");
    assertThat(alice.getJson("properties")).isEqualTo("{\"department\":\"Core\"}");

    Struct bob = byId.get("person-2");
    assertThat(bob).isNotNull();
    assertThat(bob.getString("name")).isEqualTo("Bob \u65E5\u672C\u8A9E");
    assertThat(bob.getLong("age_byte")).isEqualTo(-128L);
    assertThat(bob.getLong("rank_short")).isEqualTo(-32768L);
    assertThat(bob.getLong("score_int")).isEqualTo(-2147483648L);
    assertThat(bob.getLong("visits_long")).isEqualTo(-9223372036854775808L);
    assertThat(bob.getBigDecimal("balance_unsigned"))
        .isEqualTo(new BigDecimal("1234567890.123456789"));
    assertThat(bob.getFloat("rating_f32")).isEqualTo(-3.4028235e38f);
    assertThat(bob.getDouble("rating_f64")).isEqualTo(-1.7976931348623157e308d);
    assertThat(bob.getBoolean("active")).isFalse();
    assertThat(bob.getUuid("external_uuid"))
        .isEqualTo(UUID.fromString("00000000-0000-0000-0000-000000000000"));
    assertThat(bob.getBytes("avatar_bytes"))
        .isEqualTo(
            ByteArray.copyFrom(new byte[] {(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef}));
    assertThat(bob.getDate("birth_date")).isEqualTo(Date.fromYearMonthDay(2024, 2, 29));
    assertThat(bob.getTimestamp("created_at"))
        .isEqualTo(Timestamp.parseTimestamp("1970-01-01T00:00:00Z"));
    assertThat(bob.getString("duration_str")).isEqualTo("PT0S");
    assertThat(bob.getString("location_wkt")).isEqualTo("");
    assertThat(bob.getStringList("tags")).containsExactly("ml");
    assertThat(bob.getLongList("scores")).containsExactly(42L);
    assertThat(bob.getFloatList("embedding")).containsExactly(0.0f, 0.0f, 0.0f).inOrder();
    assertThat(bob.getJson("metadata")).isEqualTo("[1,\"two\",true]");
    assertThat(bob.isNull("properties")).isTrue();

    Struct carol = byId.get("person-3");
    assertThat(carol).isNotNull();
    assertThat(carol.getString("name")).isEqualTo("Carol");
    assertThat(carol.getBoolean("active")).isTrue();
    assertThat(carol.getDate("birth_date")).isEqualTo(Date.fromYearMonthDay(9999, 12, 31));
    assertThat(carol.isNull("age_byte")).isTrue();
    assertThat(carol.isNull("balance_unsigned")).isTrue();
    assertThat(carol.isNull("external_uuid")).isTrue();
    assertThat(carol.isNull("avatar_bytes")).isTrue();
    assertThat(carol.isNull("created_at")).isTrue();
    assertThat(carol.isNull("tags")).isTrue();
    assertThat(carol.isNull("embedding")).isTrue();
    assertThat(carol.isNull("metadata")).isTrue();
    assertThat(carol.getJson("properties")).isEqualTo("{\"extra_note\":\"advisor\"}");

    Struct dave = byId.get("person-4");
    assertThat(dave).isNotNull();
    assertThat(dave.getString("name")).isEqualTo("");
    assertThat(dave.getLong("visits_long")).isEqualTo(0L);
    assertThat(dave.getBigDecimal("balance_unsigned")).isEqualTo(BigDecimal.ZERO);
    assertThat(dave.getUuid("external_uuid"))
        .isEqualTo(UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"));
    assertThat(dave.isNull("properties")).isTrue();
  }

  private void validateOrganizationVertices() {
    List<Struct> rows =
        spannerResourceManager.readTableRecords(
            "Organization", "id", "org_name", "founded_year", "founded_at", "properties");
    assertThat(rows).hasSize(2);

    Map<String, Struct> byId = indexById(rows);
    Struct google = byId.get("org-1");
    assertThat(google).isNotNull();
    assertThat(google.getString("org_name")).isEqualTo("Google");
    assertThat(google.getString("founded_year")).isEqualTo("1998");
    assertThat(google.getTimestamp("founded_at"))
        .isEqualTo(Timestamp.parseTimestamp("1998-09-04T00:00:00Z"));
    assertThat(google.getJson("properties")).isEqualTo("{\"hq\":\"Mountain View\"}");

    Struct acme = byId.get("org-2");
    assertThat(acme).isNotNull();
    assertThat(acme.getString("org_name")).isEqualTo("Acme Corp");
    assertThat(acme.getString("founded_year")).isEqualTo("2020");
    assertThat(acme.getTimestamp("founded_at"))
        .isEqualTo(Timestamp.parseTimestamp("2020-01-15T12:00:00Z"));
    assertThat(acme.isNull("properties")).isTrue();
  }

  private void validateKnowsEdges() {
    List<Struct> rows =
        spannerResourceManager.readTableRecords(
            "KNOWS",
            "id",
            "from_id",
            "to_id",
            "since",
            "strength",
            "verified",
            "created_at",
            "properties");
    assertThat(rows).hasSize(2);

    Map<String, Struct> byId = indexById(rows);
    Struct e1 = byId.get("e-knows-1");
    assertThat(e1).isNotNull();
    assertThat(e1.getString("from_id")).isEqualTo("person-1");
    assertThat(e1.getString("to_id")).isEqualTo("person-2");
    assertThat(e1.getLong("since")).isEqualTo(2020L);
    assertThat(e1.getDouble("strength")).isEqualTo(0.95d);
    assertThat(e1.getBoolean("verified")).isTrue();
    assertThat(e1.getTimestamp("created_at"))
        .isEqualTo(Timestamp.parseTimestamp("2020-05-01T10:30:00Z"));
    assertThat(e1.getJson("properties")).isEqualTo("{\"context\":\"work\"}");

    Struct e2 = byId.get("e-knows-2");
    assertThat(e2).isNotNull();
    assertThat(e2.getString("from_id")).isEqualTo("person-2");
    assertThat(e2.getString("to_id")).isEqualTo("person-3");
    assertThat(e2.getLong("since")).isEqualTo(2023L);
    assertThat(e2.getDouble("strength")).isEqualTo(0.6d);
    assertThat(e2.getBoolean("verified")).isFalse();
    assertThat(e2.isNull("created_at")).isTrue();
    assertThat(e2.isNull("properties")).isTrue();
  }

  private void validateWorksAtEdges() {
    List<Struct> rows =
        spannerResourceManager.readTableRecords(
            "WORKS_AT", "id", "from_id", "to_id", "role", "start_date", "properties");
    assertThat(rows).hasSize(2);

    Map<String, Struct> byId = indexById(rows);
    Struct w1 = byId.get("e-works-1");
    assertThat(w1).isNotNull();
    assertThat(w1.getString("from_id")).isEqualTo("person-2");
    assertThat(w1.getString("to_id")).isEqualTo("org-1");
    assertThat(w1.getString("role")).isEqualTo("Staff Engineer");
    assertThat(w1.getDate("start_date")).isEqualTo(Date.fromYearMonthDay(2021, 3, 15));
    assertThat(w1.getJson("properties")).isEqualTo("{\"remote\":true}");

    Struct w2 = byId.get("e-works-2");
    assertThat(w2).isNotNull();
    assertThat(w2.getString("from_id")).isEqualTo("person-3");
    assertThat(w2.getString("to_id")).isEqualTo("org-2");
    assertThat(w2.getString("role")).isEqualTo("Advisor");
    assertThat(w2.getDate("start_date")).isEqualTo(Date.fromYearMonthDay(2024, 2, 29));
    assertThat(w2.isNull("properties")).isTrue();
  }

  private void validateSpannerGraphGqlTraversal() {
    String gqlQuery =
        "GRAPH SocialGraph "
            + "MATCH (p:Person)-[k:KNOWS]->(f:Person)-[w:WORKS_AT]->(o:Organization) "
            + "RETURN p.id AS person_id, p.name AS person_name, f.name AS friend_name, "
            + "o.org_name AS org_name, k.since AS since, w.role AS role "
            + "ORDER BY p.id";

    ImmutableList<Struct> gqlRows = spannerResourceManager.runQuery(gqlQuery);
    LOG.info("Spanner Graph GQL traversal results: {}", gqlRows);
    assertThat(gqlRows).hasSize(2);

    Struct path1 = gqlRows.get(0);
    assertThat(path1.getString("person_id")).isEqualTo("person-1");
    assertThat(path1.getString("person_name")).isEqualTo("Alice \uD83D\uDE80");
    assertThat(path1.getString("friend_name")).isEqualTo("Bob \u65E5\u672C\u8A9E");
    assertThat(path1.getString("org_name")).isEqualTo("Google");
    assertThat(path1.getLong("since")).isEqualTo(2020L);
    assertThat(path1.getString("role")).isEqualTo("Staff Engineer");

    Struct path2 = gqlRows.get(1);
    assertThat(path2.getString("person_id")).isEqualTo("person-2");
    assertThat(path2.getString("person_name")).isEqualTo("Bob \u65E5\u672C\u8A9E");
    assertThat(path2.getString("friend_name")).isEqualTo("Carol");
    assertThat(path2.getString("org_name")).isEqualTo("Acme Corp");
    assertThat(path2.getLong("since")).isEqualTo(2023L);
    assertThat(path2.getString("role")).isEqualTo("Advisor");
  }

  private static Map<String, Struct> indexById(List<Struct> rows) {
    Map<String, Struct> byId = new HashMap<>();
    for (Struct row : rows) {
      byId.put(row.getString("id"), row);
    }
    return byId;
  }

  private static void assertZeroDlqFiles(PipelineLauncher.LaunchInfo info) {
    String outputDir = info.parameters().get("outputDirectory");
    if (outputDir == null || !outputDir.startsWith("gs://")) {
      return;
    }
    String dlqPath = outputDir.replaceAll("/$", "") + "/dlq/";
    String bucket = dlqPath.substring("gs://".length()).split("/")[0];
    String prefix = dlqPath.substring(("gs://" + bucket + "/").length());

    Storage storage =
        StorageOptions.newBuilder().setProjectId(info.projectId()).build().getService();
    List<String> dlqFiles =
        storage
            .list(bucket, BlobListOption.prefix(prefix))
            .streamAll()
            .map(BlobInfo::getName)
            .collect(Collectors.toList());
    LOG.info("Checking DLQ path gs://{}/{}, found files: {}", bucket, prefix, dlqFiles);
    assertThat(dlqFiles).isEmpty();
  }
}
