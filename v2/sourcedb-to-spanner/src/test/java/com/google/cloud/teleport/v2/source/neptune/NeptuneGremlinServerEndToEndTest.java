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
package com.google.cloud.teleport.v2.source.neptune;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.constants.SourceDbToSpannerConstants;
import com.google.cloud.teleport.v2.reader.ReaderImpl;
import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.transform.ReaderTransform;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.migrations.schema.IdentityMapper;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.templates.RowContext;
import com.google.cloud.teleport.v2.transformer.SourceRowToMutationDoFn;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.util.ser.Serializers;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * End-to-end DirectRunner tests backed by an in-JVM Apache TinkerPop {@link GremlinServer} and
 * TinkerGraph simulating Amazon Neptune DB Property Graph over the real Gremlin WebSocket wire
 * protocol.
 */
@RunWith(JUnit4.class)
public class NeptuneGremlinServerEndToEndTest {

  @ClassRule public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static GremlinServer gremlinServer;
  private static int gremlinPort;

  @BeforeClass
  public static void startGremlinServer() throws Exception {
    gremlinPort = findFreePort();
    File propsFile = TEMP_FOLDER.newFile("tinkergraph.properties");
    Properties props = new Properties();
    props.setProperty(
        "gremlin.graph", "org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph");
    props.setProperty("gremlin.tinkergraph.vertexIdManager", "ANY");
    props.setProperty("gremlin.tinkergraph.edgeIdManager", "ANY");
    try (FileOutputStream fos = new FileOutputStream(propsFile)) {
      props.store(fos, "TinkerGraph test config");
    }

    Settings settings = new Settings();
    settings.host = "127.0.0.1";
    settings.port = gremlinPort;
    settings.graphs = new HashMap<>();
    settings.graphs.put("graph", propsFile.getAbsolutePath());

    Settings.SerializerSettings graphBinary = new Settings.SerializerSettings();
    graphBinary.className = Serializers.GRAPHBINARY_V1.simpleInstance().getClass().getName();
    graphBinary.config = Map.of("serializeResultToString", false);
    settings.serializers = List.of(graphBinary);

    gremlinServer = new GremlinServer(settings);
    gremlinServer.start().join();
    gremlinServer
        .getServerGremlinExecutor()
        .getGraphManager()
        .putTraversalSource(
            "g",
            gremlinServer
                .getServerGremlinExecutor()
                .getGraphManager()
                .getGraph("graph")
                .traversal());

    // Populate graph over the real Gremlin driver to mirror live Neptune writes.
    NeptuneConnectionConfig setupConfig = createLocalConfig();
    NeptuneDataSource setupDs = NeptuneDataSource.fromConfig(setupConfig, 1, 100, 2);
    Cluster cluster = NeptuneGremlinClientFactory.buildCluster(setupDs);
    try (GraphTraversalSource g = NeptuneGremlinClientFactory.createTraversalSource(cluster)) {
      Vertex alice =
          g.addV("Person")
              .property(T.id, "p-1")
              .property("name", "Alice")
              .property("age", 30)
              .property("active", true)
              .property("score", 9.5f)
              .property("birth_date", "0001-01-01")
              .property("created_at", java.util.Date.from(Instant.parse("2026-12-07T04:28:08Z")))
              .property(VertexProperty.Cardinality.set, "tags", "eng")
              .property(VertexProperty.Cardinality.set, "tags", "graph")
              .property("department", "Core")
              .next();

      Vertex bob =
          g.addV("Person")
              .property(T.id, "p-2")
              .property("name", "Bob")
              .property("age", 25)
              .property("active", false)
              .property("score", 7.25f)
              .property("birth_date", "1995-06-15")
              .property("created_at", java.util.Date.from(Instant.parse("2026-01-01T00:00:00Z")))
              .property(VertexProperty.Cardinality.set, "tags", "ml")
              .next();

      Vertex carol =
          g.addV("Person")
              .property(T.id, "p-3")
              .property("name", "Carol")
              .property("age", 40)
              .property("active", true)
              .property("score", 8.0f)
              .property("extra_note", "advisor")
              .next();

      g.addE("KNOWS")
          .from(alice)
          .to(bob)
          .property(T.id, "e-1")
          .property("since", 2020L)
          .property("strength", 0.9)
          .property("context", "work")
          .iterate();

      g.addE("KNOWS")
          .from(bob)
          .to(carol)
          .property(T.id, "e-2")
          .property("since", 2023L)
          .property("strength", 0.6)
          .iterate();
    } finally {
      cluster.close();
    }
  }

  @AfterClass
  public static void stopGremlinServer() {
    if (gremlinServer != null) {
      gremlinServer.stop().join();
    }
  }

  private static int findFreePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static NeptuneConnectionConfig createLocalConfig() {
    NeptuneConnectionConfig config = new NeptuneConnectionConfig();
    config.setHost("127.0.0.1");
    config.setPort(gremlinPort);
    config.setEnableSsl(false);
    config.setUseIamAuth(false);
    config.setGraphName("local_neptune_sim");
    // Small fetchSize=2 forces multi-page cursor pagination across 3 vertices.
    config.setFetchSize(2);
    config.setMaxConnections(2);
    return config;
  }

  @Test
  public void testEndToEndPipeline_GoogleSqlDialectWithPaginationAndPartitions() {
    Ddl gsqlDdl =
        Ddl.builder(Dialect.GOOGLE_STANDARD_SQL)
            .createTable("Person")
            .column("id")
            .string()
            .max()
            .notNull()
            .endColumn()
            .column("name")
            .string()
            .max()
            .endColumn()
            .column("age")
            .int64()
            .endColumn()
            .column("active")
            .bool()
            .endColumn()
            .column("score")
            .float32()
            .endColumn()
            .column("birth_date")
            .date()
            .endColumn()
            .column("created_at")
            .timestamp()
            .endColumn()
            .column("tags")
            .array(Type.string())
            .endColumn()
            .column("properties")
            .json()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .createTable("KNOWS")
            .column("id")
            .string()
            .max()
            .notNull()
            .endColumn()
            .column("from_id")
            .string()
            .max()
            .notNull()
            .endColumn()
            .column("to_id")
            .string()
            .max()
            .notNull()
            .endColumn()
            .column("since")
            .int64()
            .endColumn()
            .column("strength")
            .float64()
            .endColumn()
            .column("properties")
            .json()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ISchemaMapper schemaMapper = new IdentityMapper(gsqlDdl);
    // Test with numPartitions=4 and fetchSize=2 to exercise both splitting and pagination.
    NeptuneDataSource ds = NeptuneDataSource.fromConfig(createLocalConfig(), 4, 2, 2);
    NeptuneIoWrapper ioWrapper =
        new NeptuneIoWrapper(ds, Arrays.asList("Person", "KNOWS"), gsqlDdl, schemaMapper, null);
    ReaderImpl reader = ReaderImpl.of(ioWrapper);
    ReaderTransform readerTransform = reader.getReaderTransform();

    PCollection<SourceRow> sourceRows =
        pipeline
            .apply("ReadNeptuneGsql", readerTransform.readTransform())
            .get(readerTransform.sourceRowTag());

    PCollectionTuple transformOut =
        sourceRows.apply(
            "TransformToMutationsGsql",
            ParDo.of(SourceRowToMutationDoFn.create(schemaMapper, null, false))
                .withOutputTags(
                    SourceDbToSpannerConstants.ROW_TRANSFORMATION_SUCCESS,
                    TupleTagList.of(
                        Arrays.asList(
                            SourceDbToSpannerConstants.ROW_TRANSFORMATION_ERROR,
                            SourceDbToSpannerConstants.FILTERED_EVENT_TAG))));

    PCollection<RowContext> success =
        transformOut
            .get(SourceDbToSpannerConstants.ROW_TRANSFORMATION_SUCCESS)
            .setCoder(SerializableCoder.of(RowContext.class));
    PCollection<RowContext> errors =
        transformOut
            .get(SourceDbToSpannerConstants.ROW_TRANSFORMATION_ERROR)
            .setCoder(SerializableCoder.of(RowContext.class));
    transformOut
        .get(SourceDbToSpannerConstants.FILTERED_EVENT_TAG)
        .setCoder(SerializableCoder.of(RowContext.class));

    PAssert.that(errors).empty();
    PAssert.that(success)
        .satisfies(
            rows -> {
              Map<String, Mutation> byKey = new HashMap<>();
              for (RowContext rc : rows) {
                Mutation m = rc.mutation();
                byKey.put(m.getTable() + ":" + m.asMap().get("id").getString(), m);
                // Ensure GCS Avro envelope builds cleanly for every row.
                assertThat(rc.row().toGcsRecord().get("tableName").toString())
                    .isEqualTo(m.getTable());
              }
              assertThat(byKey).hasSize(5);

              Mutation alice = byKey.get("Person:p-1");
              assertThat(alice.asMap().get("name")).isEqualTo(Value.string("Alice"));
              assertThat(alice.asMap().get("age")).isEqualTo(Value.int64(30L));
              assertThat(alice.asMap().get("active")).isEqualTo(Value.bool(true));
              assertThat(alice.asMap().get("score")).isEqualTo(Value.float32(9.5f));
              assertThat(alice.asMap().get("birth_date"))
                  .isEqualTo(Value.date(Date.fromYearMonthDay(1, 1, 1)));
              assertThat(alice.asMap().get("created_at"))
                  .isEqualTo(Value.timestamp(Timestamp.parseTimestamp("2026-12-07T04:28:08Z")));
              assertThat(alice.asMap().get("tags").getStringArray())
                  .containsExactly("eng", "graph");
              assertThat(alice.asMap().get("properties"))
                  .isEqualTo(Value.json("{\"department\":\"Core\"}"));

              Mutation carol = byKey.get("Person:p-3");
              assertThat(carol.asMap().get("birth_date")).isEqualTo(Value.date(null));
              assertThat(carol.asMap().get("properties"))
                  .isEqualTo(Value.json("{\"extra_note\":\"advisor\"}"));

              Mutation e1 = byKey.get("KNOWS:e-1");
              assertThat(e1.asMap().get("from_id")).isEqualTo(Value.string("p-1"));
              assertThat(e1.asMap().get("to_id")).isEqualTo(Value.string("p-2"));
              assertThat(e1.asMap().get("since")).isEqualTo(Value.int64(2020L));
              assertThat(e1.asMap().get("strength")).isEqualTo(Value.float64(0.9));
              assertThat(e1.asMap().get("properties"))
                  .isEqualTo(Value.json("{\"context\":\"work\"}"));
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testEndToEndPipeline_PostgreSqlDialectWithPgArraysAndJsonb() {
    Ddl pgDdl =
        Ddl.builder(Dialect.POSTGRESQL)
            .createTable("Person")
            .column("id")
            .pgVarchar()
            .notNull()
            .endColumn()
            .column("name")
            .pgVarchar()
            .endColumn()
            .column("age")
            .pgInt8()
            .endColumn()
            .column("score")
            .type(Type.pgFloat4())
            .endColumn()
            .column("birth_date")
            .pgDate()
            .endColumn()
            .column("tags")
            .type(Type.pgArray(Type.pgVarchar()))
            .endColumn()
            .column("properties")
            .pgJsonb()
            .endColumn()
            .primaryKey()
            .asc("id")
            .end()
            .endTable()
            .build();

    ISchemaMapper schemaMapper = new IdentityMapper(pgDdl);
    NeptuneDataSource ds = NeptuneDataSource.fromConfig(createLocalConfig(), 1, 2, 2);
    NeptuneIoWrapper ioWrapper =
        new NeptuneIoWrapper(ds, List.of("Person"), pgDdl, schemaMapper, null);
    ReaderImpl reader = ReaderImpl.of(ioWrapper);
    ReaderTransform readerTransform = reader.getReaderTransform();

    PCollection<SourceRow> sourceRows =
        pipeline
            .apply("ReadNeptunePg", readerTransform.readTransform())
            .get(readerTransform.sourceRowTag());

    PCollectionTuple transformOut =
        sourceRows.apply(
            "TransformToMutationsPg",
            ParDo.of(SourceRowToMutationDoFn.create(schemaMapper, null, false))
                .withOutputTags(
                    SourceDbToSpannerConstants.ROW_TRANSFORMATION_SUCCESS,
                    TupleTagList.of(
                        Arrays.asList(
                            SourceDbToSpannerConstants.ROW_TRANSFORMATION_ERROR,
                            SourceDbToSpannerConstants.FILTERED_EVENT_TAG))));

    PCollection<RowContext> success =
        transformOut
            .get(SourceDbToSpannerConstants.ROW_TRANSFORMATION_SUCCESS)
            .setCoder(SerializableCoder.of(RowContext.class));
    PCollection<RowContext> errors =
        transformOut
            .get(SourceDbToSpannerConstants.ROW_TRANSFORMATION_ERROR)
            .setCoder(SerializableCoder.of(RowContext.class));
    transformOut
        .get(SourceDbToSpannerConstants.FILTERED_EVENT_TAG)
        .setCoder(SerializableCoder.of(RowContext.class));

    PAssert.that(errors).empty();
    PAssert.that(success)
        .satisfies(
            rows -> {
              Map<String, Mutation> byId = new HashMap<>();
              for (RowContext rc : rows) {
                Mutation m = rc.mutation();
                byId.put(m.asMap().get("id").getString(), m);
              }
              assertThat(byId).hasSize(3);
              Mutation alice = byId.get("p-1");
              assertThat(alice.asMap().get("tags").getStringArray())
                  .containsExactly("eng", "graph");
              assertThat(alice.asMap().get("birth_date"))
                  .isEqualTo(Value.date(Date.fromYearMonthDay(1, 1, 1)));
              assertThat(alice.asMap().get("properties"))
                  .isEqualTo(
                      Value.pgJsonb(
                          "{\"active\":true,\"created_at\":\"2026-12-07T04:28:08Z\",\"department\":\"Core\"}"));
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
