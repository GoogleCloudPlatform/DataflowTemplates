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

import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.source.neptune.NeptunePartitionSplitter.NeptunePartition;
import com.google.cloud.teleport.v2.source.neptune.NeptuneTableSpec.EntityKind;
import com.google.common.collect.ImmutableList;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Wait.OnSignal;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.T;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Beam {@link PTransform} that reads a logical Neptune Property Graph table (vertex label or edge
 * label) in parallel across {@link NeptunePartition} slices using keyset pagination over Gremlin.
 */
public final class NeptuneTableReaderTransform extends PTransform<PBegin, PCollection<SourceRow>> {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneTableReaderTransform.class);

  private final NeptuneDataSource dataSource;
  private final SourceSchemaReference schemaReference;
  private final NeptuneTableSpec tableSpec;
  @Nullable private final OnSignal<?> waitOnSignal;

  public NeptuneTableReaderTransform(
      NeptuneDataSource dataSource,
      SourceSchemaReference schemaReference,
      NeptuneTableSpec tableSpec,
      @Nullable OnSignal<?> waitOnSignal) {
    this.dataSource = dataSource;
    this.schemaReference = schemaReference;
    this.tableSpec = tableSpec;
    this.waitOnSignal = waitOnSignal;
  }

  @Override
  public PCollection<SourceRow> expand(PBegin input) {
    ImmutableList<NeptunePartition> partitions =
        NeptunePartitionSplitter.split(dataSource.numPartitions());

    PCollection<NeptunePartition> partitionPCollection =
        input.apply(
            "CreatePartitions",
            Create.of(partitions).withCoder(SerializableCoder.of(NeptunePartition.class)));

    if (waitOnSignal != null) {
      @SuppressWarnings("unchecked")
      OnSignal<NeptunePartition> typedWait = (OnSignal<NeptunePartition>) waitOnSignal;
      partitionPCollection = partitionPCollection.apply("WaitOnParentLevel", typedWait);
    }

    if (partitions.size() > 1) {
      partitionPCollection =
          partitionPCollection.apply("ReshufflePartitions", Reshuffle.viaRandomKey());
    }

    return partitionPCollection
        .apply(
            "ReadNeptunePartition",
            ParDo.of(new ReadNeptunePartitionDoFn(dataSource, schemaReference, tableSpec)))
        .setCoder(SerializableCoder.of(SourceRow.class));
  }

  static final class ReadNeptunePartitionDoFn extends DoFn<NeptunePartition, SourceRow> {

    private final NeptuneDataSource dataSource;
    private final NeptuneTableSpec tableSpec;
    private final NeptuneRowMapper rowMapper;

    private transient Cluster cluster;
    private transient GraphTraversalSource g;

    ReadNeptunePartitionDoFn(
        NeptuneDataSource dataSource,
        SourceSchemaReference schemaReference,
        NeptuneTableSpec tableSpec) {
      this.dataSource = dataSource;
      this.tableSpec = tableSpec;
      this.rowMapper = new NeptuneRowMapper(schemaReference, tableSpec);
    }

    @Setup
    public void setup() {
      this.cluster = NeptuneGremlinClientFactory.buildCluster(dataSource);
      this.g = NeptuneGremlinClientFactory.createTraversalSource(cluster);
    }

    @ProcessElement
    public void processElement(ProcessContext context) {
      NeptunePartition partition = context.element();
      int batchSize = dataSource.fetchSize();
      String label = tableSpec.sourceTableName();
      Object lastId = null;
      long totalRead = 0L;

      LOG.info(
          "Starting Neptune read for {} '{}' partition {}/{} [{}, {}) with batchSize={}",
          tableSpec.entityKind(),
          label,
          partition.partitionIndex(),
          partition.totalPartitions(),
          partition.startIdInclusive(),
          partition.endIdExclusive(),
          batchSize);

      while (true) {
        List<Map<String, Object>> page = fetchPage(label, partition, lastId, batchSize);
        if (page.isEmpty()) {
          break;
        }
        Instant now = Instant.now();
        long readTimeMicros = now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000L;

        for (Map<String, Object> element : page) {
          context.output(rowMapper.map(element, readTimeMicros));
          lastId = element.get(NeptuneRowMapper.KEY_ID);
          totalRead++;
        }

        if (page.size() < batchSize) {
          break;
        }
      }

      LOG.info(
          "Completed Neptune read for {} '{}' partition {}/{}: {} elements",
          tableSpec.entityKind(),
          label,
          partition.partitionIndex(),
          partition.totalPartitions(),
          totalRead);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> fetchPage(
        String label, NeptunePartition partition, @Nullable Object lastId, int batchSize) {
      GraphTraversal<?, ?> traversal =
          (tableSpec.entityKind() == EntityKind.VERTEX)
              ? g.V().hasLabel(label)
              : g.E().hasLabel(label);

      if (partition.startIdInclusive() != null) {
        traversal = traversal.has(T.id, P.gte(partition.startIdInclusive()));
      }
      if (partition.endIdExclusive() != null) {
        traversal = traversal.has(T.id, P.lt(partition.endIdExclusive()));
      }
      if (lastId != null) {
        traversal = traversal.has(T.id, P.gt(lastId));
      }

      traversal = traversal.order().by(T.id).limit(batchSize);

      GraphTraversal<?, Map<String, Object>> projected;
      if (tableSpec.entityKind() == EntityKind.VERTEX) {
        projected =
            traversal
                .project(
                    NeptuneRowMapper.KEY_ID, NeptuneRowMapper.KEY_LABEL, NeptuneRowMapper.KEY_PROPS)
                .by(T.id)
                .by(T.label)
                .by(__.valueMap());
      } else {
        projected =
            traversal
                .project(
                    NeptuneRowMapper.KEY_ID,
                    NeptuneRowMapper.KEY_LABEL,
                    NeptuneRowMapper.KEY_FROM,
                    NeptuneRowMapper.KEY_TO,
                    NeptuneRowMapper.KEY_PROPS)
                .by(T.id)
                .by(T.label)
                .by(__.outV().id())
                .by(__.inV().id())
                .by(__.valueMap());
      }
      return projected.toList();
    }

    @Teardown
    public void teardown() {
      if (g != null) {
        try {
          g.close();
        } catch (Exception e) {
          LOG.warn("Error closing Neptune GraphTraversalSource", e);
        }
      }
      if (cluster != null) {
        try {
          cluster.close();
        } catch (Exception e) {
          LOG.warn("Error closing Neptune Gremlin Cluster", e);
        }
      }
    }
  }
}
