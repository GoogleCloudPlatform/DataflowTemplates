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
package com.google.cloud.teleport.v2.templates.transforms;

import com.google.cloud.teleport.v2.templates.dofn.ScaleTicksFn;
import com.google.cloud.teleport.v2.templates.model.DataGeneratorSchema;
import com.google.common.annotations.VisibleForTesting;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link PTransform} that takes a stream of periodic impulses (1 tick per second) and expands each
 * tick into the total number of root-table QPS declared by the schema side input.
 *
 * <p>To prevent single-key fan-out blowup (which can exceed Windmill's gRPC Protobuf frame limits
 * at high QPS when {@code PeriodicImpulse} is fused with tick expansion), each 1-second pulse is
 * first partitioned into up to {@link #DEFAULT_MAX_PARTITIONS} sub-tick keys using exact integer
 * division and remainder distribution, redistributed across workers via {@link
 * Redistribute#byKey()}, and only then expanded into individual ticks.
 */
public class GenerateTicks
    extends PTransform<PCollection<org.joda.time.Instant>, PCollection<Long>> {

  static final int DEFAULT_MAX_PARTITIONS = 1000;

  private final PCollectionView<DataGeneratorSchema> schemaView;
  private final int maxPartitions;

  public GenerateTicks(PCollectionView<DataGeneratorSchema> schemaView) {
    this(schemaView, DEFAULT_MAX_PARTITIONS);
  }

  @VisibleForTesting
  GenerateTicks(PCollectionView<DataGeneratorSchema> schemaView, int maxPartitions) {
    if (maxPartitions <= 0) {
      throw new IllegalArgumentException("maxPartitions must be positive, got: " + maxPartitions);
    }
    this.schemaView = schemaView;
    this.maxPartitions = maxPartitions;
  }

  @Override
  public PCollection<Long> expand(PCollection<Instant> input) {
    return input
        .apply(
            "PartitionTicks",
            ParDo.of(new PartitionTicksFn(schemaView, maxPartitions)).withSideInputs(schemaView))
        .setCoder(KvCoder.of(VarIntCoder.of(), KvCoder.of(VarLongCoder.of(), VarIntCoder.of())))
        .apply("RedistributeSubTicks", Redistribute.byKey())
        .apply("ScaleTicks", ParDo.of(new ScaleTicksFn()));
  }

  /**
   * Splits each 1-second {@link Instant} pulse into {@code min(totalQps, maxPartitions)} sub-tick
   * descriptors {@code KV<partitionId, KV<millis, count>>} such that the sum of {@code count}
   * across all partitions equals {@code totalQps} exactly.
   */
  private static class PartitionTicksFn extends DoFn<Instant, KV<Integer, KV<Long, Integer>>> {

    private static final Logger LOG = LoggerFactory.getLogger(PartitionTicksFn.class);

    private final PCollectionView<DataGeneratorSchema> schemaView;
    private final int maxPartitions;
    private transient DataGeneratorSchema cachedSchema;
    private transient int cachedTotalQps;

    PartitionTicksFn(PCollectionView<DataGeneratorSchema> schemaView, int maxPartitions) {
      this.schemaView = schemaView;
      this.maxPartitions = maxPartitions;
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      DataGeneratorSchema schema = c.sideInput(schemaView);

      if (cachedSchema != schema) {
        cachedTotalQps = ScaleTicksFn.totalRootQps(schema);
        cachedSchema = schema;
        LOG.info("Total QPS resolved to: {}", cachedTotalQps);
      }

      if (cachedTotalQps <= 0) {
        throw new IllegalStateException(
            "Total QPS must be greater than zero. Found: "
                + cachedTotalQps
                + " . Please verify your config.");
      }

      long millis = c.element().getMillis();
      int numPartitions = Math.min(cachedTotalQps, maxPartitions);
      int baseCount = cachedTotalQps / numPartitions;
      int remainder = cachedTotalQps % numPartitions;

      for (int partition = 0; partition < numPartitions; partition++) {
        int count = baseCount + (partition < remainder ? 1 : 0);
        c.output(KV.of(partition, KV.of(millis, count)));
      }
    }
  }
}
