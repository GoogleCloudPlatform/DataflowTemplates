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
package com.google.cloud.teleport.v2.templates.dofn;

import com.google.cloud.teleport.v2.templates.model.DataGeneratorSchema;
import com.google.cloud.teleport.v2.templates.model.DataGeneratorTable;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollectionView;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Splits each 1-second {@link Instant} pulse into {@code min(totalQps, maxPartitions)} sub-tick
 * descriptors {@code KV<partitionId, KV<millis, count>>} such that the sum of {@code count} across
 * all partitions equals {@code totalQps} exactly.
 */
public class PartitionTicksFn extends DoFn<Instant, KV<Integer, KV<Long, Integer>>> {

  private static final Logger LOG = LoggerFactory.getLogger(PartitionTicksFn.class);

  private final PCollectionView<DataGeneratorSchema> schemaView;
  private final int maxPartitions;
  private transient DataGeneratorSchema cachedSchema;
  private transient int cachedTotalQps;

  public PartitionTicksFn(PCollectionView<DataGeneratorSchema> schemaView, int maxPartitions) {
    this.schemaView = schemaView;
    this.maxPartitions = maxPartitions;
  }

  @ProcessElement
  public void processElement(ProcessContext c) {
    DataGeneratorSchema schema = c.sideInput(schemaView);

    if (cachedSchema != schema) {
      cachedTotalQps = totalRootQps(schema);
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

  /** Sums {@code insertQps} across every root table in the schema. */
  public static int totalRootQps(DataGeneratorSchema schema) {
    int total = 0;
    for (DataGeneratorTable table : schema.tables().values()) {
      if (table.isRoot()) {
        total += table.insertQps();
      }
    }
    return total;
  }
}
