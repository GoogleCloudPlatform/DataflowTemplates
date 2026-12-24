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
import com.google.common.annotations.VisibleForTesting;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;

/**
 * Expands a partitioned sub-tick descriptor {@code KV<partitionId, KV<millis, count>>} into {@code
 * count} copies of the tick timestamp (in milliseconds).
 *
 * <p>Because each incoming 1-second pulse is partitioned and redistributed across workers before
 * reaching this DoFn, each invocation emits only a bounded slice of the total target QPS.
 */
public class ScaleTicksFn extends DoFn<KV<Integer, KV<Long, Integer>>, Long> {

  @ProcessElement
  public void processElement(
      @Element KV<Integer, KV<Long, Integer>> subTick, OutputReceiver<Long> out) {
    KV<Long, Integer> payload = subTick.getValue();
    Long millis = payload.getKey();
    int count = payload.getValue();
    for (int i = 0; i < count; i++) {
      out.output(millis);
    }
  }

  /** Sum {@code insertQps} across every root table in the schema. */
  @VisibleForTesting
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
