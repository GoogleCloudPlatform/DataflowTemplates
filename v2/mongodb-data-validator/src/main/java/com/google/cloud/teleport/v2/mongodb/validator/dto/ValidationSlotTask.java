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
package com.google.cloud.teleport.v2.mongodb.validator.dto;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Sequential chain of {@link ValidationSlice}s executed within a single virtual concurrency slot,
 * mirroring {@code MongoDbBackfillReader.BackfillSlotTask} to strictly bound concurrent source and
 * target database cursors across the Dataflow cluster.
 */
public final class ValidationSlotTask implements Serializable {

  private static final long serialVersionUID = 1L;

  private final int slotId;
  private final int totalSlots;
  private final List<ValidationSlice> slices;

  public ValidationSlotTask(int slotId, int totalSlots, List<ValidationSlice> slices) {
    this.slotId = slotId;
    this.totalSlots = totalSlots;
    this.slices = slices != null ? slices : Collections.emptyList();
  }

  public int getSlotId() {
    return slotId;
  }

  public int getTotalSlots() {
    return totalSlots;
  }

  public List<ValidationSlice> getSlices() {
    return slices;
  }

  /**
   * Distributes validation slices across virtual concurrency slots using round-robin interleaving
   * so heavy collections are evenly balanced across slots.
   */
  public static List<ValidationSlotTask> distribute(
      List<ValidationSlice> slices, int maxConcurrentSlots) {
    if (slices == null || slices.isEmpty()) {
      return Collections.emptyList();
    }
    int numSlots = Math.min(Math.max(1, maxConcurrentSlots), slices.size());
    List<List<ValidationSlice>> buckets = new ArrayList<>(numSlots);
    for (int i = 0; i < numSlots; i++) {
      buckets.add(new ArrayList<>());
    }
    for (int i = 0; i < slices.size(); i++) {
      buckets.get(i % numSlots).add(slices.get(i));
    }
    List<ValidationSlotTask> tasks = new ArrayList<>(numSlots);
    for (int i = 0; i < numSlots; i++) {
      tasks.add(new ValidationSlotTask(i, numSlots, buckets.get(i)));
    }
    return tasks;
  }
}
