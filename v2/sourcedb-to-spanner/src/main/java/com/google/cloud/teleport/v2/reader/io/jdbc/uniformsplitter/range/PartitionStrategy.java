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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range;

/** How a table is partitioned into ranges before it is read. */
public enum PartitionStrategy {
  /**
   * Partition the key space of the partition columns (primary key by default) by repeatedly halving
   * it and counting rows in each range. This is the default.
   */
  PRIMARY_KEY,

  /**
   * Partition the table into ranges of physical row addresses (for example Oracle ROWID), planned
   * once from the table's storage layout. Each partition covers a fixed amount of allocated storage
   * and is read with a single range query. Used only for tables the dialect adapter reports as
   * eligible.
   */
  PHYSICAL_PARTITION
}
