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

import static com.google.common.truth.Truth.assertThat;

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link BoundaryQuery}. */
@RunWith(JUnit4.class)
public class BoundaryQueryTest {

  @Test
  public void testOfSql() {
    BoundaryQuery sqlOnly = BoundaryQuery.ofSql("SELECT MIN(id), MAX(id) FROM \"T\"");

    assertThat(sqlOnly.sql()).isEqualTo("SELECT MIN(id), MAX(id) FROM \"T\"");
    assertThat(sqlOnly.bindValues()).isEmpty();
    assertThat(sqlOnly.nonEmptyProbeSql()).isNull();
  }

  @Test
  public void testCreate() {
    BoundaryQuery query =
        BoundaryQuery.create(
            "SELECT partition_boundary, total_bytes FROM layout WHERE owner = ?",
            ImmutableList.of("HR"),
            "SELECT 1 FROM \"T\" WHERE ROWNUM = 1");

    assertThat(query.sql())
        .isEqualTo("SELECT partition_boundary, total_bytes FROM layout WHERE owner = ?");
    assertThat(query.bindValues()).containsExactly("HR");
    assertThat(query.nonEmptyProbeSql()).isEqualTo("SELECT 1 FROM \"T\" WHERE ROWNUM = 1");
  }

  @Test
  public void testCreate_nullBindValuesNormalizesToEmpty() {
    BoundaryQuery query = BoundaryQuery.create("SELECT 1", null, null);

    assertThat(query.sql()).isEqualTo("SELECT 1");
    assertThat(query.bindValues()).isEmpty();
    assertThat(query.nonEmptyProbeSql()).isNull();
  }
}
