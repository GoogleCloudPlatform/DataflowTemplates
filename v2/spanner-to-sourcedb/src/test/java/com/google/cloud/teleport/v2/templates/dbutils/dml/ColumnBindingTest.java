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
package com.google.cloud.teleport.v2.templates.dbutils.dml;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ColumnBinding}. */
@RunWith(JUnit4.class)
public final class ColumnBindingTest {

  @Test
  public void ofSingleValue_createsDefaultPlaceholder() {
    PreparedStatementValue val = PreparedStatementValue.ofString("abc");
    ColumnBinding binding = ColumnBinding.of(val);
    assertThat(binding.getPlaceholderSql()).isEqualTo("?");
    assertThat(binding.getParams()).containsExactly(val);
    assertThat(binding.isSqlNull()).isFalse();
  }

  @Test
  public void ofCustomFragment_validatesPlaceholderCountAndSkipsEscapedDoubleQuestionMarks() {
    PreparedStatementValue val = PreparedStatementValue.ofUntypedString("2023-05-18T00:00:00Z");
    ColumnBinding cast = ColumnBinding.of("?::timestamptz", ImmutableList.of(val));
    assertThat(cast.getPlaceholderSql()).isEqualTo("?::timestamptz");
    assertThat(cast.getParams()).containsExactly(val);
    assertThat(cast).isEqualTo(ColumnBinding.of("?::timestamptz", ImmutableList.of(val)));
    assertThat(cast.hashCode())
        .isEqualTo(ColumnBinding.of("?::timestamptz", ImmutableList.of(val)).hashCode());

    // pgjdbc escapes literal PostgreSQL '?' operators as '??'; only unescaped '?' counts.
    ColumnBinding withEscapedOp = ColumnBinding.of("? ?? ?", ImmutableList.of(val, val));
    assertThat(withEscapedOp.getParams()).hasSize(2);
    ColumnBinding onlyEscapedOp = ColumnBinding.of("col ?? 'key'", ImmutableList.of());
    assertThat(onlyEscapedOp.getParams()).isEmpty();
    ColumnBinding oddQuestionMarks = ColumnBinding.of("???", ImmutableList.of(val));
    assertThat(oddQuestionMarks.getParams()).containsExactly(val);
    ColumnBinding evenQuestionMarks = ColumnBinding.of("????", ImmutableList.of());
    assertThat(evenQuestionMarks.getParams()).isEmpty();

    // Defensive copy prevents external mutation of the params list.
    List<PreparedStatementValue> mutableParams = new ArrayList<>();
    mutableParams.add(val);
    ColumnBinding copied = ColumnBinding.of("?", mutableParams);
    mutableParams.clear();
    assertThat(copied.getParams()).containsExactly(val);
  }

  @Test
  public void ofNull_marksBindingAsSqlNullEvenWithCastFragment() {
    ColumnBinding plainNull = ColumnBinding.ofNull(Types.NULL);
    assertThat(plainNull.getPlaceholderSql()).isEqualTo("?");
    assertThat(plainNull.getParams()).containsExactly(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(plainNull.isSqlNull()).isTrue();

    ColumnBinding castNull = ColumnBinding.ofNull("?::timestamptz", Types.NULL);
    assertThat(castNull.getPlaceholderSql()).isEqualTo("?::timestamptz");
    assertThat(castNull.getParams()).containsExactly(PreparedStatementValue.nullValue(Types.NULL));
    assertThat(castNull.isSqlNull()).isTrue();

    ColumnBinding twoNulls =
        ColumnBinding.of(
            "COALESCE(?, ?)",
            ImmutableList.of(
                PreparedStatementValue.nullValue(Types.NULL),
                PreparedStatementValue.nullValue(Types.NULL)));
    assertThat(twoNulls.isSqlNull()).isFalse();
  }

  @Test
  public void of_rejectsMismatchedPlaceholdersOrNullArguments() {
    PreparedStatementValue val = PreparedStatementValue.ofString("abc");
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("?, ?", ImmutableList.of(val)));
    assertThrows(IllegalArgumentException.class, () -> ColumnBinding.of("?", ImmutableList.of()));
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("x", ImmutableList.of(val)));
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("??", ImmutableList.of(val)));
    assertThrows(IllegalArgumentException.class, () -> ColumnBinding.of("", ImmutableList.of()));
    assertThrows(IllegalArgumentException.class, () -> ColumnBinding.of("   ", ImmutableList.of()));
    assertThrows(IllegalArgumentException.class, () -> ColumnBinding.ofNull("?, ?", Types.NULL));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of((PreparedStatementValue) null));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of(null, ImmutableList.of(val)));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of("?", null));
    assertThrows(
        NullPointerException.class,
        () -> ColumnBinding.of("?", Arrays.asList((PreparedStatementValue) null)));
    assertThrows(NullPointerException.class, () -> ColumnBinding.ofNull(null, Types.NULL));

    ColumnBinding plain = ColumnBinding.of(val);
    assertThat(plain).isEqualTo(plain);
    assertThat(plain).isNotEqualTo(ColumnBinding.of("?::text", ImmutableList.of(val)));
    assertThat(plain).isNotEqualTo(ColumnBinding.ofNull(Types.NULL));
    assertThat(plain).isNotEqualTo("not-a-binding");
  }

  @Test
  public void toString_redactsRawParameterValues() {
    ColumnBinding binding = ColumnBinding.of(PreparedStatementValue.ofString("super-secret-value"));
    assertThat(binding.toString()).doesNotContain("super-secret-value");
    assertThat(binding.toString()).contains("placeholderSql=?");
    assertThat(binding.toString()).contains("length=18");
  }
}
