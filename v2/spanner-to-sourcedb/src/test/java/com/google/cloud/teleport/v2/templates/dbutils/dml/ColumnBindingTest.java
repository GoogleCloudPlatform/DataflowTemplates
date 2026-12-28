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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link ColumnBinding}. */
@RunWith(JUnit4.class)
public final class ColumnBindingTest {

  private static final PreparedStatementValue A = PreparedStatementValue.ofString("a");
  private static final PreparedStatementValue OFFSET = PreparedStatementValue.ofString("+05:30");

  @Test
  public void testSinglePlaceholder() {
    ColumnBinding binding = ColumnBinding.of(A);

    assertEquals(ColumnBinding.PLACEHOLDER, binding.getPlaceholderSql());
    assertEquals(ImmutableList.of(A), binding.getParams());
  }

  @Test
  public void testSqlFragmentWithMultipleParameters() {
    ColumnBinding binding =
        ColumnBinding.of("CONVERT_TZ(?, '+00:00', ?)", ImmutableList.of(A, OFFSET));

    assertEquals("CONVERT_TZ(?, '+00:00', ?)", binding.getPlaceholderSql());
    assertEquals(ImmutableList.of(A, OFFSET), binding.getParams());
  }

  @Test
  public void testPlaceholderCountMustMatchParameterCount() {
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("F(?, ?)", ImmutableList.of(A)));
    assertThrows(
        IllegalArgumentException.class, () -> ColumnBinding.of("F()", ImmutableList.of(A)));
    assertThrows(NullPointerException.class, () -> ColumnBinding.of(null, ImmutableList.of()));
  }

  @Test
  public void testEqualsHashCodeAndToString() {
    ColumnBinding binding = ColumnBinding.of(A);
    ColumnBinding same = ColumnBinding.of(PreparedStatementValue.ofString("a"));

    assertEquals(binding, binding);
    assertEquals(binding, same);
    assertEquals(binding.hashCode(), same.hashCode());
    assertFalse(binding.equals(ColumnBinding.of(OFFSET)));
    assertFalse(binding.equals(ColumnBinding.of("BINARY(?)", ImmutableList.of(A))));
    assertFalse(binding.equals("?"));
    assertEquals(
        "ColumnBinding{placeholderSql=?, params=[PreparedStatementValue{value=a, sqlType=12}]}",
        binding.toString());
  }
}
