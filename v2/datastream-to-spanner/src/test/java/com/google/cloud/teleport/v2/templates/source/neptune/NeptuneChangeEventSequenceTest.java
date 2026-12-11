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
package com.google.cloud.teleport.v2.templates.source.neptune;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.TransactionContext;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventContext;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequence;
import com.google.cloud.teleport.v2.templates.datastream.ChangeEventSequenceComparisonException;
import org.junit.Test;

/** Unit tests for {@link NeptuneChangeEventSequence}. */
public final class NeptuneChangeEventSequenceTest {

  @Test
  public void testCompareByCommitNumFirst() {
    NeptuneChangeEventSequence earlier = new NeptuneChangeEventSequence(2000L, 1L, 10L);
    NeptuneChangeEventSequence later = new NeptuneChangeEventSequence(1000L, 2L, 1L);

    assertTrue(earlier.compareTo(later) < 0);
    assertTrue(later.compareTo(earlier) > 0);
  }

  @Test
  public void testCompareByOpNumWithinSameCommit() {
    NeptuneChangeEventSequence earlier = new NeptuneChangeEventSequence(1000L, 1L, 3L);
    NeptuneChangeEventSequence later = new NeptuneChangeEventSequence(1000L, 1L, 7L);

    assertTrue(earlier.compareTo(later) < 0);
    assertTrue(later.compareTo(earlier) > 0);
  }

  @Test
  public void testCompareByTimestampWhenCommitAndOpEqual() {
    NeptuneChangeEventSequence earlier = new NeptuneChangeEventSequence(1000L, 1L, 5L);
    NeptuneChangeEventSequence later = new NeptuneChangeEventSequence(1001L, 1L, 5L);

    assertTrue(earlier.compareTo(later) < 0);
    assertTrue(later.compareTo(earlier) > 0);
  }

  @Test
  public void testEqualSequence() {
    NeptuneChangeEventSequence s1 = new NeptuneChangeEventSequence(1000L, 1L, 5L);
    NeptuneChangeEventSequence s2 = new NeptuneChangeEventSequence(1000L, 1L, 5L);
    assertEquals(0, s1.compareTo(s2));
  }

  @Test
  public void testCompareMismatchedTypeThrows() {
    NeptuneChangeEventSequence s1 = new NeptuneChangeEventSequence(1000L, 1L, 5L);
    ChangeEventSequence other = mock(ChangeEventSequence.class);
    assertThrows(ChangeEventSequenceComparisonException.class, () -> s1.compareTo(other));
  }

  @Test
  public void testCreateFromShadowTableReturnsNullWhenRowMissing() throws Exception {
    TransactionContext txn = mock(TransactionContext.class);
    ChangeEventContext ctx = mock(ChangeEventContext.class);
    when(ctx.getShadowTable()).thenReturn("shadow_Person");
    when(ctx.getPrimaryKey()).thenReturn(Key.of("v-1"));
    when(ctx.getSafeShadowColumn(any())).thenReturn("col");
    when(txn.readRow(any(), any(), any())).thenReturn(null);

    assertNull(
        NeptuneChangeEventSequence.createFromShadowTable(txn, ctx, Ddl.builder().build(), false));
  }
}
