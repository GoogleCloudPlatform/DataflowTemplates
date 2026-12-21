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
package com.google.cloud.teleport.v2.writer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.TransactionOption;
import com.google.cloud.spanner.SpannerExceptionFactory;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.io.gcp.spanner.SpannerAccessor;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.apache.beam.sdk.options.ValueProvider.StaticValueProvider;
import org.junit.Test;
import org.mockito.MockedStatic;

public class SpannerWriteErrorReaderTest {

  private static final MutationGroup MUTATION_GROUP =
      MutationGroup.create(
          Mutation.newInsertOrUpdateBuilder("items").set("id").to(2).set("v").to("123456").build());

  private static final TransactionOption OPTION = Options.excludeTxnFromChangeStreams();

  @Test
  public void writeAndGetError_returnsSpannerError() {
    DatabaseClient databaseClient = mock(DatabaseClient.class);
    when(databaseClient.writeAtLeastOnceWithOptions(MUTATION_GROUP, OPTION))
        .thenThrow(
            SpannerExceptionFactory.newSpannerException(
                ErrorCode.FAILED_PRECONDITION,
                "New value exceeds the maximum size limit for this column in this database:"
                    + " items.v, size: 6, limit: 5."));

    String error = SpannerWriteErrorReader.writeAndGetError(databaseClient, MUTATION_GROUP, OPTION);

    assertEquals(
        "FAILED_PRECONDITION: New value exceeds the maximum size limit for this column in this"
            + " database: items.v, size: 6, limit: 5.",
        error);
  }

  @Test
  public void writeAndGetError_neverReturnsNullForAFailedWrite() {
    DatabaseClient databaseClient = mock(DatabaseClient.class);
    when(databaseClient.writeAtLeastOnceWithOptions(MUTATION_GROUP, OPTION))
        .thenThrow(new IllegalStateException());

    String error = SpannerWriteErrorReader.writeAndGetError(databaseClient, MUTATION_GROUP, OPTION);

    assertEquals("java.lang.IllegalStateException", error);
  }

  @Test
  public void writeAndGetError_returnsNullWhenWriteSucceeds() {
    DatabaseClient databaseClient = mock(DatabaseClient.class);

    String error = SpannerWriteErrorReader.writeAndGetError(databaseClient, MUTATION_GROUP, OPTION);

    assertNull(error);
    verify(databaseClient).writeAtLeastOnceWithOptions(MUTATION_GROUP, OPTION);
  }

  @Test
  public void transactionOptions_matchSpannerWriter() {
    SpannerConfig config =
        SpannerConfig.create().withRpcPriority(StaticValueProvider.of(Options.RpcPriority.LOW));

    TransactionOption[] options = SpannerWriteErrorReader.transactionOptions(config);

    // PriorityOption has no equals(), so check its type.
    assertEquals(2, options.length);
    assertEquals(Options.excludeTxnFromChangeStreams(), options[0]);
    assertEquals(Options.priority(Options.RpcPriority.LOW).getClass(), options[1].getClass());
  }

  @Test
  public void writeAndGetError_connectsOnceAndClosesOnTeardown() {
    SpannerConfig config = SpannerConfig.create();
    SpannerAccessor accessor = mock(SpannerAccessor.class);
    DatabaseClient databaseClient = mock(DatabaseClient.class);
    when(accessor.getDatabaseClient()).thenReturn(databaseClient);
    when(databaseClient.writeAtLeastOnceWithOptions(
            eq(MUTATION_GROUP), any(TransactionOption[].class)))
        .thenThrow(
            SpannerExceptionFactory.newSpannerException(ErrorCode.FAILED_PRECONDITION, "bad"));

    try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class)) {
      accessors.when(() -> SpannerAccessor.getOrCreate(config)).thenReturn(accessor);
      SpannerWriteErrorReader reader = new SpannerWriteErrorReader(config);

      assertEquals("FAILED_PRECONDITION: bad", reader.writeAndGetError(MUTATION_GROUP));
      assertEquals("FAILED_PRECONDITION: bad", reader.writeAndGetError(MUTATION_GROUP));
      reader.teardown();
      reader.teardown();

      accessors.verify(() -> SpannerAccessor.getOrCreate(config), times(1));
      verify(accessor, times(1)).close();
    }
  }
}
