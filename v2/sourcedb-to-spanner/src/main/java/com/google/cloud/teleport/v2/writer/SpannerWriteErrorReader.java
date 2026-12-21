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

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.TransactionOption;
import com.google.common.annotations.VisibleForTesting;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.io.gcp.spanner.SpannerAccessor;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;

/**
 * Finds the Spanner error for a mutation group that {@link SpannerWriter} reported as failed.
 *
 * <p>Beam's SpannerIO reports failed mutation groups without the exception, so the error Spanner
 * returned is lost. This class applies the failed group to Spanner once more, on its own, and
 * returns the error message Spanner gives for it. If the write succeeds this time (for example the
 * first failure was transient), the row is now in Spanner and no error is returned.
 */
public class SpannerWriteErrorReader implements Serializable {

  private final SpannerConfig spannerConfig;

  private transient SpannerAccessor spannerAccessor;

  public SpannerWriteErrorReader(SpannerConfig spannerConfig) {
    this.spannerConfig = Objects.requireNonNull(spannerConfig, "spannerConfig cannot be null");
  }

  public void teardown() {
    if (spannerAccessor != null) {
      spannerAccessor.close();
      spannerAccessor = null;
    }
  }

  /**
   * Writes the mutation group to Spanner.
   *
   * @return the Spanner error message if Spanner rejects the write, or {@code null} if the write
   *     succeeds.
   */
  @Nullable
  public String writeAndGetError(MutationGroup mutationGroup) {
    // Connect on first use only, as most migrations have no failed rows.
    if (spannerAccessor == null) {
      spannerAccessor = SpannerAccessor.getOrCreate(spannerConfig);
    }
    return writeAndGetError(
        spannerAccessor.getDatabaseClient(), mutationGroup, transactionOptions(spannerConfig));
  }

  @VisibleForTesting
  @Nullable
  static String writeAndGetError(
      DatabaseClient databaseClient,
      MutationGroup mutationGroup,
      TransactionOption... transactionOptions) {
    try {
      databaseClient.writeAtLeastOnceWithOptions(mutationGroup, transactionOptions);
      return null;
    } catch (Exception e) {
      // Never return null for a failed write: null means the row was written and is not
      // dead-lettered.
      return e.getMessage() != null ? e.getMessage() : e.toString();
    }
  }

  /** The same transaction options {@link SpannerWriter} uses. */
  @VisibleForTesting
  static TransactionOption[] transactionOptions(SpannerConfig spannerConfig) {
    List<TransactionOption> options = new ArrayList<>();
    options.add(Options.excludeTxnFromChangeStreams());
    if (spannerConfig.getRpcPriority() != null && spannerConfig.getRpcPriority().get() != null) {
      options.add(Options.priority(spannerConfig.getRpcPriority().get()));
    }
    return options.toArray(new TransactionOption[0]);
  }
}
