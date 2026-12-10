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
package com.google.cloud.teleport.v2.cdc.merge;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.teleport.v2.cdc.merge.BigQueryMerger.BigQueryStatementIssuingFn;
import com.google.common.collect.ImmutableList;
import org.apache.beam.sdk.transforms.DoFn;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

/** Tests for {@link BigQueryMerger.BigQueryStatementIssuingFn} error handling. */
@RunWith(JUnit4.class)
public final class BigQueryMergerTest {
  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock private BigQuery bigQuery;
  @Mock private Dataset dataset;
  @Mock private DoFn<MergeInfo, Void>.ProcessContext context;

  private BigQueryStatementIssuingFn fn;

  @Before
  public void setUp() {
    MergeInfo mergeInfo =
        MergeInfo.create(
            "projectId",
            ImmutableList.of("id"),
            ImmutableList.of("timestamp"),
            "metadata_deleteField",
            TableId.of("projectId", "dataset", "staging_table"),
            TableId.of("projectId", "dataset", "table"),
            ImmutableList.of("id", "timestamp"),
            "job-id-dataset-table");
    when(context.element()).thenReturn(mergeInfo);
    when(bigQuery.getDataset("dataset")).thenReturn(dataset);
    when(dataset.getLocation()).thenReturn("US");
    fn = new BigQueryStatementIssuingFn(bigQuery, MergeConfiguration.bigQueryConfiguration());
  }

  @Test
  public void process_retryableBigQueryError_isRethrown() throws Exception {
    BigQueryException error = new BigQueryException(503, "Service unavailable");
    assertThat(error.isRetryable()).isTrue();
    when(bigQuery.query(any(QueryJobConfiguration.class), any(JobId.class))).thenThrow(error);

    BigQueryException thrown = assertThrows(BigQueryException.class, () -> fn.process(context));

    assertThat(thrown).isSameInstanceAs(error);
  }

  // Regression guard: permanent errors are logged and the merge is skipped.
  @Test
  public void process_nonRetryableBigQueryError_isNotRethrown() throws Exception {
    BigQueryException error =
        new BigQueryException(
            ImmutableList.of(new BigQueryError("invalidQuery", "US", "Invalid query")));
    assertThat(error.isRetryable()).isFalse();
    when(bigQuery.query(any(QueryJobConfiguration.class), any(JobId.class))).thenThrow(error);

    fn.process(context);
  }
}
