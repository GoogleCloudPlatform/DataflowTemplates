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
package com.google.cloud.teleport.lt.rules;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.lt.dataset.bigquery.BigQueryPerfDataset;
import com.google.cloud.teleport.lt.dataset.bigquery.PerfResultRow;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link DetectMetricDeviationConditionCheck}. */
@RunWith(JUnit4.class)
public class DetectMetricDeviationConditionCheckTest {

  private static final Instant BASE_TIME = Instant.parse("2026-12-08T02:00:00Z");

  @Test
  public void testComputeMedian_oddEvenAndOutlierResistance() {
    assertThat(
            DetectMetricDeviationConditionCheck.computeMedian(
                List.of(50.0, 10.0, 30.0, 20.0, 40.0)))
        .isWithin(1e-9)
        .of(30.0);
    assertThat(
            DetectMetricDeviationConditionCheck.computeMedian(
                List.of(100.0, 10.0, 30.0, 20.0, 40.0, 50.0)))
        .isWithin(1e-9)
        .of(35.0);

    // One massive outlier (10000.0) should not skew median (100.0), so 130.0 (+30%) still fails.
    List<Double> baselineWithOutlier =
        List.of(100.0, 102.0, 98.0, 101.0, 99.0, 100.0, 100.0, 101.0, 99.0, 10000.0);
    DetectMetricDeviationConditionCheck check =
        buildCheck(
            buildDataset("RunTime", 130.0, baselineWithOutlier), "RunTime", Optional.empty());
    AssertionError error = assertThrows(AssertionError.class, check::assertTrue);
    assertThat(error.getMessage()).contains("median=100.00");
    assertThat(error.getMessage()).contains("+30.00%");
  }

  @Test
  public void testSlowdownExceedingThreshold_fails() {
    BigQueryPerfDataset dataset =
        buildDataset("RunTime", 126.0, List.of(100.0, 100.0, 100.0, 100.0, 100.0));
    DetectMetricDeviationConditionCheck check = buildCheck(dataset, "RunTime", Optional.empty());

    assertThat(check.get()).isFalse();
    AssertionError error = assertThrows(AssertionError.class, check::assertTrue);
    assertThat(error.getMessage()).contains("RunTime");
    assertThat(error.getMessage()).contains("latest=126.00");
  }

  @Test
  public void testBoundaryWithinThresholdAndSpeedup_pass() {
    List<Double> baseline = List.of(100.0, 100.0, 100.0, 100.0, 100.0);

    // Exactly +25% boundary passes (strictly > fails).
    buildCheck(buildDataset("RunTime", 125.0, baseline), "RunTime", Optional.empty()).assertTrue();
    // Normal +10% passes.
    buildCheck(buildDataset("EstimatedCost", 110.0, baseline), "EstimatedCost", Optional.empty())
        .assertTrue();
    // Large speedup (-50%) passes without failing.
    DetectMetricDeviationConditionCheck speedupCheck =
        buildCheck(buildDataset("RunTime", 50.0, baseline), "RunTime", Optional.empty());
    assertThat(speedupCheck.get()).isTrue();
    speedupCheck.assertTrue();
  }

  @Test
  public void testFewerThanFiveBaselineRows_skipsWithoutFailing() {
    BigQueryPerfDataset dataset =
        buildDataset("RunTime", 500.0, List.of(100.0, 100.0, 100.0, 100.0));
    DetectMetricDeviationConditionCheck check = buildCheck(dataset, "RunTime", Optional.empty());

    assertThat(check.get()).isTrue();
    check.assertTrue();
  }

  @Test
  public void testMissingMetricInHistoricalAndLatestRows_handledGracefully() {
    List<PerfResultRow> rows = new ArrayList<>();
    rows.add(rowWithMetrics(BASE_TIME, Map.of("RunTime", 200.0, "EstimatedCost", 20.0)));
    rows.add(rowWithMetrics(BASE_TIME.minusSeconds(3600), Map.of("RunTime", 100.0)));
    for (int i = 0; i < 5; i++) {
      rows.add(
          rowWithMetrics(
              BASE_TIME.minusSeconds((i + 2) * 3600L),
              Map.of("RunTime", 100.0, "EstimatedCost", 10.0)));
    }
    BigQueryPerfDataset dataset =
        BigQueryPerfDataset.builder().setQuery("SELECT 1").setRows(rows).build();

    // 5 valid EstimatedCost baseline rows remain -> regression is caught.
    assertThrows(
        AssertionError.class, buildCheck(dataset, "EstimatedCost", Optional.empty())::assertTrue);

    // Dropping one row leaves only 4 valid EstimatedCost baseline rows -> skipped.
    BigQueryPerfDataset shortDataset =
        BigQueryPerfDataset.builder()
            .setQuery("SELECT 1")
            .setRows(rows.subList(0, rows.size() - 1))
            .build();
    buildCheck(shortDataset, "EstimatedCost", Optional.empty()).assertTrue();

    // Metric missing in latest row -> skipped.
    List<PerfResultRow> missingLatest = new ArrayList<>(rows);
    missingLatest.set(0, rowWithMetrics(BASE_TIME, Map.of("RunTime", 100.0)));
    buildCheck(
            BigQueryPerfDataset.builder().setQuery("SELECT 1").setRows(missingLatest).build(),
            "EstimatedCost",
            Optional.empty())
        .assertTrue();

    // Null metrics value in latest row -> handled gracefully without NPE.
    Map<String, Object> nullMetricsMap = new HashMap<>();
    nullMetricsMap.put("metrics", null);
    List<PerfResultRow> nullMetricsRows = new ArrayList<>(rows);
    nullMetricsRows.set(0, new PerfResultRow(nullMetricsMap));
    buildCheck(
            BigQueryPerfDataset.builder().setQuery("SELECT 1").setRows(nullMetricsRows).build(),
            "RunTime",
            Optional.empty())
        .assertTrue();
  }

  @Test
  public void testFreshnessFilter_staleSkippedFreshEvaluated() {
    List<Double> baseline = List.of(100.0, 100.0, 100.0, 100.0, 100.0);

    // Empty dataset -> skipped.
    BigQueryPerfDataset empty =
        BigQueryPerfDataset.builder().setQuery("SELECT 1").setRows(List.of()).build();
    buildCheck(empty, "RunTime", Optional.of(BASE_TIME)).assertTrue();

    // Stale latest row (1s before runStartTime) with huge regression -> skipped.
    BigQueryPerfDataset stale =
        buildDatasetWithTimestamp("RunTime", 500.0, baseline, BASE_TIME.minusSeconds(1));
    buildCheck(stale, "RunTime", Optional.of(BASE_TIME)).assertTrue();

    // Exact runStartTime -> fresh, regression fails.
    BigQueryPerfDataset exact = buildDatasetWithTimestamp("RunTime", 150.0, baseline, BASE_TIME);
    assertThrows(
        AssertionError.class, buildCheck(exact, "RunTime", Optional.of(BASE_TIME))::assertTrue);

    // After runStartTime -> fresh, within threshold passes.
    BigQueryPerfDataset fresh =
        buildDatasetWithTimestamp("RunTime", 110.0, baseline, BASE_TIME.plusSeconds(600));
    buildCheck(fresh, "RunTime", Optional.of(BASE_TIME)).assertTrue();

    // Missing/null timestamp -> warns and proceeds with check (regression still caught).
    BigQueryPerfDataset missingTs =
        buildDatasetWithTimestamp("RunTime", 150.0, baseline, BASE_TIME);
    missingTs.rows().get(0).row.put("timestamp", null);
    assertThrows(
        AssertionError.class, buildCheck(missingTs, "RunTime", Optional.of(BASE_TIME))::assertTrue);
  }

  @Test
  public void testUsesAtMostTenBaselineRowsAndHandlesZeroBaseline() {
    List<Double> baseline = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      baseline.add(100.0);
    }
    for (int i = 0; i < 5; i++) {
      baseline.add(1000.0);
    }
    // 11th+ rows (1000.0) are ignored -> median is 100.0, latest 130.0 fails.
    assertThrows(
        AssertionError.class,
        buildCheck(buildDataset("RunTime", 130.0, baseline), "RunTime", Optional.empty())
            ::assertTrue);

    List<Double> zeros = List.of(0.0, 0.0, 0.0, 0.0, 0.0);
    buildCheck(buildDataset("EstimatedCost", 0.0, zeros), "EstimatedCost", Optional.empty())
        .assertTrue();
    assertThrows(
        AssertionError.class,
        buildCheck(buildDataset("EstimatedCost", 5.0, zeros), "EstimatedCost", Optional.empty())
            ::assertTrue);
  }

  private static DetectMetricDeviationConditionCheck buildCheck(
      BigQueryPerfDataset dataset, String metricName, Optional<Instant> runStartTime) {
    return DetectMetricDeviationConditionCheck.builder()
        .setDataset(dataset)
        .setMetricName(metricName)
        .setPercentageDeviation(25.0)
        .setRunStartTime(runStartTime)
        .setTestCaseDescription("templateName=spanner_test testName=sampleTest")
        .build();
  }

  private static BigQueryPerfDataset buildDataset(
      String metricName, double latestValue, List<Double> baselineValues) {
    return buildDatasetWithTimestamp(metricName, latestValue, baselineValues, BASE_TIME);
  }

  private static BigQueryPerfDataset buildDatasetWithTimestamp(
      String metricName, double latestValue, List<Double> baselineValues, Instant latestTimestamp) {
    List<PerfResultRow> rows = new ArrayList<>();
    rows.add(rowWithMetrics(latestTimestamp, Map.of(metricName, latestValue)));
    for (int i = 0; i < baselineValues.size(); i++) {
      rows.add(
          rowWithMetrics(
              latestTimestamp.minusSeconds((i + 1) * 86400L),
              Map.of(metricName, baselineValues.get(i))));
    }
    return BigQueryPerfDataset.builder().setQuery("SELECT 1").setRows(rows).build();
  }

  private static PerfResultRow rowWithMetrics(Instant timestamp, Map<String, Double> metrics) {
    Map<String, Object> rowMap = new HashMap<>();
    long micros = timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1_000L;
    rowMap.put("timestamp", micros);
    List<Object> metricList = new ArrayList<>();
    for (Map.Entry<String, Double> entry : metrics.entrySet()) {
      Map<String, Object> m = new HashMap<>();
      m.put("name", entry.getKey());
      m.put("value", entry.getValue());
      metricList.add(m);
    }
    rowMap.put("metrics", metricList);
    return new PerfResultRow(rowMap);
  }
}
