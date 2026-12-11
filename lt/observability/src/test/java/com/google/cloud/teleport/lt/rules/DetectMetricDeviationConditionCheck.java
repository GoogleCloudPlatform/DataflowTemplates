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

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.lt.dataset.bigquery.BigQueryPerfDataset;
import com.google.cloud.teleport.lt.dataset.bigquery.PerfResultRow;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.beam.it.common.TestProperties;
import org.apache.beam.it.conditions.ConditionCheck;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ConditionCheck that fails when a metric in the latest observed record increases by more than the
 * configured percentage above the median of previous records.
 */
@AutoValue
public abstract class DetectMetricDeviationConditionCheck extends ConditionCheck {

  private static final Logger LOG =
      LoggerFactory.getLogger(DetectMetricDeviationConditionCheck.class);

  public static final int MIN_BASELINE_ROWS = 5;
  public static final int MAX_BASELINE_ROWS = 10;
  public static final double DEFAULT_PERCENTAGE_DEVIATION = 25.0;

  abstract BigQueryPerfDataset dataset();

  abstract String metricName();

  abstract double percentageDeviation();

  abstract String testCaseDescription();

  abstract Optional<Instant> runStartTime();

  @Override
  public String getDescription() {
    return String.format("DetectMetricDeviation for %s", metricName());
  }

  @Override
  protected CheckResult check() {
    List<PerfResultRow> rows = dataset().rows();
    if (rows == null || rows.isEmpty()) {
      LOG.info("No rows found for {} (metric={}); skipping.", testCaseDescription(), metricName());
      return new CheckResult(true);
    }

    PerfResultRow latestRow = rows.get(0);
    if (runStartTime().isPresent()) {
      Object rawTimestamp = latestRow.row.get("timestamp");
      Instant latestTimestamp = parseBqTimestamp(rawTimestamp);
      if (latestTimestamp == null) {
        LOG.warn(
            "Could not parse timestamp '{}' for {}; proceeding with check.",
            rawTimestamp,
            testCaseDescription());
      } else if (latestTimestamp.isBefore(runStartTime().get())) {
        LOG.info(
            "Latest row for {} (metric={}, timestamp={}) is older than runStartTime={}; skipping.",
            testCaseDescription(),
            metricName(),
            latestTimestamp,
            runStartTime().get());
        return new CheckResult(true);
      }
    }

    double latestValue;
    try {
      latestValue = getMetricValue(latestRow, metricName());
    } catch (MetricNotFoundException e) {
      LOG.info(
          "Metric {} not found in latest row for {}; skipping.",
          metricName(),
          testCaseDescription());
      return new CheckResult(true);
    }

    List<Double> baselineValues = new ArrayList<>();
    for (int i = 1; i < rows.size() && baselineValues.size() < MAX_BASELINE_ROWS; i++) {
      try {
        baselineValues.add(getMetricValue(rows.get(i), metricName()));
      } catch (MetricNotFoundException e) {
        LOG.debug(
            "Metric {} missing in baseline row {} for {}; ignoring.",
            metricName(),
            i,
            testCaseDescription());
      }
    }

    if (baselineValues.size() < MIN_BASELINE_ROWS) {
      LOG.info(
          "Insufficient baseline history for {} (metric={}): {} runs (< {}); skipping.",
          testCaseDescription(),
          metricName(),
          baselineValues.size(),
          MIN_BASELINE_ROWS);
      return new CheckResult(true);
    }

    double median = computeMedian(baselineValues);
    double slowdownThreshold = median * (1.0 + percentageDeviation() / 100.0);
    double speedupThreshold = median * (1.0 - percentageDeviation() / 100.0);
    String deltaStr =
        median == 0.0
            ? (latestValue == 0.0 ? "+0.00%" : "N/A")
            : String.format(Locale.ROOT, "%+.2f%%", ((latestValue - median) / median) * 100.0);

    if (latestValue > slowdownThreshold) {
      String msg =
          String.format(
              Locale.ROOT,
              "Metric %s regressed by more than %.2f%% above baseline median for %s "
                  + "(latest=%.2f, median=%.2f, delta=%s, baselineRuns=%d)",
              metricName(),
              percentageDeviation(),
              testCaseDescription(),
              latestValue,
              median,
              deltaStr,
              baselineValues.size());
      return new CheckResult(false, msg);
    }

    if (latestValue < speedupThreshold) {
      LOG.info(
          "Metric {} improved (faster) by more than {}% vs baseline median for {} "
              + "(latest={}, median={}, delta={}, baselineRuns={})",
          metricName(),
          percentageDeviation(),
          testCaseDescription(),
          latestValue,
          median,
          deltaStr,
          baselineValues.size());
    }
    return new CheckResult(true);
  }

  public static double computeMedian(List<Double> values) {
    List<Double> sorted = new ArrayList<>(values);
    Collections.sort(sorted);
    int size = sorted.size();
    return size % 2 == 1
        ? sorted.get(size / 2)
        : (sorted.get(size / 2 - 1) + sorted.get(size / 2)) / 2.0;
  }

  private static Instant parseBqTimestamp(Object rawTimestamp) {
    if (!(rawTimestamp instanceof Long)) {
      return null;
    }
    long micros = (Long) rawTimestamp;
    return Instant.ofEpochSecond(
        Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
  }

  public double getMetricValue(PerfResultRow resultRow, String metricName)
      throws MetricNotFoundException {
    Object metricsObj = resultRow.row.get("metrics");
    if (metricsObj instanceof List) {
      for (Object metric : (List<?>) metricsObj) {
        if (metric instanceof Map) {
          Map<?, ?> metricMap = (Map<?, ?>) metric;
          if (metricName.equals(metricMap.get("name"))
              && metricMap.get("value") instanceof Number) {
            return ((Number) metricMap.get("value")).doubleValue();
          }
        }
      }
    }
    throw new MetricNotFoundException("Metric " + metricName + " not found!");
  }

  public static Builder builder() {
    return new AutoValue_DetectMetricDeviationConditionCheck.Builder()
        .setPercentageDeviation(DEFAULT_PERCENTAGE_DEVIATION)
        .setRunStartTime(Optional.empty());
  }

  public static String constructQuery(String templateName, String testName, String numRows) {
    String query =
        "SELECT `timestamp`, template_name, test_name, metrics "
            + "FROM `%s.%s.%s` "
            + "WHERE template_name = \"%s\" and test_name = \"%s\" order by `timestamp` desc LIMIT %s";
    return String.format(
        query,
        TestProperties.exportProject(),
        TestProperties.exportDataset(),
        TestProperties.exportTable(),
        templateName,
        testName,
        numRows);
  }

  public void assertTrue() {
    CheckResult result = check();
    if (!result.isSuccess()) {
      throw new AssertionError(result.getMessage());
    }
  }

  public static class MetricNotFoundException extends Exception {
    public MetricNotFoundException() {}

    public MetricNotFoundException(String message) {
      super(message);
    }
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setDataset(BigQueryPerfDataset bigQueryPerfDataset);

    public abstract Builder setMetricName(String metricName);

    public abstract Builder setPercentageDeviation(double percentageDeviation);

    public abstract Builder setTestCaseDescription(String description);

    public abstract Builder setRunStartTime(Optional<Instant> runStartTime);

    abstract DetectMetricDeviationConditionCheck autoBuild();

    public DetectMetricDeviationConditionCheck build() {
      return autoBuild();
    }
  }
}
