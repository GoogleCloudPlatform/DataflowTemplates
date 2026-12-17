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
package com.google.cloud.teleport.lt.spanner;

import com.google.auth.Credentials;
import com.google.cloud.teleport.lt.AssertAll;
import com.google.cloud.teleport.lt.dataset.bigquery.BigQueryPerfDataset;
import com.google.cloud.teleport.lt.dataset.bigquery.BigQueryPerfDatasetFetcher;
import com.google.cloud.teleport.lt.dataset.bigquery.PerfResultRow;
import com.google.cloud.teleport.lt.rules.DetectMetricDeviationConditionCheck;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.beam.it.common.TestProperties;
import org.apache.beam.it.gcp.bigquery.BigQueryResourceManager;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.junit.runners.model.MultipleFailureException;

/** Load test observer for all the Spanner templates. */
@RunWith(Parameterized.class)
public class GenericTemplateLTObserver {

  private static final List<String> OBSERVED_METRICS = List.of("RunTime", "EstimatedCost");
  private static final Credentials CREDENTIALS = TestProperties.googleCredentials();

  private static BigQueryResourceManager bigQueryResourceManager;
  private static Optional<Instant> runStartTime = Optional.empty();

  @Parameters(name = "{0} - {1}")
  public static Collection<String[]> getParameters() {
    String projectId = TestProperties.exportProject();
    bigQueryResourceManager =
        BigQueryResourceManager.builder("Load-test-analyzer", projectId, CREDENTIALS)
            .setDatasetId(TestProperties.exportDataset())
            .build();
    // *DO NOT CALL cleanup on this bigQueryResourceManager.* It would delete the tables in the
    // dataset.
    String runStartTimeProp = System.getProperty("runStartTime");
    runStartTime =
        (runStartTimeProp == null || runStartTimeProp.trim().isEmpty())
            ? Optional.empty()
            : Optional.of(Instant.parse(runStartTimeProp.trim()));

    return getSpannerTemplateAndTestNames().stream()
        .map(x -> x.toArray(new String[0]))
        .collect(Collectors.toList());
  }

  @Parameter(0)
  public String templateName;

  @Parameter(1)
  public String testName;

  @Test
  public void observeLoadTest() throws MultipleFailureException {
    String query = DetectMetricDeviationConditionCheck.constructQuery(templateName, testName, "11");
    BigQueryPerfDatasetFetcher datasetFetcher =
        BigQueryPerfDatasetFetcher.builder()
            .setQuery(query)
            .setBigQueryResourceManager(bigQueryResourceManager)
            .build();
    BigQueryPerfDataset dataset = datasetFetcher.fetch();

    List<Runnable> assertions = new ArrayList<>();
    for (String metricName : OBSERVED_METRICS) {
      DetectMetricDeviationConditionCheck check =
          createMetricDeviationConditionCheck(metricName, dataset, templateName, testName);
      assertions.add(check::assertTrue);
    }

    AssertAll asserts = new AssertAll();
    asserts.assertAll(assertions.toArray(new Runnable[0]));
  }

  private static List<List<String>> getSpannerTemplateAndTestNames() {
    List<List<String>> allTemplates = getAllTemplateAndTestNames();
    // relies on the template_name to contain "spanner" if it is a spanner template.
    return allTemplates.stream()
        .filter(x -> x.get(0).toLowerCase().contains("spanner"))
        .sorted(Comparator.comparing((List<String> x) -> x.get(0)).thenComparing(x -> x.get(1)))
        .collect(Collectors.toList());
  }

  private static List<List<String>> getAllTemplateAndTestNames() {
    String query =
        "SELECT template_name, test_name "
            + "FROM `%s.%s.%s` "
            + " GROUP BY template_name, test_name";
    query =
        String.format(
            query,
            TestProperties.exportProject(),
            TestProperties.exportDataset(),
            TestProperties.exportTable());

    BigQueryPerfDatasetFetcher datasetFetcher =
        BigQueryPerfDatasetFetcher.builder()
            .setQuery(query)
            .setBigQueryResourceManager(bigQueryResourceManager)
            .build();
    BigQueryPerfDataset dataset = datasetFetcher.fetch();

    List<List<String>> result = new ArrayList<>();
    for (PerfResultRow resultRow : dataset.rows()) {
      Object templateName = resultRow.row.get("template_name");
      Object testName = resultRow.row.get("test_name");
      if (templateName != null && testName != null) {
        result.add(List.of(templateName.toString(), testName.toString()));
      }
    }
    return result;
  }

  private DetectMetricDeviationConditionCheck createMetricDeviationConditionCheck(
      String metricName, BigQueryPerfDataset dataset, String templateName, String testName) {
    return DetectMetricDeviationConditionCheck.builder()
        .setDataset(dataset)
        .setMetricName(metricName)
        .setPercentageDeviation(DetectMetricDeviationConditionCheck.DEFAULT_PERCENTAGE_DEVIATION)
        .setRunStartTime(runStartTime)
        .setTestCaseDescription(
            String.format("templateName=%s testName=%s", templateName, testName))
        .build();
  }
}
