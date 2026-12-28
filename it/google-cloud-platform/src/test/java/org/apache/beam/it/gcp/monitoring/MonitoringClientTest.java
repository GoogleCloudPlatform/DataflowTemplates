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
package org.apache.beam.it.gcp.monitoring;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.monitoring.v3.MetricServiceClient;
import com.google.cloud.monitoring.v3.MetricServiceClient.ListTimeSeriesPagedResponse;
import com.google.monitoring.v3.ListTimeSeriesRequest;
import com.google.monitoring.v3.Point;
import com.google.monitoring.v3.TimeSeries;
import com.google.monitoring.v3.TypedValue;
import java.time.Duration;
import java.util.List;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link MonitoringClient}. */
@RunWith(JUnit4.class)
public final class MonitoringClientTest {

  private static final ListTimeSeriesRequest REQUEST = ListTimeSeriesRequest.getDefaultInstance();

  private MetricServiceClient metricServiceClient;
  private MonitoringClient monitoringClient;

  @Before
  public void setUp() {
    metricServiceClient = mock(MetricServiceClient.class);
    monitoringClient =
        MonitoringClient.withMonitoringClient(
            metricServiceClient, Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMinutes(1));
  }

  @Test
  public void listTimeSeriesAsDouble_transientErrorThenSuccess_retriesAndReturnsValues() {
    ListTimeSeriesPagedResponse response = responseWithDoubles(1.5, 2.5);
    when(metricServiceClient.listTimeSeries(any(ListTimeSeriesRequest.class)))
        .thenThrow(apiException(StatusCode.Code.INTERNAL))
        .thenThrow(apiException(StatusCode.Code.UNAVAILABLE))
        .thenThrow(apiException(StatusCode.Code.DEADLINE_EXCEEDED))
        .thenReturn(response);

    List<Double> values = monitoringClient.listTimeSeriesAsDouble(REQUEST);

    assertThat(values).containsExactly(1.5, 2.5).inOrder();
    verify(metricServiceClient, times(4)).listTimeSeries(any(ListTimeSeriesRequest.class));
  }

  @Test
  public void listTimeSeriesAsDouble_transientErrorWhilePaging_retriesWholeRead() {
    ListTimeSeriesPagedResponse failingResponse = mock(ListTimeSeriesPagedResponse.class);
    when(failingResponse.iterateAll()).thenThrow(apiException(StatusCode.Code.INTERNAL));
    ListTimeSeriesPagedResponse response = responseWithDoubles(3.0);
    when(metricServiceClient.listTimeSeries(any(ListTimeSeriesRequest.class)))
        .thenReturn(failingResponse)
        .thenReturn(response);

    List<Double> values = monitoringClient.listTimeSeriesAsDouble(REQUEST);

    assertThat(values).containsExactly(3.0);
  }

  @Test
  public void listTimeSeriesAsDouble_nonTransientError_failsWithoutRetry() {
    when(metricServiceClient.listTimeSeries(any(ListTimeSeriesRequest.class)))
        .thenThrow(apiException(StatusCode.Code.RESOURCE_EXHAUSTED));

    ApiException thrown =
        assertThrows(ApiException.class, () -> monitoringClient.listTimeSeriesAsDouble(REQUEST));

    assertThat(thrown.getStatusCode().getCode()).isEqualTo(StatusCode.Code.RESOURCE_EXHAUSTED);
    verify(metricServiceClient, times(1)).listTimeSeries(any(ListTimeSeriesRequest.class));
  }

  @Test
  public void listTimeSeriesAsLong_transientErrorNeverClears_failsAfterRetries() {
    when(metricServiceClient.listTimeSeries(any(ListTimeSeriesRequest.class)))
        .thenThrow(apiException(StatusCode.Code.INTERNAL));

    ApiException thrown =
        assertThrows(ApiException.class, () -> monitoringClient.listTimeSeriesAsLong(REQUEST));

    assertThat(thrown.getStatusCode().getCode()).isEqualTo(StatusCode.Code.INTERNAL);
    // One initial attempt plus six retries.
    verify(metricServiceClient, times(7)).listTimeSeries(any(ListTimeSeriesRequest.class));
  }

  @Test
  public void listTimeSeriesAsDouble_maxRetryDurationExceeded_stopsRetrying() {
    MonitoringClient shortDurationClient =
        MonitoringClient.withMonitoringClient(
            metricServiceClient, Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(50));
    // The first attempt alone outlasts the 50ms limit, so no retry should follow it.
    when(metricServiceClient.listTimeSeries(any(ListTimeSeriesRequest.class)))
        .thenAnswer(
            invocation -> {
              Thread.sleep(200);
              throw apiException(StatusCode.Code.INTERNAL);
            });

    ApiException thrown =
        assertThrows(ApiException.class, () -> shortDurationClient.listTimeSeriesAsDouble(REQUEST));

    assertThat(thrown.getStatusCode().getCode()).isEqualTo(StatusCode.Code.INTERNAL);
    verify(metricServiceClient, times(1)).listTimeSeries(any(ListTimeSeriesRequest.class));
  }

  private static ListTimeSeriesPagedResponse responseWithDoubles(double... values) {
    TimeSeries.Builder timeSeries = TimeSeries.newBuilder();
    for (double value : values) {
      timeSeries.addPoints(
          Point.newBuilder().setValue(TypedValue.newBuilder().setDoubleValue(value)));
    }
    ListTimeSeriesPagedResponse response = mock(ListTimeSeriesPagedResponse.class);
    when(response.iterateAll()).thenReturn(List.of(timeSeries.build()));
    return response;
  }

  private static ApiException apiException(StatusCode.Code code) {
    StatusCode statusCode =
        new StatusCode() {
          @Override
          public Code getCode() {
            return code;
          }

          @Override
          public Object getTransportCode() {
            return null;
          }
        };
    return ApiExceptionFactory.createException(
        new RuntimeException("simulated " + code), statusCode, false);
  }
}
