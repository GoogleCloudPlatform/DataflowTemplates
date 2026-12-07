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
package com.google.cloud.teleport.v2.source.neptune;

import org.apache.beam.sdk.util.FluentBackoff;
import org.joda.time.Duration;

/** Default configuration constants for the Amazon Neptune source connector. */
public final class NeptuneConfigDefaults {

  public static final int DEFAULT_PORT = 8182;
  public static final int DEFAULT_FETCH_SIZE = 1000;
  public static final int DEFAULT_MAX_CONNECTIONS = 8;
  public static final int DEFAULT_MIN_CONNECTIONS = 1;
  public static final int DEFAULT_CONNECTION_TIMEOUT_MS = 10_000;
  public static final int DEFAULT_READ_TIMEOUT_MS = 120_000;
  public static final int DEFAULT_MAX_CONTENT_LENGTH_BYTES = 16 * 1024 * 1024;
  public static final int DEFAULT_SAMPLE_SIZE_FOR_DISCOVERY = 100;
  public static final String AWS_NEPTUNE_SERVICE_NAME = "neptune-db";
  public static final String GREMLIN_PATH = "/gremlin";

  public static final FluentBackoff DEFAULT_NEPTUNE_SCHEMA_DISCOVERY_BACKOFF =
      FluentBackoff.DEFAULT.withMaxCumulativeBackoff(Duration.standardMinutes(1)).withMaxRetries(3);

  private NeptuneConfigDefaults() {}
}
