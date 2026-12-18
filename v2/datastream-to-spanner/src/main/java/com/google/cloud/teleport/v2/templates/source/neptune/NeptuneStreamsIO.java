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

import com.google.cloud.teleport.v2.coders.FailsafeElementCoder;
import com.google.cloud.teleport.v2.spanner.migrations.source.config.NeptuneConnectionConfig;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;

/**
 * {@link PTransform} that reads CDC records directly from Amazon Neptune Streams REST API and
 * outputs normalized {@link FailsafeElement} JSON payloads compatible with {@code
 * DataStreamToSpanner}.
 */
public class NeptuneStreamsIO
    extends PTransform<PBegin, PCollection<FailsafeElement<String, String>>> {

  private final NeptuneConnectionConfig config;

  public NeptuneStreamsIO(NeptuneConnectionConfig config) {
    this.config = config;
  }

  @Override
  public PCollection<FailsafeElement<String, String>> expand(PBegin input) {
    return input
        .apply("Read from Neptune Streams", Read.from(new NeptuneStreamUnboundedSource(config)))
        .setCoder(FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
  }
}
