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
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamEventAggregator.EmittedChangeEvent;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamBatch;
import com.google.cloud.teleport.v2.templates.source.neptune.NeptuneStreamsClient.NeptuneStreamRecord;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Apache Beam {@link UnboundedSource} that continuously polls Amazon Neptune Property Graph Streams
 * directly via REST API and emits normalized JSON {@link FailsafeElement} records.
 */
public class NeptuneStreamUnboundedSource
    extends UnboundedSource<FailsafeElement<String, String>, NeptuneStreamCheckpointMark> {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneStreamUnboundedSource.class);
  private static final int MAX_PAGES_PER_POLL = 50;

  private final NeptuneConnectionConfig config;
  @Nullable private final NeptuneStreamsClient clientOverride;

  public NeptuneStreamUnboundedSource(NeptuneConnectionConfig config) {
    this(config, null);
  }

  NeptuneStreamUnboundedSource(
      NeptuneConnectionConfig config, @Nullable NeptuneStreamsClient clientOverride) {
    this.config = config;
    this.clientOverride = clientOverride;
  }

  @Override
  public List<
          ? extends UnboundedSource<FailsafeElement<String, String>, NeptuneStreamCheckpointMark>>
      split(int desiredNumSplits, PipelineOptions options) {
    // Neptune Streams exposes a single ordered change log per cluster.
    return Collections.singletonList(this);
  }

  @Override
  public UnboundedReader<FailsafeElement<String, String>> createReader(
      PipelineOptions options, @Nullable NeptuneStreamCheckpointMark checkpointMark) {
    NeptuneStreamsClient client =
        clientOverride != null ? clientOverride : new NeptuneStreamsRestClient(config);
    return new NeptuneStreamReader(this, config, client, checkpointMark);
  }

  @Override
  public Coder<NeptuneStreamCheckpointMark> getCheckpointMarkCoder() {
    return SerializableCoder.of(NeptuneStreamCheckpointMark.class);
  }

  @Override
  public Coder<FailsafeElement<String, String>> getOutputCoder() {
    return FailsafeElementCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());
  }

  /** Streaming reader polling Neptune Streams and emitting commit-aggregated change events. */
  static class NeptuneStreamReader extends UnboundedReader<FailsafeElement<String, String>> {
    private final NeptuneStreamUnboundedSource source;
    private final NeptuneConnectionConfig config;
    private final NeptuneStreamsClient client;
    private final NeptuneStreamEventAggregator aggregator;
    private final Queue<EmittedChangeEvent> pendingEvents = new ArrayDeque<>();

    private String nextIteratorType;
    private Long nextCommitNum;
    private Long nextOpNum;

    private Long checkpointCommitNum;
    private Long checkpointOpNum;
    private boolean hasCheckpointPosition;
    private Long pendingCommitNum;
    private Long pendingOpNum;

    private EmittedChangeEvent currentEvent;
    private Instant currentTimestamp = Instant.now();
    private long lastEmptyPollMs = 0L;

    NeptuneStreamReader(
        NeptuneStreamUnboundedSource source,
        NeptuneConnectionConfig config,
        NeptuneStreamsClient client,
        @Nullable NeptuneStreamCheckpointMark checkpointMark) {
      this.source = source;
      this.config = config;
      this.client = client;
      this.aggregator = new NeptuneStreamEventAggregator(client, config.getEndpoint());

      if (checkpointMark != null && checkpointMark.hasPosition()) {
        this.nextIteratorType = "AFTER_SEQUENCE_NUMBER";
        this.nextCommitNum = checkpointMark.getLastCommitNum();
        this.nextOpNum = checkpointMark.getLastOpNum();
        this.checkpointCommitNum = checkpointMark.getLastCommitNum();
        this.checkpointOpNum = checkpointMark.getLastOpNum();
        this.hasCheckpointPosition = true;
      } else {
        this.nextIteratorType =
            config.getIteratorType() == null || config.getIteratorType().isEmpty()
                ? "TRIM_HORIZON"
                : config.getIteratorType();
        this.nextCommitNum = config.getCommitNum();
        this.nextOpNum = config.getOpNum();
        this.hasCheckpointPosition = false;
      }
    }

    @Override
    public boolean start() throws IOException {
      return advance();
    }

    @Override
    public boolean advance() throws IOException {
      if (!pendingEvents.isEmpty()) {
        emitNext();
        return true;
      }

      long nowMs = System.currentTimeMillis();
      long pollInterval = Math.max(100L, config.getPollIntervalMs());
      if (lastEmptyPollMs > 0 && (nowMs - lastEmptyPollMs) < pollInterval) {
        return false;
      }

      int batchLimit = config.getBatchLimit() > 0 ? config.getBatchLimit() : 100;
      for (int page = 0; page < MAX_PAGES_PER_POLL; page++) {
        NeptuneStreamBatch batch;
        try {
          batch =
              client.getPropertyGraphStream(nextIteratorType, nextCommitNum, nextOpNum, batchLimit);
        } catch (IOException e) {
          LOG.warn("Transient error polling Neptune Streams (will retry): {}", e.getMessage());
          lastEmptyPollMs = System.currentTimeMillis();
          return false;
        }

        if (batch.isEmpty()) {
          lastEmptyPollMs = System.currentTimeMillis();
          return false;
        }

        lastEmptyPollMs = 0L;
        for (NeptuneStreamRecord record : batch.getRecords()) {
          List<EmittedChangeEvent> events = aggregator.addRecord(record);
          pendingEvents.addAll(events);
        }

        if (batch.getLastCommitNum() != null && batch.getLastOpNum() != null) {
          nextIteratorType = "AFTER_SEQUENCE_NUMBER";
          nextCommitNum = batch.getLastCommitNum();
          nextOpNum = batch.getLastOpNum();
          if (!aggregator.hasBufferedRecords()) {
            pendingCommitNum = batch.getLastCommitNum();
            pendingOpNum = batch.getLastOpNum();
          }
        }

        if (!pendingEvents.isEmpty()) {
          emitNext();
          return true;
        }
        // Continue fetching next page if a commit spanned across the batch boundary.
      }
      return false;
    }

    private void emitNext() {
      currentEvent = pendingEvents.poll();
      if (currentEvent != null) {
        long ts = currentEvent.getCommitTimestampMillis();
        currentTimestamp = ts > 0 ? new Instant(ts) : Instant.now();
        // Only advance the durable checkpoint once every reordered event of the completed batch
        // has been emitted (at-least-once delivery; shadow tables guarantee idempotency).
        if (pendingEvents.isEmpty() && pendingCommitNum != null && pendingOpNum != null) {
          checkpointCommitNum = pendingCommitNum;
          checkpointOpNum = pendingOpNum;
          hasCheckpointPosition = true;
        }
      }
    }

    @Override
    public FailsafeElement<String, String> getCurrent() throws NoSuchElementException {
      if (currentEvent == null) {
        throw new NoSuchElementException("No current Neptune stream element.");
      }
      String payload = currentEvent.getJsonPayload();
      return FailsafeElement.of(payload, payload);
    }

    @Override
    public Instant getCurrentTimestamp() throws NoSuchElementException {
      if (currentEvent == null) {
        throw new NoSuchElementException("No current Neptune stream element.");
      }
      return currentTimestamp;
    }

    @Override
    public void close() throws IOException {
      // No persistent sockets held open between REST polls.
    }

    @Override
    public Instant getWatermark() {
      return Instant.now();
    }

    @Override
    public NeptuneStreamCheckpointMark getCheckpointMark() {
      return new NeptuneStreamCheckpointMark(
          checkpointCommitNum, checkpointOpNum, hasCheckpointPosition);
    }

    @Override
    public UnboundedSource<FailsafeElement<String, String>, ?> getCurrentSource() {
      return source;
    }
  }
}
