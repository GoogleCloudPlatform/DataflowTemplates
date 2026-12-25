/*
 * Copyright (C) 2020 Google LLC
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
package com.google.cloud.teleport.v2.cdc.dlq;

import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.GenerateSequence;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.io.fs.MetadataCoder;
import org.apache.beam.sdk.io.fs.MetadataCoderV2;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A DeadLetterQueueReconsumer that works by periodically fetching files from a DLQ directory.
 *
 * <p>This transforms assumes that the DLQ files are stored in JSON Lines format.
 */
public class FileBasedDeadLetterQueueReconsumer extends PTransform<PBegin, PCollection<String>> {

  private static final Logger LOG =
      LoggerFactory.getLogger(FileBasedDeadLetterQueueReconsumer.class);

  public static final Duration DEFAULT_RECHECK_PERIOD = Duration.standardMinutes(5);

  private final String dlqDirectory;
  private final Duration recheckPeriod;

  public static FileBasedDeadLetterQueueReconsumer create(
      String dlqDirectory, Integer recheckPeriodMinutes) {
    return new FileBasedDeadLetterQueueReconsumer(
        dlqDirectory, Duration.standardMinutes(recheckPeriodMinutes));
  }

  public static FileBasedDeadLetterQueueReconsumer create(String dlqDirectory) {
    return new FileBasedDeadLetterQueueReconsumer(dlqDirectory, DEFAULT_RECHECK_PERIOD);
  }

  private FileBasedDeadLetterQueueReconsumer(String dlqDirectory, Duration recheckPeriod) {
    this.dlqDirectory = dlqDirectory;
    this.recheckPeriod = recheckPeriod;
  }

  public PCollection<String> expand(PBegin in) {
    // We want to match all the files in this directory (but not the directories).
    // TODO: Paths resolve converts "gs://bucket/.." to "gs:/bucket/.."
    // String filePattern = Paths.get(dlqDirectory).resolve("*").toString();

    String filePattern = dlqDirectory + "**";
    return in.getPipeline()
        .apply("TriggerConsumeDLQ", GenerateSequence.from(0).withRate(1, this.recheckPeriod))
        .apply("AsFilePattern", MapElements.into(TypeDescriptors.strings()).via(seq -> filePattern))
        .apply("MatchFiles", FileIO.matchAll())
        .apply("ConsumeMatches", moveAndConsumeMatches());
  }

  /** Build a {@link PTransform} that consumes matched DLQ files. */
  static PTransform<PCollection<Metadata>, PCollection<String>> moveAndConsumeMatches() {
    return new PTransform<PCollection<Metadata>, PCollection<String>>() {
      @Override
      public PCollection<String> expand(PCollection<Metadata> input) {
        // TODO(pabloem, dhercher): Use a Beam standard transform once possible
        // TODO(pabloem, dhercher): Add a _metadata attribute to track whether a row comes from DLQ.
        TupleTag<String> fileContents = new TupleTag<String>();
        TupleTag<Metadata> fileMetadata = new TupleTag<Metadata>();
        PCollectionTuple results =
            input.apply(
                ParDo.of(new MoveAndConsumeFn(fileContents, fileMetadata))
                    .withOutputTags(fileContents, TupleTagList.of(fileMetadata)));

        results
            .get(fileMetadata)
            .setCoder(MetadataCoder.of())
            .apply("ReshuffleFiles", Reshuffle.viaRandomKey())
            .apply(ParDo.of(new RemoveFiles()));

        return results
            .get(fileContents)
            .setCoder(StringUtf8Coder.of())
            .apply("ReshuffleContents", Reshuffle.viaRandomKey());
      }
    };
  }

  private static class RemoveFiles extends DoFn<Metadata, Void> {
    private final List<ResourceId> filesToRemove = new ArrayList<>();
    private final Counter failedDeletions =
        Metrics.counter(MoveAndConsumeFn.class, "failedDeletions");

    @ProcessElement
    public void process(@Element Metadata dlqFile, MultiOutputReceiver outputs) throws IOException {
      this.filesToRemove.add(dlqFile.resourceId());
    }

    @FinishBundle
    public void cleanupFiles() {
      for (ResourceId file : filesToRemove) {
        try {
          FileSystems.delete(Collections.singleton(file));
          LOG.info("Deleted file {}.", file);
        } catch (IOException e) {
          LOG.error("Unable to delete file {}. Exception: {}", file, e);
          failedDeletions.inc();
        }
      }
      filesToRemove.clear();
    }
  }

  // TODO(pabloem): Switch over to use FileIO after BEAM-10246
  private static class MoveAndConsumeFn extends DoFn<Metadata, String> {

    private final Counter reconsumedElements =
        Metrics.counter(MoveAndConsumeFn.class, "elementsReconsumedFromDeadLetterQueue");

    private final TupleTag<Metadata> filesTag;
    private final TupleTag<String> contentTag;

    MoveAndConsumeFn(TupleTag<String> contentTag, TupleTag<Metadata> filesTag) {
      this.filesTag = filesTag;
      this.contentTag = contentTag;
    }

    /* Gets the total number of times the record has circulated through the retry
     * DeadLetterHeadQueue. If not found, it assumes the record has been through the
     * DeadLetterHeadQueue once. If found, increments the count by 1;
     */
    long getRetryCountForRecord(ObjectNode resultNode) {
      JsonNode errorCount = resultNode.get("_metadata_retry_count");
      if (errorCount == null) {
        return 1;
      }
      return errorCount.asLong() + 1;
    }

    @ProcessElement
    public void process(@Element Metadata dlqFile, MultiOutputReceiver outputs) throws IOException {
      LOG.info("Found DLQ File: {}", dlqFile.resourceId().toString());
      if (dlqFile.resourceId().toString().contains("/tmp/.temp")) {
        return;
      }

      BufferedReader jsonReader;
      try {
        jsonReader = readFile(dlqFile.resourceId());
      } catch (FileNotFoundException e) {
        // If the file does exist, it will be retried on the next trigger.
        LOG.warn("DLQ File Not Found: {}", dlqFile.resourceId().toString());
        return;
      }

      // Assuming that files are JSONLines formatted.
      ObjectMapper mapper = new ObjectMapper();
      jsonReader
          .lines()
          .forEach(
              line -> {
                ObjectNode resultNode;
                // Each line is expecting this format: {"message": ROW, "error_message": ERROR}
                try {
                  JsonNode jsonDLQElement = mapper.readTree(line);
                  if (!jsonDLQElement.get("message").isObject()) {
                    throw new IOException("Field \"message\" is not a JSON object");
                  }
                  resultNode = (ObjectNode) jsonDLQElement.get("message");
                  resultNode.put("_metadata_error", jsonDLQElement.get("error_message"));
                  // Populate the retried count.
                  long retryErrorCount = getRetryCountForRecord(resultNode);
                  resultNode.put("_metadata_retry_count", retryErrorCount);
                  outputs.get(contentTag).output(resultNode.toString());
                  reconsumedElements.inc();
                } catch (IOException e) {
                  // The record content and the parser's message (which may quote it) are omitted.
                  String error = describeParseError(dlqFile.resourceId().toString(), line, e);
                  LOG.error("{}. Unable to continue.", error);
                  throw new RuntimeException(error);
                }
              });
      outputs.get(filesTag).output(dlqFile);
    }

    static String describeParseError(String fileName, String line, IOException e) {
      String location = "";
      if (e instanceof JsonProcessingException) {
        JsonLocation jsonLocation = ((JsonProcessingException) e).getLocation();
        if (jsonLocation != null) {
          location = " at column " + jsonLocation.getColumnNr();
        }
      }
      return String.format(
          "Unable to parse JSON record in %s (length=%d): %s%s",
          fileName, line.length(), e.getClass().getSimpleName(), location);
    }
  }

  public static BufferedReader readFile(ResourceId resourceId)
      throws IOException, FileNotFoundException {
    InputStream jsonStream = Channels.newInputStream(FileSystems.open(resourceId));
    return new BufferedReader(new InputStreamReader(jsonStream, StandardCharsets.UTF_8));
  }

  /**
   * A "One-Shot" PTransform that scans a DLQ directory exactly once, filtering for files older than
   * the specified startTime.
   */
  static PTransform<PBegin, PCollection<String>> consumeSingleTimeRange(
      String dlqDirectory, long startTimeMillis) {
    return new PTransform<PBegin, PCollection<String>>("ConsumeSingleTimeRange") {
      @Override
      public PCollection<String> expand(PBegin in) {
        return in.getPipeline()
            .apply("MatchFiles", FileIO.match().filepattern(dlqDirectory + "**"))
            .setCoder(MetadataCoderV2.of())
            .apply(
                "FilterHistoricalFiles", Filter.by(m -> m.lastModifiedMillis() < startTimeMillis))
            .apply("ReshuffleBeforeConsume", Reshuffle.viaRandomKey())
            .apply("ConsumeMatches", moveAndConsumeMatches());
      }
    };
  }
}
