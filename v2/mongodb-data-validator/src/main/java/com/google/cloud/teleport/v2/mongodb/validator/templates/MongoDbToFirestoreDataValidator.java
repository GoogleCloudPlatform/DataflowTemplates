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
package com.google.cloud.teleport.v2.mongodb.validator.templates;

import com.google.cloud.teleport.metadata.Template;
import com.google.cloud.teleport.metadata.TemplateCategory;
import com.google.cloud.teleport.v2.mongodb.validator.comparison.BsonDocumentComparator;
import com.google.cloud.teleport.v2.mongodb.validator.dofn.ComparePartitionSliceFn;
import com.google.cloud.teleport.v2.mongodb.validator.dofn.ConditionalReverseOrphanFn;
import com.google.cloud.teleport.v2.mongodb.validator.dofn.SliceReaderFactory;
import com.google.cloud.teleport.v2.mongodb.validator.dofn.SliceReaderFactory.LiveMongoSliceReaderFactory;
import com.google.cloud.teleport.v2.mongodb.validator.dto.MismatchedDocument;
import com.google.cloud.teleport.v2.mongodb.validator.dto.SliceStats;
import com.google.cloud.teleport.v2.mongodb.validator.dto.ValidationSlice;
import com.google.cloud.teleport.v2.mongodb.validator.dto.ValidationSlice.SliceMode;
import com.google.cloud.teleport.v2.mongodb.validator.dto.ValidationSlotTask;
import com.google.cloud.teleport.v2.mongodb.validator.options.MongoDbDataValidatorOptions;
import com.google.cloud.teleport.v2.mongodb.validator.planner.CollectionAndIndexPlanner;
import com.google.cloud.teleport.v2.mongodb.validator.planner.CollectionAndIndexPlanner.PlanResult;
import com.google.cloud.teleport.v2.mongodb.validator.transforms.ValidationReportTransform;
import com.google.cloud.teleport.v2.mongodb.validator.util.UriSanitizer;
import com.google.common.annotations.VisibleForTesting;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTagList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Batch Dataflow Flex Template that validates collection, secondary index, count, and deep BSON
 * document parity between a source MongoDB database and a target Cloud Firestore (MongoDB
 * compatibility) database using zero-shuffle co-partitioned {@code _id} merge-joins with the same
 * type-isolated {@code $sample} quantile partitioning and bounded concurrency slots as {@code
 * MongoDbToMongoDb}.
 */
@Template(
    name = "Mongodb_To_Firestore_Data_Validator",
    category = TemplateCategory.BATCH,
    displayName = "MongoDB to Cloud Firestore Data Validation",
    description =
        "Batch pipeline that validates collection, secondary index, document count, and deep BSON"
            + " field parity between MongoDB and Cloud Firestore (MongoDB compatibility), writing"
            + " discrepancy reports to Cloud Storage and optionally BigQuery.",
    optionsClass = MongoDbDataValidatorOptions.class,
    flexContainerName = "mongodb-data-validator",
    contactInformation = "https://cloud.google.com/support",
    preview = true,
    requirements = {
      "Network connectivity from Dataflow workers to both the source MongoDB cluster and target"
          + " Cloud Firestore Enterprise database.",
      "Read permissions on source MongoDB and roles/datastore.viewer (or MongoDB SCRAM read"
          + " credentials) on target Cloud Firestore.",
      "A writable Cloud Storage bucket for JSONL discrepancy and summary outputs (and an existing"
          + " BigQuery dataset if --bigQueryDataset is specified)."
    })
public class MongoDbToFirestoreDataValidator {

  private static final Logger LOG = LoggerFactory.getLogger(MongoDbToFirestoreDataValidator.class);

  private static final DateTimeFormatter RUN_ID_TS_FMT =
      DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss").withZone(ZoneOffset.UTC);

  public static void main(String[] args) {
    Thread.setDefaultUncaughtExceptionHandler(
        (thread, throwable) -> {
          LOG.error("Uncaught exception in thread {}", thread.getName(), throwable);
          System.err.println("Uncaught exception in thread " + thread.getName());
          throwable.printStackTrace(System.err);
        });
    MongoDbDataValidatorOptions options =
        PipelineOptionsFactory.fromArgs(args)
            .withValidation()
            .as(MongoDbDataValidatorOptions.class);
    run(options);
  }

  public static PipelineResult run(MongoDbDataValidatorOptions options) {
    Instant startInstant = Instant.now();
    String sourceDb = options.getSourceDatabase();
    String targetDb =
        (options.getTargetDatabase() == null || options.getTargetDatabase().isBlank())
            ? sourceDb
            : options.getTargetDatabase().trim();
    String runId = resolveRunId(options, startInstant);

    LOG.info("Initializing MongoDB-to-Firestore Data Validator");
    LOG.info("  Run ID:          {}", runId);
    LOG.info("  Source URI:      {}", UriSanitizer.sanitize(options.getSourceUri()));
    LOG.info("  Target URI:      {}", UriSanitizer.sanitize(options.getTargetUri()));
    LOG.info("  Source Database: {}", sourceDb);
    LOG.info("  Target Database: {}", targetDb);
    LOG.info("  GCS Output Path: {}", options.getGcsOutputPath());

    SliceMode comparisonMode = parseSliceMode(options.getComparisonStrategy());
    PlanResult plan =
        CollectionAndIndexPlanner.planLive(
            options.getSourceUri(),
            options.getTargetUri(),
            sourceDb,
            targetDb,
            options.getCollections(),
            options.getCollectionMappings(),
            Boolean.TRUE.equals(options.getValidateIndexes()),
            options.getTargetChunkSize(),
            options.getMaxSplitsPerCollection(),
            runId,
            startInstant,
            comparisonMode);

    SliceReaderFactory readerFactory =
        new LiveMongoSliceReaderFactory(
            options.getSourceUri(),
            options.getTargetUri(),
            sourceDb,
            targetDb,
            options.getSourceReadPreference());

    Pipeline pipeline = Pipeline.create(options);
    buildPipelineGraph(
        pipeline, options, runId, sourceDb, targetDb, startInstant, plan, readerFactory);
    return pipeline.run();
  }

  @VisibleForTesting
  public static void buildPipelineGraph(
      Pipeline pipeline,
      MongoDbDataValidatorOptions options,
      String runId,
      String sourceDb,
      String targetDb,
      Instant startInstant,
      PlanResult plan,
      SliceReaderFactory readerFactory) {
    BsonDocumentComparator.Config comparatorConfig =
        new BsonDocumentComparator.Config(
            Boolean.TRUE.equals(options.getStrictTypeChecking()),
            Boolean.TRUE.equals(options.getIgnoreSubdocumentFieldOrder()),
            BsonDocumentComparator.Config.parseIgnoredFields(options.getIgnoredFields()),
            10);

    PCollection<SliceStats> sliceStats;
    PCollection<MismatchedDocument> docMismatches;

    if (plan.getSlices().isEmpty()) {
      sliceStats =
          pipeline.apply("EmptySliceStats", Create.empty(SerializableCoder.of(SliceStats.class)));
      docMismatches =
          pipeline.apply(
              "EmptySliceMismatches", Create.empty(SerializableCoder.of(MismatchedDocument.class)));
    } else {
      int maxConcurrentReads =
          options.getMaxConcurrentReads() == null ? 128 : options.getMaxConcurrentReads();
      List<ValidationSlotTask> slotTasks =
          ValidationSlotTask.distribute(plan.getSlices(), maxConcurrentReads);
      LOG.info(
          "Distributed {} validation slice(s) across {} concurrency slot(s) (maxConcurrentReads={})",
          plan.getSlices().size(),
          slotTasks.size(),
          maxConcurrentReads);
      System.err.printf(
          "[Validator] Distributed %d validation slice(s) across %d concurrency slot(s) (maxConcurrentReads=%d)%n",
          plan.getSlices().size(), slotTasks.size(), maxConcurrentReads);

      PCollectionTuple sliceOutputs =
          pipeline
              .apply(
                  "CreateValidationSlotTasks",
                  Create.of(slotTasks).withCoder(SerializableCoder.of(ValidationSlotTask.class)))
              .apply("DistributeSlotTasks", Reshuffle.viaRandomKey())
              .apply(
                  "CompareSlices",
                  ParDo.of(
                          new ComparePartitionSliceFn(
                              runId,
                              sourceDb,
                              targetDb,
                              options.getBatchSize(),
                              options.getMaxBatchBytes(),
                              comparatorConfig,
                              readerFactory))
                      .withOutputTags(
                          ComparePartitionSliceFn.SLICE_STATS_TAG,
                          TupleTagList.of(ComparePartitionSliceFn.CANDIDATE_MISMATCH_TAG)));

      sliceStats =
          sliceOutputs
              .get(ComparePartitionSliceFn.SLICE_STATS_TAG)
              .setCoder(SerializableCoder.of(SliceStats.class));
      docMismatches =
          sliceOutputs
              .get(ComparePartitionSliceFn.CANDIDATE_MISMATCH_TAG)
              .setCoder(SerializableCoder.of(MismatchedDocument.class));

      Set<String> batchLookupPairKeys = new HashSet<>();
      for (ValidationSlice slice : plan.getSlices()) {
        if (slice.getSliceMode() == SliceMode.BATCH_LOOKUP) {
          batchLookupPairKeys.add(
              slice.getSourceCollection() + "\u0000" + slice.getTargetCollection());
        }
      }
      if (!batchLookupPairKeys.isEmpty()) {
        final Set<String> targetPairs = Collections.unmodifiableSet(batchLookupPairKeys);
        PCollectionTuple reverseOutputs =
            sliceStats
                .apply(
                    "ExtractAccountedTargetCounts",
                    ParDo.of(
                        new DoFn<SliceStats, KV<String, Long>>() {
                          @ProcessElement
                          public void processElement(
                              @Element SliceStats stats, OutputReceiver<KV<String, Long>> out) {
                            if (targetPairs.contains(stats.getCollectionPairKey())) {
                              out.output(
                                  KV.of(stats.getCollectionPairKey(), stats.getTargetDocsScanned()));
                            }
                          }
                        }))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()))
                .apply("SumAccountedTargetCounts", Sum.longsPerKey())
                .apply(
                    "ConditionalReverseOrphanCheck",
                    ParDo.of(
                            new ConditionalReverseOrphanFn(
                                runId,
                                sourceDb,
                                targetDb,
                                options.getBatchSize(),
                                readerFactory))
                        .withOutputTags(
                            ConditionalReverseOrphanFn.EXTRA_STATS_TAG,
                            TupleTagList.of(ConditionalReverseOrphanFn.EXTRA_MISMATCH_TAG)));

        PCollection<SliceStats> extraStats =
            reverseOutputs
                .get(ConditionalReverseOrphanFn.EXTRA_STATS_TAG)
                .setCoder(SerializableCoder.of(SliceStats.class));
        PCollection<MismatchedDocument> extraMismatches =
            reverseOutputs
                .get(ConditionalReverseOrphanFn.EXTRA_MISMATCH_TAG)
                .setCoder(SerializableCoder.of(MismatchedDocument.class));

        sliceStats =
            PCollectionList.of(sliceStats)
                .and(extraStats)
                .apply("MergeAllSliceStats", Flatten.pCollections());
        docMismatches =
            PCollectionList.of(docMismatches)
                .and(extraMismatches)
                .apply("MergePass2Mismatches", Flatten.pCollections());
      }
    }

    PCollection<MismatchedDocument> allMismatches;
    if (plan.getCatalogAndIndexMismatches().isEmpty()) {
      allMismatches = docMismatches;
    } else {
      PCollection<MismatchedDocument> catalogMismatches =
          pipeline.apply(
              "CreateCatalogAndIndexMismatches",
              Create.of(plan.getCatalogAndIndexMismatches())
                  .withCoder(SerializableCoder.of(MismatchedDocument.class)));
      allMismatches =
          PCollectionList.of(catalogMismatches)
              .and(docMismatches)
              .apply("MergeAllMismatches", Flatten.pCollections());
    }

    sliceStats.apply(
        "WriteValidationReports",
        new ValidationReportTransform(
            runId,
            sourceDb,
            targetDb,
            options.getGcsOutputPath(),
            options.getBigQueryDataset(),
            startInstant.toString(),
            plan.getAllCollectionPairs().isEmpty()
                ? Collections.emptyMap()
                : plan.getAllCollectionPairs(),
            allMismatches));
  }

  static SliceMode parseSliceMode(String strategy) {
    if (strategy == null || strategy.isBlank()) {
      return SliceMode.BATCH_LOOKUP;
    }
    try {
      return SliceMode.valueOf(strategy.trim().toUpperCase(java.util.Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Unsupported comparisonStrategy '"
              + strategy
              + "'; expected SORTED_MERGE or BATCH_LOOKUP",
          e);
    }
  }

  static String resolveRunId(MongoDbDataValidatorOptions options, Instant startInstant) {
    if (options.getRunId() != null && !options.getRunId().isBlank()) {
      return options.getRunId().trim();
    }
    String jobName = options.getJobName();
    if (jobName == null || jobName.isBlank()) {
      jobName = "mongodb_dv";
    }
    return jobName + "_" + RUN_ID_TS_FMT.format(startInstant);
  }
}
