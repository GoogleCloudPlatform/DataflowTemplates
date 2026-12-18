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
package com.google.cloud.teleport.v2.mongodb.validator.dofn;

import com.google.cloud.teleport.v2.mongodb.validator.dofn.SliceReaderFactory.CloseableDocIterator;
import com.google.cloud.teleport.v2.mongodb.validator.dto.MismatchType;
import com.google.cloud.teleport.v2.mongodb.validator.dto.MismatchedDocument;
import com.google.cloud.teleport.v2.mongodb.validator.dto.SliceStats;
import com.google.cloud.teleport.v2.mongodb.validator.util.BsonEncodingUtils;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Collection-level Pass-2 reverse orphan check for {@code BATCH_LOOKUP} collections.
 *
 * <p>Compares the exact Target collection document count against the total number of distinct
 * Target documents already accounted for by Pass 1 ({@code accountedTargetDocs}). By the pigeonhole
 * principle, when {@code targetCount == accountedTargetDocs}, zero extra documents exist in Target
 * and Pass 2 is skipped completely (avoiding any full Target scan or Target {@code _id} index
 * requirement). When {@code targetCount > accountedTargetDocs}, executes a single unordered {@code
 * _id}-only scan of Target and batched {@code $in} lookups against Source to emit every {@link
 * MismatchType#EXTRA_IN_TARGET} discrepancy.
 */
public class ConditionalReverseOrphanFn extends DoFn<KV<String, Long>, SliceStats> {

  private static final Logger LOG = LoggerFactory.getLogger(ConditionalReverseOrphanFn.class);

  public static final TupleTag<SliceStats> EXTRA_STATS_TAG = new TupleTag<SliceStats>() {};
  public static final TupleTag<MismatchedDocument> EXTRA_MISMATCH_TAG =
      new TupleTag<MismatchedDocument>() {};

  private final Counter reversePassSkipped =
      Metrics.counter(ConditionalReverseOrphanFn.class, "reverse_pass_skipped_collections");
  private final Counter reversePassExecuted =
      Metrics.counter(ConditionalReverseOrphanFn.class, "reverse_pass_executed_collections");
  private final Counter extraTargetDocs =
      Metrics.counter(ConditionalReverseOrphanFn.class, "extra_target_docs");

  private final String runId;
  private final String sourceDb;
  private final String targetDb;
  private final int batchSize;
  private final SliceReaderFactory readerFactory;

  public ConditionalReverseOrphanFn(
      String runId,
      String sourceDb,
      String targetDb,
      int batchSize,
      SliceReaderFactory readerFactory) {
    this.runId = Objects.requireNonNull(runId, "runId");
    this.sourceDb = Objects.requireNonNull(sourceDb, "sourceDb");
    this.targetDb = Objects.requireNonNull(targetDb, "targetDb");
    this.batchSize = Math.max(1, batchSize);
    this.readerFactory = Objects.requireNonNull(readerFactory, "readerFactory");
  }

  @ProcessElement
  public void processElement(@Element KV<String, Long> pairAndAccountedTarget, MultiOutputReceiver out) {
    String pairKey = pairAndAccountedTarget.getKey();
    int sep = pairKey.indexOf('\u0000');
    String srcCol = sep >= 0 ? pairKey.substring(0, sep) : pairKey;
    String tgtCol = sep >= 0 ? pairKey.substring(sep + 1) : pairKey;
    long accountedTargetDocs =
        pairAndAccountedTarget.getValue() == null ? 0L : pairAndAccountedTarget.getValue();

    long targetExactCount;
    try {
      targetExactCount = readerFactory.countCollectionDocuments(true, tgtCol);
    } catch (Exception e) {
      LOG.warn(
          "Unable to count target collection '{}' before reverse pass ({}); running Pass 2.",
          tgtCol,
          e.getMessage());
      targetExactCount = Long.MAX_VALUE;
    }

    if (targetExactCount == accountedTargetDocs) {
      reversePassSkipped.inc();
      LOG.info(
          "Skipping Pass 2 reverse orphan scan for '{}' -> '{}': targetCount={} matches"
              + " accountedTargetDocs={}",
          srcCol,
          tgtCol,
          targetExactCount,
          accountedTargetDocs);
      return;
    }

    reversePassExecuted.inc();
    LOG.info(
        "Running Pass 2 reverse orphan scan for '{}' -> '{}': targetCount={}, accounted={}",
        srcCol,
        tgtCol,
        targetExactCount,
        accountedTargetDocs);

    String sliceId = srcCol + "#reverse-orphan-pass2";
    long extraCount = 0L;
    List<BsonValue> tgtIds = new ArrayList<>(batchSize);
    try (CloseableDocIterator tgtIter =
        readerFactory.openUnorderedCursor(
            true, tgtCol, new BsonDocument(), batchSize, /* idOnlyProjection= */ true)) {
      while (tgtIter.hasNext()) {
        BsonDocument tDoc = tgtIter.next();
        BsonValue id = tDoc.get("_id");
        if (id == null) {
          continue;
        }
        tgtIds.add(id);
        if (tgtIds.size() >= batchSize) {
          extraCount += flushOrphanBatch(srcCol, tgtCol, sliceId, tgtIds, out);
          tgtIds.clear();
        }
      }
      if (!tgtIds.isEmpty()) {
        extraCount += flushOrphanBatch(srcCol, tgtCol, sliceId, tgtIds, out);
      }
    } catch (Exception e) {
      LOG.error("Unrecoverable error during Pass 2 reverse scan for '{}': {}", tgtCol, e.getMessage(), e);
      out.get(EXTRA_MISMATCH_TAG)
          .output(
              new MismatchedDocument(
                  runId,
                  sourceDb,
                  targetDb,
                  srcCol,
                  tgtCol,
                  "{\"$sliceError\":\"" + sliceId + "\"}",
                  null,
                  MismatchType.SLICE_READ_ERROR,
                  "Unrecoverable Pass 2 reverse scan error: " + e.getMessage(),
                  sliceId,
                  Instant.now().toString(),
                  256));
    }

    if (extraCount > 0L) {
      extraTargetDocs.inc(extraCount);
      out.get(EXTRA_STATS_TAG)
          .output(new SliceStats(srcCol, tgtCol, sliceId, 0L, extraCount, 0L));
    }
  }

  private long flushOrphanBatch(
      String srcCol,
      String tgtCol,
      String sliceId,
      List<BsonValue> tgtIds,
      MultiOutputReceiver out) {
    Map<ByteBuffer, BsonDocument> srcMap =
        readerFactory.fetchBatchByIds(false, srcCol, tgtIds, /* idOnlyProjection= */ true);
    long extra = 0L;
    for (BsonValue id : tgtIds) {
      ByteBuffer key = ByteBuffer.wrap(BsonEncodingUtils.encodeIdBytes(id));
      if (!srcMap.containsKey(key)) {
        extra++;
        byte[] idBytes = BsonEncodingUtils.encodeIdBytes(id);
        out.get(EXTRA_MISMATCH_TAG)
            .output(
                new MismatchedDocument(
                    runId,
                    sourceDb,
                    targetDb,
                    srcCol,
                    tgtCol,
                    BsonEncodingUtils.toExtendedJson(id),
                    idBytes,
                    MismatchType.EXTRA_IN_TARGET,
                    "Extra document present in target collection '"
                        + tgtCol
                        + "' but absent in source",
                    sliceId,
                    Instant.now().toString(),
                    128));
      }
    }
    return extra;
  }
}
