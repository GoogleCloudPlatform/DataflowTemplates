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

import com.google.cloud.teleport.v2.reader.io.row.SourceRow;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.source.neptune.NeptuneCsvParser.CsvColumnHeader;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.FileIO.ReadableFile;
import org.apache.beam.sdk.io.fs.EmptyMatchTreatment;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Wait.OnSignal;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Beam {@link PTransform} that reads {@code neptune-export} CSV files in parallel from GCS (or
 * local filesystem) and emits {@link SourceRow} records for a target vertex or edge label.
 */
public final class NeptuneCsvTableReaderTransform
    extends PTransform<PBegin, PCollection<SourceRow>> {

  private static final Logger LOG = LoggerFactory.getLogger(NeptuneCsvTableReaderTransform.class);

  private final SourceSchemaReference schemaReference;
  private final NeptuneTableSpec tableSpec;
  @Nullable private final OnSignal<?> waitOnSignal;

  public NeptuneCsvTableReaderTransform(
      SourceSchemaReference schemaReference,
      NeptuneTableSpec tableSpec,
      @Nullable OnSignal<?> waitOnSignal) {
    this.schemaReference = schemaReference;
    this.tableSpec = tableSpec;
    this.waitOnSignal = waitOnSignal;
  }

  @Override
  public PCollection<SourceRow> expand(PBegin input) {
    PCollection<String> filePatternPCollection =
        input.apply(
            "CreateCsvFilePattern",
            Create.of(tableSpec.csvFileGlob()).withCoder(StringUtf8Coder.of()));

    if (waitOnSignal != null) {
      @SuppressWarnings("unchecked")
      OnSignal<String> typedWait = (OnSignal<String>) waitOnSignal;
      filePatternPCollection = filePatternPCollection.apply("WaitOnParentLevel", typedWait);
    }

    return filePatternPCollection
        .apply(
            "MatchNeptuneCsvFiles",
            FileIO.matchAll().withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW))
        .apply("ReadNeptuneCsvMatches", FileIO.readMatches())
        .apply("ReshuffleCsvFiles", Reshuffle.viaRandomKey())
        .apply(
            "ParseNeptuneCsvRows", ParDo.of(new ReadNeptuneCsvFileDoFn(schemaReference, tableSpec)))
        .setCoder(SerializableCoder.of(SourceRow.class));
  }

  static final class ReadNeptuneCsvFileDoFn extends DoFn<ReadableFile, SourceRow> {

    private final NeptuneTableSpec tableSpec;
    private final NeptuneRowMapper rowMapper;

    ReadNeptuneCsvFileDoFn(SourceSchemaReference schemaReference, NeptuneTableSpec tableSpec) {
      this.tableSpec = tableSpec;
      this.rowMapper = new NeptuneRowMapper(schemaReference, tableSpec);
    }

    @ProcessElement
    public void processElement(ProcessContext context) throws IOException {
      ReadableFile file = context.element();
      String filePath = file.getMetadata().resourceId().toString();
      long emitted = 0L;

      try (ReadableByteChannel channel = file.open();
          BufferedReader reader =
              new BufferedReader(Channels.newReader(channel, StandardCharsets.UTF_8))) {
        List<String> rawHeaders = NeptuneCsvParser.readNextRecord(reader);
        if (rawHeaders == null || rawHeaders.isEmpty()) {
          LOG.info("Skipping empty Neptune CSV file: {}", filePath);
          return;
        }
        List<CsvColumnHeader> headers = NeptuneCsvParser.parseHeaders(rawHeaders);

        List<String> rowCells;
        while ((rowCells = NeptuneCsvParser.readNextRecord(reader)) != null) {
          Instant now = Instant.now();
          long readTimeMicros = now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000L;
          SourceRow sourceRow = rowMapper.mapCsvRow(headers, rowCells, readTimeMicros);
          if (sourceRow != null) {
            context.output(sourceRow);
            emitted++;
          }
        }
      }

      LOG.info(
          "Finished reading Neptune CSV {} for {} '{}': emitted {} rows",
          filePath,
          tableSpec.entityKind(),
          tableSpec.sourceTableName(),
          emitted);
    }
  }
}
