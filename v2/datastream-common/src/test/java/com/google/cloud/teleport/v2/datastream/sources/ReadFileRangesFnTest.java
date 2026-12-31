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
package com.google.cloud.teleport.v2.datastream.sources;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import java.io.IOException;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.FileBasedSource;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.fs.MatchResult.Metadata;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.ValueProvider.StaticValueProvider;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link ReadFileRangesFn}. */
@RunWith(JUnit4.class)
public class ReadFileRangesFnTest {

  @Rule public final transient TestPipeline testPipeline = TestPipeline.create();
  @Rule public final transient TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void testStorageExceptionFailsTheBundle() throws Exception {
    readFileWithFailure(
        new StorageException(
            0,
            "Error writing request body to server",
            new IOException("Error writing request body to server")));

    PipelineExecutionException thrown =
        assertThrows(PipelineExecutionException.class, () -> testPipeline.run());

    assertThat(Throwables.getRootCause(thrown))
        .hasMessageThat()
        .isEqualTo("Error writing request body to server");
  }

  @Test
  public void testWrappedStorageExceptionFailsTheBundle() throws Exception {
    readFileWithFailure(new RuntimeException(new StorageException(503, "Backend Error")));

    PipelineExecutionException thrown =
        assertThrows(PipelineExecutionException.class, () -> testPipeline.run());

    assertThat(Throwables.getRootCause(thrown)).hasMessageThat().isEqualTo("Backend Error");
  }

  @Test
  public void testStorageExceptionForMissingObjectIsIgnored() throws Exception {
    PAssert.that(readFileWithFailure(new StorageException(404, "Not Found"))).empty();

    testPipeline.run();
  }

  @Test
  public void testUnreadableFileDoesNotFailTheBundle() throws Exception {
    PAssert.that(
            readFileWithFailure(
                new RuntimeException("Issue parsing record", new IOException("Malformed JSON"))))
        .empty();

    testPipeline.run();
  }

  /** Applies {@link ReadFileRangesFn} to a file whose source throws the failure when opened. */
  private PCollection<String> readFileWithFailure(RuntimeException failure) throws IOException {
    String path = tempFolder.newFile("events.avro").getAbsolutePath();
    return testPipeline
        .apply("Match", FileIO.match().filepattern(path))
        .apply("ReadMatches", FileIO.readMatches())
        .apply(
            "ReadFileRanges",
            ParDo.of(
                new ReadFileRangesFn<String>(
                    fileName -> new FailingSource(fileName, failure),
                    new ReadFileRangesFn.ReadFileRangesFnExceptionHandler())))
        .setCoder(StringUtf8Coder.of());
  }

  private static class FailingSource extends FileBasedSource<String> {

    private final RuntimeException failure;

    FailingSource(String fileName, RuntimeException failure) {
      super(StaticValueProvider.of(fileName), 1L);
      this.failure = failure;
    }

    private FailingSource(Metadata metadata, long start, long end, RuntimeException failure) {
      super(metadata, 1L, start, end);
      this.failure = failure;
    }

    @Override
    protected FileBasedSource<String> createForSubrangeOfFile(
        Metadata metadata, long start, long end) {
      return new FailingSource(metadata, start, end, failure);
    }

    @Override
    protected FileBasedReader<String> createSingleFileReader(PipelineOptions options) {
      throw failure;
    }

    @Override
    public Coder<String> getOutputCoder() {
      return StringUtf8Coder.of();
    }
  }
}
