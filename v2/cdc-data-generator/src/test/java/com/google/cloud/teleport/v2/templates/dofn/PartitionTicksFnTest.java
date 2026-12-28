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
package com.google.cloud.teleport.v2.templates.dofn;

import static org.junit.Assert.assertEquals;

import com.google.cloud.teleport.v2.templates.model.DataGeneratorSchema;
import com.google.cloud.teleport.v2.templates.model.DataGeneratorTable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link PartitionTicksFn}. */
@RunWith(JUnit4.class)
public class PartitionTicksFnTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static DataGeneratorTable root(String name, int insertQps) {
    return DataGeneratorTable.builder()
        .name(name)
        .insertQps(insertQps)
        .updateQps(0)
        .deleteQps(0)
        .isRoot(true)
        .columns(ImmutableList.of())
        .primaryKeys(ImmutableList.of())
        .foreignKeys(ImmutableList.of())
        .uniqueKeys(ImmutableList.of())
        .recordsPerTick(1.0)
        .build();
  }

  private static DataGeneratorTable child(String name, String parent, int insertQps) {
    return DataGeneratorTable.builder()
        .name(name)
        .insertQps(insertQps)
        .updateQps(0)
        .deleteQps(0)
        .isRoot(false)
        .interleavedInTable(parent)
        .columns(ImmutableList.of())
        .primaryKeys(ImmutableList.of())
        .foreignKeys(ImmutableList.of())
        .uniqueKeys(ImmutableList.of())
        .recordsPerTick(1.0)
        .build();
  }

  @Test
  public void testTotalRootQps_sumsOnlyRootTables() {
    DataGeneratorSchema schema =
        DataGeneratorSchema.builder()
            .tables(
                ImmutableMap.of(
                    "A", root("A", 10),
                    "B", child("B", "A", 100),
                    "C", root("C", 50)))
            .build();
    assertEquals(60, PartitionTicksFn.totalRootQps(schema));
  }

  @Test
  public void testTotalRootQps_emptySchemaIsZero() {
    DataGeneratorSchema schema = DataGeneratorSchema.builder().tables(ImmutableMap.of()).build();
    assertEquals(0, PartitionTicksFn.totalRootQps(schema));
  }

  @Test
  public void testTotalRootQps_allNonRoot() {
    DataGeneratorSchema schema =
        DataGeneratorSchema.builder().tables(ImmutableMap.of("B", child("B", "A", 100))).build();
    assertEquals(0, PartitionTicksFn.totalRootQps(schema));
  }

  @Test
  public void testPartitionTicks_totalQpsGreaterThanMaxPartitionsWithRemainder() {
    DataGeneratorSchema schema =
        DataGeneratorSchema.builder().tables(ImmutableMap.of("A", root("A", 1003))).build();
    PCollectionView<DataGeneratorSchema> schemaView =
        pipeline.apply("MkSchema", Create.of(schema)).apply("AsView", View.asSingleton());

    long millis = 1_700_000_000_000L;
    PCollection<KV<Integer, KV<Long, Integer>>> output =
        pipeline
            .apply("Input", Create.of(Instant.ofEpochMilli(millis)))
            .apply(
                "Partition",
                ParDo.of(new PartitionTicksFn(schemaView, 10)).withSideInputs(schemaView))
            .setCoder(
                KvCoder.of(VarIntCoder.of(), KvCoder.of(VarLongCoder.of(), VarIntCoder.of())));

    List<KV<Integer, KV<Long, Integer>>> expected = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      expected.add(KV.of(i, KV.of(millis, i < 3 ? 101 : 100)));
    }

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testPartitionTicks_totalQpsLessThanMaxPartitionsNoZeroCount() {
    DataGeneratorSchema schema =
        DataGeneratorSchema.builder().tables(ImmutableMap.of("A", root("A", 4))).build();
    PCollectionView<DataGeneratorSchema> schemaView =
        pipeline.apply("MkSchema", Create.of(schema)).apply("AsView", View.asSingleton());

    long millis = 42_000L;
    PCollection<KV<Integer, KV<Long, Integer>>> output =
        pipeline
            .apply("Input", Create.of(Instant.ofEpochMilli(millis)))
            .apply(
                "Partition",
                ParDo.of(new PartitionTicksFn(schemaView, 1000)).withSideInputs(schemaView))
            .setCoder(
                KvCoder.of(VarIntCoder.of(), KvCoder.of(VarLongCoder.of(), VarIntCoder.of())));

    PAssert.that(output)
        .containsInAnyOrder(
            KV.of(0, KV.of(millis, 1)),
            KV.of(1, KV.of(millis, 1)),
            KV.of(2, KV.of(millis, 1)),
            KV.of(3, KV.of(millis, 1)));
    pipeline.run();
  }

  @Test
  public void testPartitionTicks_exactMultiple() {
    DataGeneratorSchema schema =
        DataGeneratorSchema.builder().tables(ImmutableMap.of("A", root("A", 1000))).build();
    PCollectionView<DataGeneratorSchema> schemaView =
        pipeline.apply("MkSchema", Create.of(schema)).apply("AsView", View.asSingleton());

    long millis = 99_000L;
    PCollection<KV<Integer, KV<Long, Integer>>> output =
        pipeline
            .apply("Input", Create.of(Instant.ofEpochMilli(millis)))
            .apply(
                "Partition",
                ParDo.of(new PartitionTicksFn(schemaView, 10)).withSideInputs(schemaView))
            .setCoder(
                KvCoder.of(VarIntCoder.of(), KvCoder.of(VarLongCoder.of(), VarIntCoder.of())));

    List<KV<Integer, KV<Long, Integer>>> expected = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      expected.add(KV.of(i, KV.of(millis, 100)));
    }

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run();
  }
}
