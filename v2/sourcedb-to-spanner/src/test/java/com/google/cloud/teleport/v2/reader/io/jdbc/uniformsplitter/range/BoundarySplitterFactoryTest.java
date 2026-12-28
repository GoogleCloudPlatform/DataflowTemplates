/*
 * Copyright (C) 2024 Google LLC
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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range;

import static com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.BoundaryExtractorFactory.BYTE_ARRAY_CLASS;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.util.Map;
import org.apache.beam.sdk.transforms.DoFn.ProcessContext;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.commons.pool.impl.GenericObjectPool;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

/** Test class for {@link BoundarySplitterFactory}. */
@RunWith(MockitoJUnitRunner.class)
public class BoundarySplitterFactoryTest {
  @Test
  public void testLongBoundarySplitter() {
    BoundarySplitter<Long> splitter = BoundarySplitterFactory.create(Long.class);

    assertThat(splitter.getSplitPoint(Long.MAX_VALUE - 2, Long.MAX_VALUE, null, null, null))
        .isEqualTo(Long.MAX_VALUE - 1);
    assertThat(splitter.getSplitPoint(Long.MIN_VALUE, Long.MIN_VALUE + 4, null, null, null))
        .isEqualTo(Long.MIN_VALUE + 2);
    assertThat(splitter.getSplitPoint(Long.MIN_VALUE, Long.MAX_VALUE, null, null, null))
        .isEqualTo(-1L);
    assertThat(splitter.getSplitPoint(10L, 0L, null, null, null)).isEqualTo(5L);
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();
    assertThat(splitter.getSplitPoint(Long.MIN_VALUE + 2L, null, null, null, null))
        .isEqualTo(Long.MIN_VALUE + 1);
    assertThat(splitter.getSplitPoint(null, Long.MIN_VALUE, null, null, null))
        .isEqualTo(Long.MIN_VALUE);
  }

  @Test
  public void testIntegerBoundarySplitter() {
    BoundarySplitter<Integer> splitter = BoundarySplitterFactory.create(Integer.class);

    assertThat(splitter.getSplitPoint(Integer.MAX_VALUE - 2, Integer.MAX_VALUE, null, null, null))
        .isEqualTo(Integer.MAX_VALUE - 1);
    assertThat(splitter.getSplitPoint(Integer.MIN_VALUE, Integer.MIN_VALUE + 4, null, null, null))
        .isEqualTo(Integer.MIN_VALUE + 2);
    assertThat(splitter.getSplitPoint(Integer.MIN_VALUE, Integer.MAX_VALUE, null, null, null))
        .isEqualTo(-1);
    assertThat(splitter.getSplitPoint(10, 0, null, null, null)).isEqualTo(5);
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();
    assertThat(splitter.getSplitPoint(Integer.MIN_VALUE + 1, null, null, null, null))
        .isEqualTo(Integer.MIN_VALUE);
    assertThat(splitter.getSplitPoint(null, Integer.MIN_VALUE + 1, null, null, null))
        .isEqualTo(Integer.MIN_VALUE);
  }

  @Test
  public void testBigIntegerBoundarySplitter() {
    BoundarySplitter<BigInteger> splitter = BoundarySplitterFactory.create(BigInteger.class);
    BigInteger start = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(10L));
    BigInteger startByTwo = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(5L));
    BigInteger end = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(20L));
    BigInteger mid = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(15L));

    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(mid);
    assertThat(splitter.getSplitPoint(start, BigInteger.valueOf(0L), null, null, null))
        .isEqualTo(startByTwo);
    assertThat(
            splitter.getSplitPoint(
                BigInteger.valueOf(Long.MIN_VALUE),
                BigInteger.valueOf(Long.MAX_VALUE),
                null,
                null,
                null))
        .isEqualTo(BigInteger.valueOf(-1L));
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();
    assertThat(splitter.getSplitPoint(BigInteger.valueOf(42L), null, null, null, null))
        .isEqualTo(BigInteger.valueOf(21L));
    assertThat(splitter.getSplitPoint(null, BigInteger.valueOf(42L), null, null, null))
        .isEqualTo(BigInteger.valueOf(21L));
  }

  @Test
  public void testBigDecimalBoundarySplitterWholeNumbers() {
    BoundarySplitter<BigDecimal> splitter = BoundarySplitterFactory.create(BigDecimal.class);
    BigDecimal start =
        new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(10L)));
    BigDecimal startByTwo =
        new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(5L)));
    BigDecimal end =
        new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(20L)));
    BigDecimal mid =
        new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(15L)));
    BigDecimal zero = new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.ZERO));
    BigDecimal negOne = new BigDecimal(BigInteger.valueOf(-1L));
    BigDecimal longMax = new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE));
    BigDecimal longMin = new BigDecimal(BigInteger.valueOf(Long.MIN_VALUE));
    BigDecimal fortyTwo = new BigDecimal(BigInteger.valueOf(42L));
    BigDecimal twentyOne = new BigDecimal(BigInteger.valueOf(21L));

    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("dummy")
            .setColumnName("col1")
            .setColumnClass(BigDecimal.class)
            .setNumericScale(0)
            .build();

    assertThat(splitter.getSplitPoint(start, end, partitionColumn, null, null)).isEqualTo(mid);
    assertThat(splitter.getSplitPoint(start, zero, partitionColumn, null, null))
        .isEqualTo(startByTwo);
    assertThat(splitter.getSplitPoint(longMin, longMax, partitionColumn, null, null))
        .isEqualTo(negOne);
    assertThat(splitter.getSplitPoint(null, null, partitionColumn, null, null)).isNull();
    assertThat(splitter.getSplitPoint(fortyTwo, null, partitionColumn, null, null))
        .isEqualTo(twentyOne);
    assertThat(splitter.getSplitPoint(null, fortyTwo, partitionColumn, null, null))
        .isEqualTo(twentyOne);

    // Null checks
    assertThrows(
        NullPointerException.class, () -> splitter.getSplitPoint(start, end, null, null, null));
    assertThrows(
        NullPointerException.class,
        () ->
            // can't test via the splitter we need to use a different type since numeric scale is
            // required for BigDecimal columns
            BoundarySplitterFactory.splitBigDecimals(
                start,
                end,
                PartitionColumn.builder()
                    .setColumnTypeName("dummy")
                    .setColumnName("col1")
                    .setColumnClass(Integer.class)
                    .build()));
  }

  @Test
  public void testBigDecimalBoundarySplitterRealNumbers() {
    BoundarySplitter<BigDecimal> splitter = BoundarySplitterFactory.create(BigDecimal.class);
    BigDecimal start = new BigDecimal("1.01");
    BigDecimal end = new BigDecimal("1.03");

    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("dummy")
            .setColumnName("col1")
            .setColumnClass(BigDecimal.class)
            .setNumericScale(2)
            .build();
    System.out.println(partitionColumn.numericScale());

    assertThat(splitter.getSplitPoint(start, end, partitionColumn, null, null))
        .isEqualTo(new BigDecimal("1.02"));

    assertThat(splitter.getSplitPoint(start, start, partitionColumn, null, null)).isEqualTo(start);
    assertThat(splitter.getSplitPoint(null, null, partitionColumn, null, null)).isNull();
    assertThat(splitter.getSplitPoint(null, end, partitionColumn, null, null))
        .isEqualTo(new BigDecimal("0.51"));
    assertThat(splitter.getSplitPoint(start, null, partitionColumn, null, null))
        .isEqualTo(new BigDecimal("0.50"));
  }

  @Test
  public void testBigDecimalBoundarySplitterLargeAndMixedScales() {
    BoundarySplitter<BigDecimal> splitter = BoundarySplitterFactory.create(BigDecimal.class);

    // 38-digit integer PK (exceeds Long.MAX_VALUE)
    PartitionColumn colScale0 =
        PartitionColumn.builder()
            .setColumnTypeName("NUMBER")
            .setColumnName("id")
            .setColumnClass(BigDecimal.class)
            .setNumericScale(0)
            .build();
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("1"),
                new BigDecimal("99999999999999999999999999999999999999"),
                colScale0,
                null,
                null))
        .isEqualTo(new BigDecimal("50000000000000000000000000000000000000"));

    // Negative to positive fractional range with scale 2 (e.g. Oracle NUMBER(10,2))
    PartitionColumn colScale2 =
        PartitionColumn.builder()
            .setColumnTypeName("NUMBER")
            .setColumnName("id")
            .setColumnClass(BigDecimal.class)
            .setNumericScale(2)
            .build();
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("-1.25"), new BigDecimal("99999999.99"), colScale2, null, null))
        .isEqualTo(new BigDecimal("49999999.37"));
    // Unpadded zero (scale 0, as returned by Oracle JDBC) with scale-2 upper bound
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("0"), new BigDecimal("0.01"), colScale2, null, null))
        .isEqualTo(new BigDecimal("0.00"));

    // Unconstrained NUMBER/NUMERIC (numericScale=0) containing fractional values
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("-1.25"), new BigDecimal("99999999.99"), colScale0, null, null))
        .isEqualTo(new BigDecimal("49999999.37"));

    // Negative-scale Oracle NUMBER(5,-2) preserves scale -2 even when JDBC returns scale-0 ints
    PartitionColumn colNegScale =
        PartitionColumn.builder()
            .setColumnTypeName("NUMBER")
            .setColumnName("id")
            .setColumnClass(BigDecimal.class)
            .setNumericScale(-2)
            .build();
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("100"), new BigDecimal("500"), colNegScale, null, null))
        .isEqualTo(new BigDecimal("3E+2"));
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("1E+2"), new BigDecimal("5E+2"), colNegScale, null, null))
        .isEqualTo(new BigDecimal("3E+2"));
    // Adjacent keys in NUMBER(5,-2) split back to start so Boundary.isSplittable() returns false
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("100"), new BigDecimal("200"), colNegScale, null, null))
        .isEqualTo(new BigDecimal("1E+2"));
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("0"), new BigDecimal("100"), colNegScale, null, null))
        .isEqualTo(new BigDecimal("0E+2"));
    // Finer non-zero digits still widen scale without ArithmeticException
    assertThat(
            splitter.getSplitPoint(
                new BigDecimal("100"), new BigDecimal("250"), colNegScale, null, null))
        .isEqualTo(new BigDecimal("17E+1"));
  }

  @Test
  public void testDateBoundarySplitter() {
    BoundarySplitter<java.sql.Date> splitter = BoundarySplitterFactory.create(java.sql.Date.class);

    java.sql.Date start = java.sql.Date.valueOf("2025-12-01");
    java.sql.Date end = java.sql.Date.valueOf("2025-12-11");
    java.sql.Date mid = java.sql.Date.valueOf("2025-12-06");

    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(mid);
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();
    assertThat(splitter.getSplitPoint(null, end, null, null, null)).isNotNull();
    assertThat(splitter.getSplitPoint(start, null, null, null, null)).isNotNull();
    assertThat(splitter.getSplitPoint(start, start, null, null, null)).isEqualTo(start);
  }

  @Test
  public void testBytesIntegerBoundarySplitter() {
    BoundarySplitter<byte[]> splitter = BoundarySplitterFactory.create(BYTE_ARRAY_CLASS);
    byte[] start =
        BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(10L)).toByteArray();
    byte[] startByTwo =
        BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(5L)).toByteArray();
    byte[] end = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(20L)).toByteArray();
    byte[] mid = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(15L)).toByteArray();
    byte[] zero = BigInteger.ZERO.toByteArray();
    byte[] negOne = BigInteger.valueOf(-1L).toByteArray();
    byte[] longMax = BigInteger.valueOf(Long.MAX_VALUE).toByteArray();
    byte[] longMin = BigInteger.valueOf(Long.MIN_VALUE).toByteArray();
    byte[] fortyTwo = BigInteger.valueOf(42L).toByteArray();
    byte[] twentyOne = BigInteger.valueOf(21L).toByteArray();

    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(mid);
    assertThat(splitter.getSplitPoint(start, zero, null, null, null)).isEqualTo(startByTwo);
    assertThat(splitter.getSplitPoint(longMax, longMin, null, null, null)).isEqualTo(longMax);
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();
    assertThat(splitter.getSplitPoint(fortyTwo, null, null, null, null)).isEqualTo(twentyOne);
    assertThat(splitter.getSplitPoint(null, fortyTwo, null, null, null)).isEqualTo(twentyOne);
  }

  @Test
  public void testBytesUnsignedBoundarySplitter() {
    BoundarySplitter<byte[]> splitter = BoundarySplitterFactory.create(BYTE_ARRAY_CLASS);
    byte[] start = new byte[] {(byte) 0x80};
    byte[] end = new byte[] {(byte) 0x82};
    byte[] expectedMid = new byte[] {(byte) 0x81};

    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(expectedMid);
  }

  private static byte[] parseHexBytes(String hexString) {
    String cleanString = hexString.replace("-", "");
    byte[] bytes = new byte[cleanString.length() / 2];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) Integer.parseInt(cleanString.substring(i * 2, i * 2 + 2), 16);
    }
    return bytes;
  }

  @Test
  public void testUuidBoundarySplitter() {
    BoundarySplitter<byte[]> splitter = BoundarySplitterFactory.create(BYTE_ARRAY_CLASS);
    PartitionColumn col =
        PartitionColumn.builder()
            .setColumnName("id")
            .setColumnClass(BYTE_ARRAY_CLASS)
            .setColumnTypeName("uuid")
            .build();

    // 1. BigInteger Serialization Quirks
    // Case 1a: Sign-Byte Extension (Values >= 0x80...). BigInteger prepends a leading 0x00 byte
    // to keep numbers positive in two's complement (resulting in 17 bytes). Verifies exact 16-byte
    // truncation.
    byte[] start1 = parseHexBytes("80000000-0000-0000-0000-000000000000");
    byte[] end1 = parseHexBytes("ffffffff-ffff-ffff-ffff-ffffffffffff");
    byte[] expectedMid1 = parseHexBytes("bfffffff-ffff-ffff-ffff-ffffffffffff");
    byte[] mid1 = splitter.getSplitPoint(start1, end1, col, null, null);
    assertThat(mid1).isEqualTo(expectedMid1);

    // Case 1b: Leading Zeros Truncation (Small Values). BigInteger strips leading 0x00 bytes
    // to save space (resulting in arrays as short as 1 byte). Verifies left-padding to 16 bytes.
    byte[] start2 = parseHexBytes("00000000-0000-0000-0000-000000000000");
    byte[] end2 = parseHexBytes("00000000-0000-0000-0000-000000000020");
    byte[] expectedMid2 = parseHexBytes("00000000-0000-0000-0000-000000000010");
    byte[] mid2 = splitter.getSplitPoint(start2, end2, col, null, null);
    assertThat(mid2).isEqualTo(expectedMid2);

    // Case 1c: Absolute Zero UUID. Verifies correct 16-byte zero padding when start and end are
    // both 0.
    byte[] startZero = parseHexBytes("00000000-0000-0000-0000-000000000000");
    byte[] midZero = splitter.getSplitPoint(startZero, startZero, col, null, null);
    assertThat(midZero).isEqualTo(startZero);

    // 2. Open and Null Boundary Handling
    // Verifies that if both bounds are null, midpoint is null (empty table/slice).
    assertThat(splitter.getSplitPoint(null, null, col, null, null)).isNull();

    // 3. Mathematical Halving and Rounding
    // Verifies precise midpoint calculation spanning the entire 128-bit number space.
    byte[] expectedPerfectHalf = parseHexBytes("7fffffff-ffff-ffff-ffff-ffffffffffff");
    byte[] midPerfectHalf = splitter.getSplitPoint(startZero, end1, col, null, null);
    assertThat(midPerfectHalf).isEqualTo(expectedPerfectHalf);

    // Verifies floor rounding behavior when splitting two adjacent numbers (start + 1 == end).
    byte[] startAdjacent = parseHexBytes("00000000-0000-0000-0000-000000000001");
    byte[] endAdjacent = parseHexBytes("00000000-0000-0000-0000-000000000002");
    byte[] midAdjacent = splitter.getSplitPoint(startAdjacent, endAdjacent, col, null, null);
    assertThat(midAdjacent).isEqualTo(startAdjacent);

    // 4. Range Inversion
    // Verifies robust midpoint calculation when start and end bounds are passed in reverse order.
    byte[] midInverted = splitter.getSplitPoint(end1, startZero, col, null, null);
    assertThat(midInverted).isEqualTo(expectedPerfectHalf);
  }

  @Test
  public void testBitBoundarySplitter() {
    BoundarySplitter<String> splitter = BoundarySplitterFactory.createBitSplitter();

    String start = "0100";
    String end = "1010";
    String expectedMid = "0111";

    // 1. Standard Split
    // Verifies that valid binary start and end strings successfully calculate the correct midpoint.
    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(expectedMid);

    // 2. Both Boundaries Null
    // Verifies that providing no boundaries skips splitting and safely returns null.
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();

    // 3. Open Lower Bound
    // Verifies that a null start boundary implies a minimum value default (0) for calculating the
    // midpoint.
    assertThat(splitter.getSplitPoint(null, end, null, null, null)).isEqualTo("0101");

    // 4. Open Upper Bound
    // Verifies that a null end boundary implies a minimum value default (0) for calculating the
    // midpoint.
    assertThat(splitter.getSplitPoint(start, null, null, null, null)).isEqualTo("0010");
  }

  @Test
  public void testStringBoundarySplitter() {

    BoundaryTypeMapper mapper = new TestBoundaryTypeMapper();
    BoundarySplitter<String> splitter = BoundarySplitterFactory.create(String.class);
    StringBuilder repeatedA = new StringBuilder();
    StringBuilder repeatedAvg = new StringBuilder();
    StringBuilder longPaddedAvg = new StringBuilder();
    StringBuilder repeatedZ = new StringBuilder();
    for (int i = 0; i < 255; i++) {
      repeatedA.append('a');
      if (i == 0) {
        repeatedAvg.append('m');
        longPaddedAvg.append('m');
      } else {
        // The average of zz and aa is mz, just like average of 99 and 00 is 49.
        repeatedAvg.append('z');
        longPaddedAvg.append('a');
      }
      repeatedZ.append('z');
    }

    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("dummy")
            .setColumnName("col1")
            .setColumnClass(String.class)
            .setStringCollation(
                CollationReference.builder()
                    .setDbCharacterSet("latin1")
                    .setDbCollation("latin1_general_cs")
                    .setPadSpace(true)
                    .build())
            .setStringMaxLength(255)
            .build();

    // Same Length
    assertThat(
            splitter.getSplitPoint(
                "Spanner",
                "branner",
                partitionColumn.toBuilder().setStringMaxLength(7).build(),
                mapper,
                null))
        .isEqualTo("kdanner");
    // Variable Length
    assertThat(
            splitter.getSplitPoint(
                "cat",
                "mouse",
                partitionColumn.toBuilder().setStringMaxLength(5).build(),
                mapper,
                null))
        .isEqualTo("hhtwc");
    // Null and empty
    assertThat(splitter.getSplitPoint(null, null, partitionColumn, mapper, null)).isNull();
    assertThat(
            splitter.getSplitPoint(
                null, "z", partitionColumn.toBuilder().setStringMaxLength(1).build(), mapper, null))
        .isEqualTo("m");
    assertThat(
            splitter.getSplitPoint(
                "z", null, partitionColumn.toBuilder().setStringMaxLength(1).build(), mapper, null))
        .isEqualTo("m");
    assertThat(
            splitter.getSplitPoint(
                "z", "", partitionColumn.toBuilder().setStringMaxLength(1).build(), mapper, null))
        .isEqualTo("m");
    assertThat(
            splitter.getSplitPoint(
                "", "z", partitionColumn.toBuilder().setStringMaxLength(1).build(), mapper, null))
        .isEqualTo("m");

    // Long string
    assertThat(
            splitter.getSplitPoint(
                repeatedA.toString(),
                repeatedZ.toString(),
                partitionColumn.toBuilder().setStringMaxLength(255).build(),
                mapper,
                null))
        .isEqualTo(repeatedAvg.toString());
    assertThat(
            splitter.getSplitPoint(
                "a",
                "y",
                partitionColumn.toBuilder().setStringMaxLength(255).build(),
                mapper,
                null))
        .isEqualTo(longPaddedAvg.toString());

    // Null Checks.
    assertThrows(
        IllegalArgumentException.class,
        () -> splitter.getSplitPoint("Spanner", "branner", null, mapper, null));
    assertThrows(
        IllegalArgumentException.class,
        () -> splitter.getSplitPoint("Spanner", "branner", partitionColumn, null, null));
    // Mismatched types.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            splitter.getSplitPoint(
                "Spanner",
                "branner",
                PartitionColumn.builder()
                    .setColumnTypeName("dummy")
                    .setColumnName("intcol")
                    .setColumnClass(Integer.class)
                    // Missing numeric scale
                    .autoBuild(),
                mapper,
                null));
  }

  @Test
  public void testLocalTimeBoundarySplitter() {
    BoundarySplitter<LocalTime> splitter = BoundarySplitterFactory.create(LocalTime.class);

    LocalTime start = LocalTime.parse("08:00:00");
    LocalTime end = LocalTime.parse("16:00:00");
    LocalTime mid = LocalTime.parse("12:00:00");

    // 1. Standard Split
    // Verifies that valid LocalTime start and end bounds successfully calculate the correct
    // midpoint.
    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(mid);

    // 2. Both Boundaries Null
    // Verifies that providing no boundaries skips splitting and safely returns null.
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();

    // 3. Open Lower Bound
    // Verifies that a null start boundary implies a minimum value default (LocalTime.MIN) for
    // calculating the
    // midpoint.
    assertThat(splitter.getSplitPoint(null, end, null, null, null))
        .isEqualTo(LocalTime.parse("08:00:00"));

    // 4. Open Upper Bound
    // Verifies that a null end boundary implies a maximum value default (LocalTime.MAX) for
    // calculating the
    // midpoint.
    assertThat(splitter.getSplitPoint(start, null, null, null, null))
        .isEqualTo(LocalTime.parse("15:59:59.999999999"));
  }

  @Test
  public void testOffsetTimeBoundarySplitter() {
    BoundarySplitter<OffsetTime> splitter = BoundarySplitterFactory.create(OffsetTime.class);

    OffsetTime start = OffsetTime.parse("08:00:00+05:00");
    OffsetTime end = OffsetTime.parse("16:00:00+05:00");
    OffsetTime mid = OffsetTime.parse("07:00:00Z");

    // 1. Standard Split
    // Verifies that valid OffsetTime start and end bounds successfully calculate the correct
    // midpoint.
    assertThat(splitter.getSplitPoint(start, end, null, null, null)).isEqualTo(mid);

    // 2. Both Boundaries Null
    // Verifies that providing no boundaries skips splitting and safely returns null.
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isNull();

    // 3. Open Lower Bound
    // Verifies that a null start boundary implies a minimum value default (LocalTime.MIN) for
    // calculating the midpoint.
    assertThat(splitter.getSplitPoint(null, end, null, null, null))
        .isEqualTo(OffsetTime.parse("03:00:00Z"));

    // 4. Open Upper Bound
    // Verifies that a null end boundary implies a maximum value default (LocalTime.MAX) for
    // calculating the midpoint. The new logic intercepts LocalTime.MAX and uses exactly 24 hours,
    // so the midpoint between 08:00:00+05:00 and 24:00:00+05:00 is exactly 16:00:00+05:00, which is
    // 11:00:00Z.
    assertThat(splitter.getSplitPoint(start, null, null, null, null))
        .isEqualTo(OffsetTime.parse("11:00:00Z"));

    // 5. Crossing UTC Midnight Boundary
    // Verifies robust midpoint calculation when the time bounds cross the UTC midnight boundary.
    // 02:00+05:00 is 21:00 UTC (previous day). 06:00+05:00 is 01:00 UTC (current day).
    // The midpoint should correctly wrap back around to 04:00+05:00 (23:00 UTC).
    OffsetTime crossStart = OffsetTime.parse("02:00:00+05:00");
    OffsetTime crossEnd = OffsetTime.parse("06:00:00+05:00");
    OffsetTime crossMid = OffsetTime.parse("04:00:00+05:00");
    assertThat(splitter.getSplitPoint(crossStart, crossEnd, null, null, null)).isEqualTo(crossMid);
  }

  @Test
  public void testBoundarySplitterFactoryExceptions() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> BoundarySplitterFactory.create(GenericObjectPool.class));
  }

  @Test
  public void testInstantMapping() {
    assertThat(BoundarySplitterFactory.instantToBigIntNanos(Instant.MIN))
        .isEqualTo(new BigInteger("-31557014167219200000000000"));
    assertThat(
            BoundarySplitterFactory.bigIntNanosToInstant(
                BoundarySplitterFactory.instantToBigIntNanos(Instant.MIN)))
        .isEqualTo(Instant.MIN);
    assertThat(BoundarySplitterFactory.instantToBigIntNanos(Instant.MAX))
        .isEqualTo(new BigInteger("31556889864403199999999999"));
    assertThat(
            BoundarySplitterFactory.bigIntNanosToInstant(
                BoundarySplitterFactory.instantToBigIntNanos(Instant.MAX)))
        .isEqualTo(Instant.MAX);
    assertThat(BoundarySplitterFactory.instantToBigIntNanos(Instant.EPOCH))
        .isEqualTo(new BigInteger("0"));
    assertThat(
            BoundarySplitterFactory.bigIntNanosToInstant(
                BoundarySplitterFactory.instantToBigIntNanos(Instant.EPOCH)))
        .isEqualTo(Instant.EPOCH);
    assertThat(BoundarySplitterFactory.instantToBigIntNanos(null)).isNull();
    assertThat(BoundarySplitterFactory.bigIntNanosToInstant(null)).isNull();
    assertThat(BoundarySplitterFactory.timeStampToInstant(null)).isNull();
    assertThat(BoundarySplitterFactory.instantToTimestamp(null)).isNull();
    assertThat(BoundarySplitterFactory.timeStampToInstant(new Timestamp(0L)))
        .isEqualTo(Instant.EPOCH);
    assertThat(BoundarySplitterFactory.instantToTimestamp(Instant.EPOCH))
        .isEqualTo(new Timestamp(0L));
  }

  @Test
  public void testTimeStampSplitting() {
    assertThat(BoundarySplitterFactory.splitInstants(null, null)).isEqualTo(null);
    assertThat(BoundarySplitterFactory.splitInstants(null, Instant.EPOCH))
        .isEqualTo(BoundarySplitterFactory.splitInstants(Instant.EPOCH, null));
    assertThat(BoundarySplitterFactory.splitInstants(Instant.MIN, Instant.MAX))
        .isEqualTo(Instant.parse("0000-07-01T23:59:59.999999999Z"));

    BoundarySplitter<Timestamp> splitter = BoundarySplitterFactory.create(Timestamp.class);
    assertThat(
            splitter.getSplitPoint(
                Timestamp.valueOf("1970-01-01 00:00:00.000000000"),
                Timestamp.valueOf("1980-01-01 00:00:00.000000000"),
                PartitionColumn.builder()
                    .setColumnTypeName("dummy")
                    .setColumnName("col1")
                    .setColumnClass(Timestamp.class)
                    .build(),
                null,
                null))
        .isEqualTo(Timestamp.valueOf("1975-01-01 00:00:00.000000000"));
  }

  @Test
  public void testFloatBoundarySplitter() {
    BoundarySplitter<Float> splitter = BoundarySplitterFactory.create(Float.class);

    // 1. Standard Ascending Ranges
    // 0 to 10 -> 5
    assertThat(splitter.getSplitPoint(0.0f, 10.0f, null, null, null)).isEqualTo(5.0f);
    // Negative range: -20 to -10 -> -15
    assertThat(splitter.getSplitPoint(-20.0f, -10.0f, null, null, null)).isEqualTo(-15.0f);
    // Crossing zero symmetric: -100 to 100 -> 0
    assertThat(splitter.getSplitPoint(-100.0f, 100.0f, null, null, null)).isEqualTo(0.0f);
    // Crossing zero asymmetric: -50 to 100 -> 25
    assertThat(splitter.getSplitPoint(-50.0f, 100.0f, null, null, null)).isEqualTo(25.0f);

    // 2. Inverted Ranges (Start > End)
    // 10 to 0 -> 5 (Same as 0 to 10)
    assertThat(splitter.getSplitPoint(10.0f, 0.0f, null, null, null)).isEqualTo(5.0f);
    // -10 to -20 -> -15 (Same as -20 to -10)
    assertThat(splitter.getSplitPoint(-10.0f, -20.0f, null, null, null)).isEqualTo(-15.0f);
    // 100 to -100 -> 0 (Same as -100 to 100)
    assertThat(splitter.getSplitPoint(100.0f, -100.0f, null, null, null)).isEqualTo(0.0f);
    // 100 to -50 -> 25 (Same as -50 to 100)
    assertThat(splitter.getSplitPoint(100.0f, -50.0f, null, null, null)).isEqualTo(25.0f);

    // 3. Null Handling
    // Both Null the splitter does not process and return null
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isEqualTo(null);
    // Start Null (-Max) to 0 -> Split at half of negative max
    assertThat(splitter.getSplitPoint(null, 0.0f, null, null, null))
        .isEqualTo(-Float.MAX_VALUE / 2.0f);
    // 0 to End Null (+Max) -> Split at half of max
    assertThat(splitter.getSplitPoint(0.0f, null, null, null, null))
        .isEqualTo(Float.MAX_VALUE / 2.0f);

    // 4. Overflow Protection & Extreme Values
    // Large Positives: Max-100 to Max -> Max-50
    assertThat(splitter.getSplitPoint(Float.MAX_VALUE - 100.0f, Float.MAX_VALUE, null, null, null))
        .isEqualTo(Float.MAX_VALUE - 50.0f);
    // Large Negatives: -Max to -Max+100 -> -Max+50
    assertThat(
            splitter.getSplitPoint(-Float.MAX_VALUE, -Float.MAX_VALUE + 100.0f, null, null, null))
        .isEqualTo(-Float.MAX_VALUE + 50.0f);
    // Full Range: Max to -Max (Inverted Extreme) -> 0
    assertThat(splitter.getSplitPoint(Float.MAX_VALUE, -Float.MAX_VALUE, null, null, null))
        .isEqualTo(0.0f);
    // Small Positives: Min to Min-0.5 -> Min-0.25
    assertThat(splitter.getSplitPoint(Float.MIN_VALUE - 0.5f, Float.MIN_VALUE, null, null, null))
        .isEqualTo(Float.MIN_VALUE - 0.25f);
    // Small Negatives: -Min to -Min+0.5 -> -Min+0.25
    assertThat(splitter.getSplitPoint(-Float.MIN_VALUE, -Float.MIN_VALUE + 0.5f, null, null, null))
        .isEqualTo(-Float.MIN_VALUE + 0.25f);
    // Small Range: Min to -Min (Inverted Extreme) -> 0
    assertThat(splitter.getSplitPoint(Float.MIN_VALUE, -Float.MIN_VALUE, null, null, null))
        .isEqualTo(0.0f);

    // 5. Identity, start and end equals
    assertThat(splitter.getSplitPoint(5.0f, 5.0f, null, null, null)).isEqualTo(5.0f);
  }

  @Test
  public void testDoubleBoundarySplitter() {
    BoundarySplitter<Double> splitter = BoundarySplitterFactory.create(Double.class);

    // 1. Standard Ascending Ranges
    // 0 to 10 -> 5
    assertThat(splitter.getSplitPoint(0.0, 10.0, null, null, null)).isEqualTo(5.0);
    // Negative range: -20 to -10 -> -15
    assertThat(splitter.getSplitPoint(-20.0, -10.0, null, null, null)).isEqualTo(-15.0);
    // Crossing zero symmetric: -100 to 100 -> 0
    assertThat(splitter.getSplitPoint(-100.0, 100.0, null, null, null)).isEqualTo(0.0);
    // Crossing zero asymmetric: -50 to 100 -> 25
    assertThat(splitter.getSplitPoint(-50.0, 100.0, null, null, null)).isEqualTo(25.0);

    // 2. Inverted Ranges (Start > End)
    // 10 to 0 -> 5 (Same as 0 to 10)
    assertThat(splitter.getSplitPoint(10.0, 0.0, null, null, null)).isEqualTo(5.0);
    // -10 to -20 -> -15 (Same as -20 to -10)
    assertThat(splitter.getSplitPoint(-10.0, -20.0, null, null, null)).isEqualTo(-15.0);
    // 100 to -100 -> 0 (Same as -100 to 100)
    assertThat(splitter.getSplitPoint(100.0, -100.0, null, null, null)).isEqualTo(0.0);
    // 100 to -50 -> 25 (Same as -50 to 100)
    assertThat(splitter.getSplitPoint(100.0, -50.0, null, null, null)).isEqualTo(25.0);

    // 3. Null Handling
    // Both Null the splitter does not process and return null
    assertThat(splitter.getSplitPoint(null, null, null, null, null)).isEqualTo(null);
    // Start Null (-Max) to 0 -> Split at half of negative max
    assertThat(splitter.getSplitPoint(null, 0.0, null, null, null))
        .isEqualTo(-Double.MAX_VALUE / 2.0);
    // 0 to End Null (+Max) -> Split at half of max
    assertThat(splitter.getSplitPoint(0.0, null, null, null, null))
        .isEqualTo(Double.MAX_VALUE / 2.0);

    // 4. Overflow Protection & Extreme Values
    // Large Positives: Max-100 to Max -> Max-50
    assertThat(splitter.getSplitPoint(Double.MAX_VALUE - 100.0, Double.MAX_VALUE, null, null, null))
        .isEqualTo(Double.MAX_VALUE - 50.0);
    // Large Negatives: -Max to -Max+100 -> -Max+50
    assertThat(
            splitter.getSplitPoint(-Double.MAX_VALUE, -Double.MAX_VALUE + 100.0, null, null, null))
        .isEqualTo(-Double.MAX_VALUE + 50.0);
    // Full Range: Max to -Max (Inverted Extreme) -> 0
    assertThat(splitter.getSplitPoint(Double.MAX_VALUE, -Double.MAX_VALUE, null, null, null))
        .isEqualTo(0.0);
    // Small Positives: Min to Min-0.5 -> Min-0.25
    assertThat(splitter.getSplitPoint(Double.MIN_VALUE - 0.5, Double.MIN_VALUE, null, null, null))
        .isEqualTo(Double.MIN_VALUE - 0.25);
    // Small Negatives: -Min to -Min+0.5 -> -Min+0.25
    assertThat(splitter.getSplitPoint(-Double.MIN_VALUE, -Double.MIN_VALUE + 0.5, null, null, null))
        .isEqualTo(-Double.MIN_VALUE + 0.25);
    // Small Range: Min to -Min (Inverted Extreme) -> 0
    assertThat(splitter.getSplitPoint(Double.MIN_VALUE, -Double.MIN_VALUE, null, null, null))
        .isEqualTo(0.0);

    // 5. Identity, start and end equals
    assertThat(splitter.getSplitPoint(5.0, 5.0, null, null, null)).isEqualTo(5.0);
  }

  @Test
  public void testDurationBoundarySplitter() {
    BoundarySplitter<Duration> splitter = BoundarySplitterFactory.create(Duration.class);
    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("dummy")
            .setColumnName("col1")
            .setColumnClass(Duration.class)
            .setDatetimePrecision(2)
            .build();

    Duration start = Duration.parse("PT70H10M00.15S");
    Duration end = Duration.parse("PT72H30M50.4S");
    Duration mid = Duration.parse("PT71H20M25.27S");
    Duration zero = Duration.parse("PT0H");
    Duration min = Duration.parse("-PT838H59M59S");
    Duration max = Duration.parse("PT838H59M59S");

    assertThat(splitter.getSplitPoint(null, null, partitionColumn, null, null)).isEqualTo(null);
    assertThat(splitter.getSplitPoint(start, null, partitionColumn, null, null))
        .isEqualTo(Duration.parse("PT35H5M00.07S"));
    assertThat(splitter.getSplitPoint(null, end, partitionColumn, null, null))
        .isEqualTo(Duration.parse("PT36H15M25.2S"));
    assertThat(splitter.getSplitPoint(start, end, partitionColumn, null, null)).isEqualTo(mid);
    assertThat(splitter.getSplitPoint(min, max, partitionColumn, null, null)).isEqualTo(zero);

    // Null checks
    assertThrows(
        NullPointerException.class, () -> splitter.getSplitPoint(start, end, null, null, null));
    assertThrows(
        NullPointerException.class,
        () ->
            // can't test via the splitter we need to use a different type since datetime precision
            // is required for Duration columns
            BoundarySplitterFactory.splitDurations(
                start,
                end,
                PartitionColumn.builder()
                    .setColumnTypeName("dummy")
                    .setColumnName("col1")
                    .setColumnClass(Integer.class)
                    .build()));
  }

  @Test
  public void testStringBoundarySplitterSurrogatePairs() {
    CollationReference collationReference =
        CollationReference.builder()
            .setDbCharacterSet("utf8mb4")
            .setDbCollation("utf8mb4_bin")
            .setPadSpace(true)
            .build();
    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("VARCHAR")
            .setColumnName("col1")
            .setColumnClass(String.class)
            .setStringMaxLength(200)
            .setStringCollation(collationReference)
            .build();

    TestBoundaryTypeMapper typeMapper = new TestBoundaryTypeMapper();
    // Test with strings sharing a surrogate pair prefix (emoji 😀)
    String start = "😀a";
    String end = "😀c";

    String split =
        BoundarySplitterFactory.splitStrings(start, end, partitionColumn, typeMapper, null);
    assertThat(split).startsWith("😀b");
  }

  @Test
  public void testStringBoundarySplitterPadLengthInCodePoints() {
    PartitionColumn partitionColumn =
        PartitionColumn.builder()
            .setColumnTypeName("VARCHAR")
            .setColumnName("col1")
            .setColumnClass(String.class)
            .setStringMaxLength(4)
            .setStringCollation(
                CollationReference.builder()
                    .setDbCharacterSet("utf8mb4")
                    .setDbCollation("utf8mb4_bin")
                    .setPadSpace(true)
                    .build())
            .build();
    PadLengthRecordingTypeMapper typeMapper = new PadLengthRecordingTypeMapper();

    // 4 supplementary characters = 4 code points but 8 UTF-16 code units.
    BoundarySplitterFactory.splitStrings("😀😀😀😀", null, partitionColumn, typeMapper, null);
    assertThat(typeMapper.lengthsToPad).containsExactly(4, 4);

    // Common prefix of 2 supplementary characters leaves 2 code points for the suffix.
    typeMapper.lengthsToPad.clear();
    BoundarySplitterFactory.splitStrings("😀😀a", "😀😀c", partitionColumn, typeMapper, null);
    assertThat(typeMapper.lengthsToPad).containsExactly(2, 2);
  }

  /* Records the lengthToPad passed by splitStrings. */
  private static class PadLengthRecordingTypeMapper implements BoundaryTypeMapper {
    final java.util.List<Integer> lengthsToPad = new java.util.ArrayList<>();

    @Override
    public BigInteger mapStringToBigInteger(
        String element,
        int lengthToPad,
        PartitionColumn partitionColumn,
        ProcessContext processContext) {
      lengthsToPad.add(lengthToPad);
      return BigInteger.ZERO;
    }

    @Override
    public String unMapStringFromBigInteger(
        BigInteger element, PartitionColumn partitionColumn, ProcessContext processContext) {
      return "";
    }

    @Override
    public PCollectionView<Map<CollationReference, CollationMapper>> getCollationMapperView() {
      return null;
    }
  }

  /* Not for production as it does not look at collation ordering */
  private class TestBoundaryTypeMapper implements BoundaryTypeMapper {

    private static final long CHARACTER_SET_SIZE = 26L;

    private long getOrdinalPosition(char c) {
      return Character.toLowerCase(c) - 'a';
    }

    private char getCharacterFromPosition(long position) {
      return (char) ('a' + position);
    }

    @Override
    public BigInteger mapStringToBigInteger(
        String element,
        int lengthToPad,
        PartitionColumn partitionColumn,
        ProcessContext processContext) {
      BigInteger ret = BigInteger.ZERO;
      for (char c : element.toCharArray()) {
        ret =
            ret.multiply(BigInteger.valueOf(CHARACTER_SET_SIZE))
                .add(BigInteger.valueOf(getOrdinalPosition(c)));
      }
      for (int i = element.length(); i < lengthToPad; i++) {
        ret = ret.multiply(BigInteger.valueOf(CHARACTER_SET_SIZE));
      }
      return ret;
    }

    @Override
    public String unMapStringFromBigInteger(
        BigInteger element, PartitionColumn partitionColumn, ProcessContext processContext) {
      StringBuilder word = new StringBuilder();
      while (element != BigInteger.ZERO) {
        BigInteger reminder = element.mod(BigInteger.valueOf(CHARACTER_SET_SIZE));
        char c = getCharacterFromPosition(reminder.longValue());
        word.append(c);
        element = element.divide(BigInteger.valueOf(CHARACTER_SET_SIZE));
      }
      String ret = word.reverse().toString();
      return ret;
    }

    @Override
    public PCollectionView<Map<CollationReference, CollationMapper>> getCollationMapperView() {
      return null;
    }
  }
}
