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
package com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.rowmapper.provider;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimeStampTzNano;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;

/** Unit tests for {@link OracleJdbcValueMappings}. */
public class OracleJdbcValueMappingsTest {

  @Test
  public void testTimestampPreservesNanosecondsAndFullRange() throws Exception {
    OracleJdbcValueMappings provider = new OracleJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);

    LocalDateTime mid = LocalDateTime.of(2020, 6, 15, 12, 30, 45, 123456789);
    when(rs.getObject("ts_mid", LocalDateTime.class)).thenReturn(mid);
    GenericRecord midRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_mid", null);
    assertThat(midRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(mid.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(midRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    LocalDateTime min = LocalDateTime.of(1, 1, 1, 0, 0, 0, 1);
    when(rs.getObject("ts_min", LocalDateTime.class)).thenReturn(min);
    GenericRecord minRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_min", null);
    assertThat(minRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(min.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(minRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(1);

    LocalDateTime max = LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999);
    when(rs.getObject("ts_max", LocalDateTime.class)).thenReturn(max);
    GenericRecord maxRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_max", null);
    assertThat(maxRec.get(TimestampNano.SECONDS_FIELD_NAME))
        .isEqualTo(max.toInstant(ZoneOffset.UTC).getEpochSecond());
    assertThat(maxRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(999999999);

    LocalDateTime preEpoch = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123456789);
    when(rs.getObject("ts_pre", LocalDateTime.class)).thenReturn(preEpoch);
    GenericRecord preRec =
        (GenericRecord) provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_pre", null);
    assertThat(preRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(preRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    when(rs.getObject("ts_null", LocalDateTime.class)).thenReturn(null);
    assertThat(provider.getMappings().get("TIMESTAMP").mapValue(rs, "ts_null", null)).isNull();
  }

  @Test
  public void testTimestampWithTimeZonePreservesNanosecondsAndOffset() throws Exception {
    OracleJdbcValueMappings provider = new OracleJdbcValueMappings();
    ResultSet rs = mock(ResultSet.class);

    ZonedDateTime zdt =
        ZonedDateTime.of(2020, 6, 15, 18, 0, 45, 123456789, ZoneOffset.of("+05:30"));
    when(rs.getObject("tstz", ZonedDateTime.class)).thenReturn(zdt);
    GenericRecord rec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz", null);
    assertThat(rec.get(TimeStampTzNano.SECONDS_FIELD_NAME)).isEqualTo(zdt.toEpochSecond());
    assertThat(rec.get(TimeStampTzNano.NANOS_FIELD_NAME)).isEqualTo(123456789);
    assertThat(rec.get(TimeStampTzNano.OFFSET_FIELD_NAME)).isEqualTo(19800000);

    ZonedDateTime farFuture = ZonedDateTime.of(9999, 12, 31, 23, 59, 59, 999999999, ZoneOffset.UTC);
    when(rs.getObject("tsltz", ZonedDateTime.class)).thenReturn(farFuture);
    GenericRecord ltzRec =
        (GenericRecord)
            provider
                .getMappings()
                .get("TIMESTAMP WITH LOCAL TIME ZONE")
                .mapValue(rs, "tsltz", null);
    assertThat(ltzRec.get(TimeStampTzNano.SECONDS_FIELD_NAME)).isEqualTo(farFuture.toEpochSecond());
    assertThat(ltzRec.get(TimeStampTzNano.NANOS_FIELD_NAME)).isEqualTo(999999999);
    assertThat(ltzRec.get(TimeStampTzNano.OFFSET_FIELD_NAME)).isEqualTo(0);

    ZonedDateTime negOffsetPreEpoch =
        ZonedDateTime.of(1969, 12, 31, 18, 59, 59, 123456789, ZoneOffset.of("-05:00"));
    when(rs.getObject("tstz_neg", ZonedDateTime.class)).thenReturn(negOffsetPreEpoch);
    GenericRecord negRec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz_neg", null);
    assertThat(negRec.get(TimeStampTzNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(negRec.get(TimeStampTzNano.NANOS_FIELD_NAME)).isEqualTo(123456789);
    assertThat(negRec.get(TimeStampTzNano.OFFSET_FIELD_NAME)).isEqualTo(-18000000);

    when(rs.getObject("tstz_null", ZonedDateTime.class)).thenReturn(null);
    assertThat(
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz_null", null))
        .isNull();
    assertThat(
            provider
                .getMappings()
                .get("TIMESTAMP WITH LOCAL TIME ZONE")
                .mapValue(rs, "tstz_null", null))
        .isNull();
  }
}
