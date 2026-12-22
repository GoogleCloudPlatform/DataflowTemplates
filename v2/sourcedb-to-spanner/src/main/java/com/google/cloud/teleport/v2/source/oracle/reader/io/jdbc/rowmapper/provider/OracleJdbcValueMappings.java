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

import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcMappings;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMappingsProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.ResultSetValueExtractor;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.ResultSetValueMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OracleJdbcValueMappings implements JdbcValueMappingsProvider {

  private static final Logger LOG = LoggerFactory.getLogger(OracleJdbcValueMappings.class);

  private static final ResultSetValueMapper<?> valuePassThrough = (value, schema) -> value;

  private static final ResultSetValueExtractor<java.sql.Timestamp> timestampExtractor =
      (rs, fieldName) -> rs.getTimestamp(fieldName);

  private static final ResultSetValueMapper<java.sql.Timestamp> timestampToAvroMicros =
      (value, schema) -> {
        return TimeUnit.SECONDS.toMicros(value.getTime() / 1000)
            + TimeUnit.NANOSECONDS.toMicros(value.getNanos());
      };

  private static GenericRecord toTimestampNano(Instant instant) {
    return new GenericRecordBuilder(TimestampNano.SCHEMA)
        .set(TimestampNano.SECONDS_FIELD_NAME, instant.getEpochSecond())
        .set(TimestampNano.NANOS_FIELD_NAME, instant.getNano())
        .build();
  }

  private static final ResultSetValueExtractor<LocalDateTime> localDateTimeExtractor =
      (rs, fieldName) -> rs.getObject(fieldName, LocalDateTime.class);

  private static final ResultSetValueMapper<LocalDateTime> localDateTimeToAvroTimestampNano =
      (value, schema) -> toTimestampNano(value.toInstant(ZoneOffset.UTC));

  private static final ResultSetValueExtractor<ZonedDateTime> zonedDateTimeExtractor =
      (rs, fieldName) -> rs.getObject(fieldName, ZonedDateTime.class);

  private static final ResultSetValueMapper<ZonedDateTime> zonedDateTimeToAvroTimestampNano =
      (value, schema) -> toTimestampNano(value.toInstant());

  private static final int DEFAULT_INTERVAL_LEADING_PRECISION = 2;
  private static final int DEFAULT_INTERVAL_FRACTIONAL_SECONDS_PRECISION = 6;
  private static final Pattern INTERVAL_YM_PATTERN = Pattern.compile("^([+-]?)(\\d+)-(\\d+)$");
  private static final Pattern INTERVAL_DS_PATTERN =
      Pattern.compile("^([+-]?)(\\d+)\\s+(\\d+):(\\d+):(\\d+)(?:\\.(\\d+))?$");

  private static final ResultSetValueExtractor<String> intervalYearToMonthExtractor =
      (rs, fieldName) -> {
        String raw = rs.getString(fieldName);
        if (raw == null) {
          return null;
        }
        int yearPrecision = DEFAULT_INTERVAL_LEADING_PRECISION;
        ResultSetMetaData meta = rs.getMetaData();
        if (meta != null) {
          int colIdx = rs.findColumn(fieldName);
          if (colIdx > 0) {
            int precision = meta.getPrecision(colIdx);
            if (precision >= 0) {
              yearPrecision = precision;
            }
          }
        }
        return formatIntervalYearToMonth(raw, yearPrecision);
      };

  private static final ResultSetValueExtractor<String> intervalDayToSecondExtractor =
      (rs, fieldName) -> {
        String raw = rs.getString(fieldName);
        if (raw == null) {
          return null;
        }
        int dayPrecision = DEFAULT_INTERVAL_LEADING_PRECISION;
        int secondScale = DEFAULT_INTERVAL_FRACTIONAL_SECONDS_PRECISION;
        ResultSetMetaData meta = rs.getMetaData();
        if (meta != null) {
          int colIdx = rs.findColumn(fieldName);
          if (colIdx > 0) {
            int precision = meta.getPrecision(colIdx);
            if (precision >= 0) {
              dayPrecision = precision;
            }
            int scale = meta.getScale(colIdx);
            if (scale >= 0) {
              secondScale = scale;
            }
          }
        }
        return formatIntervalDayToSecond(raw, dayPrecision, secondScale);
      };

  /**
   * Formats an Oracle {@code INTERVAL YEAR TO MONTH} string from ojdbc (e.g. {@code "1-2"}, {@code
   * "-1-2"}) into Oracle's canonical {@code TO_CHAR} representation with explicit sign and
   * zero-padding (e.g. {@code "+01-02"}, {@code "-01-02"}).
   */
  @VisibleForTesting
  static String formatIntervalYearToMonth(String raw, int yearPrecision) {
    if (raw == null) {
      return null;
    }
    Matcher matcher = INTERVAL_YM_PATTERN.matcher(raw.trim());
    if (!matcher.matches()) {
      return raw;
    }
    String years = matcher.group(2);
    String months = matcher.group(3);
    char sign =
        ("-".equals(matcher.group(1)) && !(isAllZeroes(years) && isAllZeroes(months))) ? '-' : '+';
    int effectivePrecision =
        yearPrecision >= 0 ? yearPrecision : DEFAULT_INTERVAL_LEADING_PRECISION;
    int yearWidth =
        (effectivePrecision == 0 && !isAllZeroes(years))
            ? DEFAULT_INTERVAL_LEADING_PRECISION
            : Math.max(1, effectivePrecision);
    return sign + padZeroes(years, yearWidth) + "-" + padZeroes(months, 2);
  }

  /**
   * Formats an Oracle {@code INTERVAL DAY TO SECOND} string from ojdbc (e.g. {@code "1 2:3:4.5"})
   * into Oracle's canonical {@code TO_CHAR} representation with explicit sign and zero-padding
   * (e.g. {@code "+01 02:03:04.500000"}).
   */
  @VisibleForTesting
  static String formatIntervalDayToSecond(String raw, int dayPrecision, int secondScale) {
    if (raw == null) {
      return null;
    }
    Matcher matcher = INTERVAL_DS_PATTERN.matcher(raw.trim());
    if (!matcher.matches()) {
      return raw;
    }
    String days = matcher.group(2);
    String hours = matcher.group(3);
    String minutes = matcher.group(4);
    String seconds = matcher.group(5);
    String frac = matcher.group(6);
    boolean allZeroFrac = frac == null || isAllZeroes(frac);
    boolean isZero =
        isAllZeroes(days)
            && isAllZeroes(hours)
            && isAllZeroes(minutes)
            && isAllZeroes(seconds)
            && allZeroFrac;
    char sign = ("-".equals(matcher.group(1)) && !isZero) ? '-' : '+';
    int effectivePrecision = dayPrecision >= 0 ? dayPrecision : DEFAULT_INTERVAL_LEADING_PRECISION;
    int dayWidth =
        (effectivePrecision == 0 && !isAllZeroes(days))
            ? DEFAULT_INTERVAL_LEADING_PRECISION
            : Math.max(1, effectivePrecision);
    String base =
        sign
            + padZeroes(days, dayWidth)
            + " "
            + padZeroes(hours, 2)
            + ":"
            + padZeroes(minutes, 2)
            + ":"
            + padZeroes(seconds, 2);
    int effectiveScale =
        secondScale >= 0 ? secondScale : DEFAULT_INTERVAL_FRACTIONAL_SECONDS_PRECISION;
    if (effectiveScale == 0) {
      return allZeroFrac ? base : base + "." + frac;
    }
    String fracDigits = frac == null ? "" : frac;
    if (fracDigits.length() < effectiveScale) {
      fracDigits = fracDigits + "0".repeat(effectiveScale - fracDigits.length());
    }
    return base + "." + fracDigits;
  }

  private static boolean isAllZeroes(String digits) {
    for (int i = 0; i < digits.length(); i++) {
      if (digits.charAt(i) != '0') {
        return false;
      }
    }
    return true;
  }

  private static String padZeroes(String digits, int minWidth) {
    int i = 0;
    while (i < digits.length() - 1 && digits.charAt(i) == '0') {
      i++;
    }
    String normalized = digits.substring(i);
    if (normalized.length() >= minWidth) {
      return normalized;
    }
    return "0".repeat(minWidth - normalized.length()) + normalized;
  }

  private static final ResultSetValueMapper<java.math.BigDecimal> bigDecimalToByteArray =
      (value, schema) -> {
        if (value == null) {
          return null;
        }
        // Force the DB-extracted decimal to safely adhere to the Avro schema's absolute scale
        return java.nio.ByteBuffer.wrap(
            value
                .setScale((int) schema.getObjectProp("scale"), java.math.RoundingMode.HALF_DOWN)
                .unscaledValue()
                .toByteArray());
      };

  private static final ResultSetValueMapper<byte[]> byteArrayToByteBuffer =
      (value, schema) -> {
        if (value == null) {
          return null;
        }
        return ByteBuffer.wrap(value);
      };

  private static long getLengthOrPrecision(SourceColumnType sourceColumnType) {
    Long[] mods = sourceColumnType.getMods();
    return (mods != null && mods.length > 0 && mods[0] != null) ? mods[0] : 0;
  }

  private static long getLengthOrPrecision(SourceColumnType sourceColumnType, long defaultValue) {
    long n = getLengthOrPrecision(sourceColumnType);
    if (n > 0) {
      return n;
    }
    LOG.warn(
        "Column {} has no length/precision (n={}). Using default: {}",
        sourceColumnType,
        n,
        defaultValue);
    return defaultValue;
  }

  /**
   * Static mapping of Oracle SourceColumnType to JdbcValueMapper alongside physical byte size
   * estimators.
   *
   * <p>Sizes referenced from Oracle 19c specification: <a
   * href="https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html">Oracle
   * Data Types</a>. If a column size is missing in the JDBC metadata, it gracefully falls back to
   * Oracle's standard conceptual maximums (e.g. 4000 for string literals).
   */
  private static final JdbcMappings JDBC_MAPPINGS =
      JdbcMappings.builder()
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-0BC16006-258A-4217-ABC2-0BAF8DE5B26E
           * Max standard byte limit is strictly 4000 bytes. While MAX_STRING_SIZE=EXTENDED enables 32767 bytes,
           * STANDARD is explicitly chosen to conservatively prevent Dataflow from splitting bundles into aggressively
           * undersized limits for unconfigured strings. Multiplied by 4 for safe UTF-8 byte packing fallback.
           */
          .put(
              "VARCHAR",
              ResultSet::getString,
              valuePassThrough,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 4000) * 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A9369ED7-DCA6-4AE0-B88E-630248DF8885
           * Max standard byte limit is strictly 4000 bytes. While MAX_STRING_SIZE=EXTENDED enables 32767 bytes,
           * STANDARD is explicitly chosen to prevent heavily aggressively undersized bundle packing bounds sizes.
           * Multiplied by 4 to pad UTF-8 encoding expansion bounds.
           */
          .put(
              "VARCHAR2",
              ResultSet::getString,
              valuePassThrough,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 4000) * 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-EAF4A5B7-5CBC-4B9F-84E3-CEB31BFAF2BF
           * Max physical length is absolutely 2000 bytes. Multiplied by 4 to pad UTF-8 encoding expansion bounds.
           */
          .put(
              "CHAR",
              ResultSet::getString,
              valuePassThrough,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 2000) * 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-E1DF77E9-8438-4F1E-BD1B-CEAECC2C80FF
           * Max standard byte limit is strictly 4000 bytes. While MAX_STRING_SIZE=EXTENDED enables 32767 bytes,
           * STANDARD is chosen to avoid artificially undersized buffer sizes. Multiplied by 4 to pad UTF-8 boundaries.
           */
          .put(
              "NVARCHAR2",
              ResultSet::getString,
              valuePassThrough,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 4000) * 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A87A6EF1-BEBF-48BB-98D1-98782E0FCDB8
           * Max absolute limit securely caps accurately at 2000 bytes physically. Multiplied by 4 for bounds logic.
           */
          .put(
              "NCHAR",
              ResultSet::getString,
              valuePassThrough,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 2000) * 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A033ED31-F998-4CE8-ACAD-65DABEBD6EA3
           * Max physical Oracle precision storage byte limit is 22. Scaled directly from documentation.
           */
          .put("NUMBER", ResultSet::getString, valuePassThrough, 22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A033ED31-F998-4CE8-ACAD-65DABEBD6EA3
           * Max physical Oracle precision storage byte limit is 22. Scaled directly from documentation.
           */
          .put("DECIMAL", ResultSet::getBigDecimal, bigDecimalToByteArray, 22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F579B4B8-0444-4CE0-B52F-73353E042EE7
           * Oracle FLOAT, FLOAT(p), DOUBLE PRECISION, and REAL all report TYPE_NAME="FLOAT" via
           * JDBC metadata with up to 126 binary digits of precision; extract as double to preserve
           * 64-bit precision. Oracle physical storage conceptual byte limit is 22 natively.
           */
          .put("FLOAT", ResultSet::getDouble, valuePassThrough, 22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-192EBCA6-95AE-4BE5-A473-F26DC63DB8DA
           * Oracle physical storage conceptual byte limit is 22 natively.
           */
          .put("DOUBLE PRECISION", ResultSet::getDouble, valuePassThrough, 22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F579B4B8-0444-4CE0-B52F-73353E042EE7
           * 32-bit floating point internally bounded natively to exactly 4 physical bytes.
           */
          .put("BINARY_FLOAT", ResultSet::getFloat, valuePassThrough, 4)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F579B4B8-0444-4CE0-B52F-73353E042EE7
           * 64-bit floating point inherently internally bounded natively to exactly 8 physical bytes.
           */
          .put("BINARY_DOUBLE", ResultSet::getDouble, valuePassThrough, 8)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A033ED31-F998-4CE8-ACAD-65DABEBD6EA3
           * ANSI compat. Maximum Oracle storage boundary limit fundamentally caps at 22 bytes.
           */
          .put(
              "INTEGER",
              (rs, colName) -> {
                BigDecimal val = rs.getBigDecimal(colName);
                return rs.wasNull() ? null : val.longValue();
              },
              valuePassThrough,
              22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A033ED31-F998-4CE8-ACAD-65DABEBD6EA3
           * ANSI compat. Maximum Oracle storage boundary limit fundamentally caps at 22 bytes.
           */
          .put(
              "INT",
              (rs, colName) -> {
                BigDecimal val = rs.getBigDecimal(colName);
                return rs.wasNull() ? null : val.longValue();
              },
              valuePassThrough,
              22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-A033ED31-F998-4CE8-ACAD-65DABEBD6EA3
           * ANSI compat. Maximum Oracle storage boundary limit fundamentally caps at 22 bytes.
           */
          .put(
              "SMALLINT",
              (rs, colName) -> {
                BigDecimal val = rs.getBigDecimal(colName);
                return rs.wasNull() ? null : val.longValue();
              },
              valuePassThrough,
              22)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F2EBDFEC-8BDD-48ED-9C1C-509BFDC4B325
           * Oracle essentially allocates exactly 7 physical bytes for standard representation.
           */
          .put("DATE", timestampExtractor, timestampToAvroMicros, 7)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F2EBDFEC-8BDD-48ED-9C1C-509BFDC4B325
           * Oracle essentially allocates exactly 11 physical bytes natively for standard representation.
           */
          .put("TIMESTAMP", localDateTimeExtractor, localDateTimeToAvroTimestampNano, 11)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F2EBDFEC-8BDD-48ED-9C1C-509BFDC4B325
           * Oracle essentially allocates exactly 13 physical bytes natively for standard representation.
           */
          .put(
              "TIMESTAMP WITH TIME ZONE",
              zonedDateTimeExtractor,
              zonedDateTimeToAvroTimestampNano,
              13)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-F2EBDFEC-8BDD-48ED-9C1C-509BFDC4B325
           * Oracle essentially allocates exactly 11 physical bytes natively for standard representation.
           */
          .put(
              "TIMESTAMP WITH LOCAL TIME ZONE",
              zonedDateTimeExtractor,
              zonedDateTimeToAvroTimestampNano,
              11)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-85D757CB-AEE1-41C8-A392-AD31BE662059
           * Oracle standard structurally dictates exactly 11 natively physical bytes accurately.
           */
          .put("INTERVAL YEAR TO MONTH", intervalYearToMonthExtractor, valuePassThrough, 11)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-85D757CB-AEE1-41C8-A392-AD31BE662059
           * Oracle standard structurally dictates exactly 11 natively physical bytes accurately.
           */
          .put("INTERVAL DAY TO SECOND", intervalDayToSecondExtractor, valuePassThrough, 11)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-561A85BE-7FB9-40FC-89DE-1CDEAED5E61B
           * Absolute physical maximum structurally limits beautifully clearly and properly rigidly explicitly to 2000.
           */
          .put(
              "RAW",
              ResultSet::getBytes,
              byteArrayToByteBuffer,
              sourceColumnType -> (int) getLengthOrPrecision(sourceColumnType, 2000))
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-0BC16006-258A-4217-ABC2-0BAF8DE5B26E
           * Transposed securely seamlessly to 1 primitive standard byte functionally.
           */
          .put("BOOLEAN", ResultSet::getBoolean, valuePassThrough, 1)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * Capacities span up to 4GB. Mapped identically to MySQL LONGTEXT constraints natively via Integer.MAX_VALUE.
           */
          .put("CLOB", ResultSet::getString, valuePassThrough, Integer.MAX_VALUE)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * Capacities span up to 4GB. Mapped identically to MySQL LONGTEXT constraints natively via Integer.MAX_VALUE.
           */
          .put("NCLOB", ResultSet::getString, valuePassThrough, Integer.MAX_VALUE)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * Capacities span up to 4GB. Mapped identically to MySQL LONGBLOB constraints natively via Integer.MAX_VALUE.
           */
          .put("BLOB", ResultSet::getBytes, byteArrayToByteBuffer, Integer.MAX_VALUE)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           */
          .put("ROWID", ResultSet::getString, valuePassThrough, 20)
          .put("UROWID", ResultSet::getString, valuePassThrough, 4000)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * BFILE references external OS files not readable via JDBC without opening them
           * (avoiding ORA-22289), and Datastream writes NULL for BFILE. Map to NULL (matching
           * JdbcValueMapper.UNSUPPORTED) with 0 estimated bytes so Bulk and Live stay consistent
           * across STRING/VARCHAR and BYTES/BYTEA Spanner targets.
           */
          .put("BFILE", (rs, fieldName) -> null, valuePassThrough, 0)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * Size of LONG RAW/LONG can go upto 2gb, so setting to Interger.MAX_VALUE
           */
          .put("LONG RAW", ResultSet::getBytes, byteArrayToByteBuffer, Integer.MAX_VALUE)
          .put("LONG", ResultSet::getString, valuePassThrough, Integer.MAX_VALUE)
          /*
           * Ref: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-D4EC7A0D-C119-4CB6-B6A2-EB0BCEDDBD35
           * Size of JSON can go upto 4gb, so setting to Interger.MAX_VALUE
           */
          .put("JSON", ResultSet::getString, valuePassThrough, Integer.MAX_VALUE)
          .build();

  @Override
  public ImmutableMap<String, JdbcValueMapper<?>> getMappings() {
    return JDBC_MAPPINGS.mappings();
  }

  /**
   * estimate the column size in bytes for a given column type.
   *
   * <p>Ref: <a
   * href="https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html">Oracle
   * Data Types</a> If type is unknown, it defaults safely to 100 bytes to tightly constrain bundle
   * metrics.
   */
  @Override
  public int estimateColumnSize(SourceColumnType sourceColumnType) {
    String typeName = sourceColumnType.getName().toUpperCase();
    if (JDBC_MAPPINGS.sizeEstimators().containsKey(typeName)) {
      return JDBC_MAPPINGS.sizeEstimators().get(typeName).apply(sourceColumnType);
    }
    LOG.warn("Unknown column type: {}. Defaulting to size: 65,535.", sourceColumnType);
    return 65_535;
  }
}
