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
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import oracle.jdbc.OracleBfile;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link OracleJdbcValueMappings}. */
@RunWith(JUnit4.class)
public class OracleJdbcValueMappingsTest {

  private final OracleJdbcValueMappings provider = new OracleJdbcValueMappings();

  @Test
  public void testTimestampPreservesNanosecondsAndFullRange() throws Exception {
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
  public void testTimestampWithTimeZonePreservesNanosecondsAndUtcInstant() throws Exception {
    ResultSet rs = mock(ResultSet.class);

    ZonedDateTime zdt =
        ZonedDateTime.of(2020, 6, 15, 18, 0, 45, 123456789, ZoneOffset.of("+05:30"));
    when(rs.getObject("tstz", ZonedDateTime.class)).thenReturn(zdt);
    GenericRecord rec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz", null);
    assertThat(rec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(zdt.toEpochSecond());
    assertThat(rec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

    ZonedDateTime farFuture = ZonedDateTime.of(9999, 12, 31, 23, 59, 59, 999999999, ZoneOffset.UTC);
    when(rs.getObject("tsltz", ZonedDateTime.class)).thenReturn(farFuture);
    GenericRecord ltzRec =
        (GenericRecord)
            provider
                .getMappings()
                .get("TIMESTAMP WITH LOCAL TIME ZONE")
                .mapValue(rs, "tsltz", null);
    assertThat(ltzRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(farFuture.toEpochSecond());
    assertThat(ltzRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(999999999);

    ZonedDateTime negOffsetPreEpoch =
        ZonedDateTime.of(1969, 12, 31, 18, 59, 59, 123456789, ZoneOffset.of("-05:00"));
    when(rs.getObject("tstz_neg", ZonedDateTime.class)).thenReturn(negOffsetPreEpoch);
    GenericRecord negRec =
        (GenericRecord)
            provider.getMappings().get("TIMESTAMP WITH TIME ZONE").mapValue(rs, "tstz_neg", null);
    assertThat(negRec.get(TimestampNano.SECONDS_FIELD_NAME)).isEqualTo(-1L);
    assertThat(negRec.get(TimestampNano.NANOS_FIELD_NAME)).isEqualTo(123456789);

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

  /** Simulates an OracleBfile object loaded from an isolated driver classloader. */
  public static class CustomClassLoaderBfile {
    private final String dirAlias;
    private final String name;

    public CustomClassLoaderBfile(String dirAlias, String name) {
      this.dirAlias = dirAlias;
      this.name = name;
    }

    public String getDirAlias() {
      return dirAlias;
    }

    public String getName() {
      return name;
    }
  }

  @Test
  public void testBfileExtractsLocatorUriWithoutOpeningFile() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    OracleBfile mockBfile = mock(OracleBfile.class);
    when(mockBfile.getDirAlias()).thenReturn("DATA_PUMP_DIR");
    when(mockBfile.getName()).thenReturn("report.pdf");
    when(rs.getObject("ext_bfile")).thenReturn(mockBfile);

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    Object mapped = bfileMapper.mapValue(rs, "ext_bfile", null);

    assertThat(mapped).isEqualTo("BFILE://DATA_PUMP_DIR/report.pdf");
    verify(mockBfile, never()).openFile();
    verify(rs, never()).getBytes("ext_bfile");
  }

  @Test
  public void testBfileNullReturnsNull() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn(null);

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "ext_bfile", null)).isNull();
  }

  @Test
  public void testBfileReflectiveFallbackForIsolatedClassLoader() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile"))
        .thenReturn(new CustomClassLoaderBfile("EXT_DIR", "sub/file.bin"));

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "ext_bfile", null))
        .isEqualTo("BFILE://EXT_DIR/sub/file.bin");
  }

  @Test
  public void testBfileCharSequenceFallback() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn("BFILE://DIR/file.txt");

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "ext_bfile", null)).isEqualTo("BFILE://DIR/file.txt");
  }

  @Test
  public void testBfilePropagatesSqlException() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    OracleBfile mockBfile = mock(OracleBfile.class);
    when(mockBfile.getDirAlias()).thenThrow(new SQLException("ORA-22285 test"));
    when(rs.getObject("ext_bfile")).thenReturn(mockBfile);

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThrows(SQLException.class, () -> bfileMapper.mapValue(rs, "ext_bfile", null));
  }

  @Test
  public void testBfileUnsupportedObjectTypeThrowsSqlException() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn(42);

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThrows(SQLException.class, () -> bfileMapper.mapValue(rs, "ext_bfile", null));
  }

  /** Public interface implemented by a non-public proxy class to test reflective lookup. */
  public interface PublicBfileLocator {
    String getDirAlias();

    String getName();
  }

  private static final class PrivateBfileProxy implements PublicBfileLocator {
    private final String dirAlias;
    private final String name;

    PrivateBfileProxy(String dirAlias, String name) {
      this.dirAlias = dirAlias;
      this.name = name;
    }

    @Override
    public String getDirAlias() {
      return dirAlias;
    }

    @Override
    public String getName() {
      return name;
    }
  }

  /** Simulates an isolated-classloader BFILE whose getters throw exceptions. */
  public static class ThrowingReflectiveBfile {
    private final Throwable toThrow;

    public ThrowingReflectiveBfile(Throwable toThrow) {
      this.toThrow = toThrow;
    }

    public String getDirAlias() throws Exception {
      if (toThrow instanceof SQLException) {
        throw (SQLException) toThrow;
      }
      if (toThrow instanceof RuntimeException) {
        throw (RuntimeException) toThrow;
      }
      throw new IllegalStateException(toThrow);
    }

    public String getName() {
      return "unused";
    }
  }

  @Test
  public void testBfileUsesSingleRoundtripCallableStatementWhenConnectionAvailable()
      throws Exception {
    ResultSet rs = mock(ResultSet.class);
    Statement stmt = mock(Statement.class);
    Connection conn = mock(Connection.class);
    CallableStatement cs = mock(CallableStatement.class);
    OracleBfile mockBfile = mock(OracleBfile.class);

    when(rs.getObject("ext_bfile")).thenReturn(mockBfile);
    when(rs.getStatement()).thenReturn(stmt);
    when(stmt.getConnection()).thenReturn(conn);
    when(conn.prepareCall("begin sys.dbms_lob.fileGetName(?, ?, ?); end;")).thenReturn(cs);
    when(cs.getString(2)).thenReturn("DATA_PUMP_DIR");
    when(cs.getString(3)).thenReturn("report.pdf");

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    Object mapped = bfileMapper.mapValue(rs, "ext_bfile", null);

    assertThat(mapped).isEqualTo("BFILE://DATA_PUMP_DIR/report.pdf");
    verify(cs).setObject(1, mockBfile);
    verify(cs).registerOutParameter(2, Types.VARCHAR);
    verify(cs).registerOutParameter(3, Types.VARCHAR);
    verify(cs).execute();
    verify(cs).close();
    verify(mockBfile, never()).getDirAlias();
    verify(mockBfile, never()).getName();
    verify(mockBfile, never()).openFile();
  }

  @Test
  public void testBfilePartialAndNullLocatorParts() throws Exception {
    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");

    ResultSet rsBothNull = mock(ResultSet.class);
    OracleBfile bothNull = mock(OracleBfile.class);
    when(bothNull.getDirAlias()).thenReturn(null);
    when(bothNull.getName()).thenReturn(null);
    when(rsBothNull.getObject("ext_bfile")).thenReturn(bothNull);
    assertThat(bfileMapper.mapValue(rsBothNull, "ext_bfile", null)).isNull();

    ResultSet rsDirNull = mock(ResultSet.class);
    OracleBfile dirNull = mock(OracleBfile.class);
    when(dirNull.getDirAlias()).thenReturn(null);
    when(dirNull.getName()).thenReturn("file.txt");
    when(rsDirNull.getObject("ext_bfile")).thenReturn(dirNull);
    assertThat(bfileMapper.mapValue(rsDirNull, "ext_bfile", null)).isEqualTo("BFILE:///file.txt");

    ResultSet rsNameNull = mock(ResultSet.class);
    OracleBfile nameNull = mock(OracleBfile.class);
    when(nameNull.getDirAlias()).thenReturn("DIR");
    when(nameNull.getName()).thenReturn(null);
    when(rsNameNull.getObject("ext_bfile")).thenReturn(nameNull);
    assertThat(bfileMapper.mapValue(rsNameNull, "ext_bfile", null)).isEqualTo("BFILE://DIR/");
  }

  @Test
  public void testBfileReflectiveFallbackViaPublicInterfaceOnNonPublicClass() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn(new PrivateBfileProxy("PROXY_DIR", "doc.bin"));

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "ext_bfile", null)).isEqualTo("BFILE://PROXY_DIR/doc.bin");
  }

  @Test
  public void testBfileReflectiveFallbackPropagatesInvocationTargetExceptions() throws Exception {
    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");

    SQLException sqlCause = new SQLException("ORA-22285 reflective");
    ResultSet rsSql = mock(ResultSet.class);
    when(rsSql.getObject("ext_bfile")).thenReturn(new ThrowingReflectiveBfile(sqlCause));
    SQLException thrownSql =
        assertThrows(SQLException.class, () -> bfileMapper.mapValue(rsSql, "ext_bfile", null));
    assertThat((Throwable) thrownSql).isSameInstanceAs(sqlCause);

    IllegalStateException runtimeCause = new IllegalStateException("locator error");
    ResultSet rsRuntime = mock(ResultSet.class);
    when(rsRuntime.getObject("ext_bfile")).thenReturn(new ThrowingReflectiveBfile(runtimeCause));
    SQLException thrownRuntime =
        assertThrows(SQLException.class, () -> bfileMapper.mapValue(rsRuntime, "ext_bfile", null));
    assertThat((Throwable) thrownRuntime).hasCauseThat().isSameInstanceAs(runtimeCause);
  }

  /** Public base class extended by a non-public subclass to test reflective superclass lookup. */
  public static class PublicBfileBase {
    private final String dirAlias;
    private final String name;

    protected PublicBfileBase(String dirAlias, String name) {
      this.dirAlias = dirAlias;
      this.name = name;
    }

    public String getDirAlias() {
      return dirAlias;
    }

    public String getName() {
      return name;
    }
  }

  private static final class PrivateBfileSubclass extends PublicBfileBase {
    PrivateBfileSubclass(String dirAlias, String name) {
      super(dirAlias, name);
    }
  }

  /** Object with non-String return type on getDirAlias(), must be rejected with SQLException. */
  public static class NonStringReturnBfile {
    public Integer getDirAlias() {
      return 123;
    }

    public String getName() {
      return "file.bin";
    }
  }

  @Test
  public void testBfileReflectiveFallbackViaPublicSuperclassOnNonPublicSubclass() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn(new PrivateBfileSubclass("SUPER_DIR", "item.bin"));

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThat(bfileMapper.mapValue(rs, "ext_bfile", null)).isEqualTo("BFILE://SUPER_DIR/item.bin");
  }

  @Test
  public void testBfileReflectiveFallbackRejectsNonStringReturnType() throws Exception {
    ResultSet rs = mock(ResultSet.class);
    when(rs.getObject("ext_bfile")).thenReturn(new NonStringReturnBfile());

    JdbcValueMapper<?> bfileMapper = provider.getMappings().get("BFILE");
    assertThrows(SQLException.class, () -> bfileMapper.mapValue(rs, "ext_bfile", null));
  }

  @Test
  public void testBfileColumnSizeEstimate() {
    int size = provider.estimateColumnSize(new SourceColumnType("BFILE", new Long[] {}, null));
    assertThat(size).isEqualTo(4000);
  }
}
