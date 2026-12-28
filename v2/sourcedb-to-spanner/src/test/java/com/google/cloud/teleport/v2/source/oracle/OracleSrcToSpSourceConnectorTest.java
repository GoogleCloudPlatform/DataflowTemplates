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
package com.google.cloud.teleport.v2.source.oracle;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.auth.dbauth.LocalCredentialsProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.JdbcIOWrapperConfig;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.CustomSchema.TimestampNano;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import org.apache.avro.Schema;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link OracleSrcToSpSourceConnector}. */
@RunWith(JUnit4.class)
public class OracleSrcToSpSourceConnectorTest {

  private final OracleSrcToSpSourceConnector connector = new OracleSrcToSpSourceConnector();

  private JdbcIOWrapperConfig buildConfig(String namespace) {
    return connector
        .getJdbcIOWrapperConfigBuilder(namespace)
        .setSourceSchemaReference(connector.getSourceSchemaReference("ORCLPDB1", namespace))
        .setSourceDbURL("jdbc:oracle:thin:@//localhost:1521/ORCLPDB1")
        .setDbAuth(
            LocalCredentialsProvider.builder()
                .setUserName("C##MIG_ADMIN")
                .setPassword("secret")
                .build())
        .setJdbcDriverClassName("oracle.jdbc.OracleDriver")
        .setJdbcDriverJars("ojdbc8.jar")
        .build();
  }

  @Test
  public void testGetTypeMapping() {
    assertThat(connector.getTypeMapping().get("TIMESTAMP"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH TIME ZONE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("TIMESTAMP WITH LOCAL TIME ZONE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP_NANO));
    assertThat(connector.getTypeMapping().get("DATE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.TIMESTAMP));
    assertThat(connector.getTypeMapping().get("BFILE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.UNSUPPORTED));
    assertThat(connector.getTypeMapping().get("FLOAT"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.DOUBLE));
    assertThat(connector.getTypeMapping().get("DOUBLE PRECISION"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.DOUBLE));
    assertThat(connector.getTypeMapping().get("BINARY_FLOAT"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.FLOAT));
    assertThat(connector.getTypeMapping().get("BINARY_DOUBLE"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.DOUBLE));
    assertThat(connector.getTypeMapping().get("INTERVAL YEAR TO MONTH"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.STRING));
    assertThat(connector.getTypeMapping().get("INTERVAL DAY TO SECOND"))
        .isEqualTo(UnifiedMappingProvider.getMapping(UnifiedMappingProvider.Type.STRING));
  }

  @Test
  public void testMultiColumnTimestampNanoSourceTableSchema() {
    SourceTableSchema tableSchema =
        SourceTableSchema.builder(new UnifiedTypeMapper(connector.getTypeMapping()))
            .setTableName("events")
            .addSourceColumnNameToSourceColumnType(
                "ts1", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "ts2", new SourceColumnType("TIMESTAMP", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tstz1", new SourceColumnType("TIMESTAMP WITH TIME ZONE", new Long[] {9L}, null))
            .addSourceColumnNameToSourceColumnType(
                "tsltz1",
                new SourceColumnType("TIMESTAMP WITH LOCAL TIME ZONE", new Long[] {9L}, null))
            .setEstimatedRowSize(0L)
            .build();

    Schema payloadSchema = tableSchema.avroSchema().getField("payload").schema();
    for (String col : new String[] {"ts1", "ts2", "tstz1", "tsltz1"}) {
      Schema nonNullSchema =
          payloadSchema.getField(col).schema().getTypes().stream()
              .filter(s -> s.getType() != Schema.Type.NULL)
              .findFirst()
              .orElseThrow();
      assertThat(nonNullSchema).isEqualTo(TimestampNano.SCHEMA);
    }
  }

  @Test
  public void testGetSourceSchemaReferenceNormalizesBlankNamespaces() {
    assertThat(connector.getSourceSchemaReference("ORCLPDB1", null).jdbc().namespace()).isNull();
    assertThat(connector.getSourceSchemaReference("ORCLPDB1", "").jdbc().namespace()).isNull();
    assertThat(connector.getSourceSchemaReference("ORCLPDB1", "   ").jdbc().namespace()).isNull();
    assertThat(connector.getSourceSchemaReference("ORCLPDB1", "APPDEMO").jdbc().namespace())
        .isEqualTo("APPDEMO");
    assertThat(
            connector.getSourceSchemaReference("ORCLPDB1", "  \"AppSchema\" ").jdbc().namespace())
        .isEqualTo("AppSchema");
  }

  @Test
  public void testGetJdbcIOWrapperConfigBuilderSetsCurrentSchemaInitSql() {
    assertThat(buildConfig("").sqlInitSeq()).isEmpty();
    assertThat(buildConfig(null).sqlInitSeq()).isEmpty();
    assertThat(buildConfig("   ").sqlInitSeq()).isEmpty();

    assertThat(buildConfig("APPDEMO").sqlInitSeq())
        .containsExactly("ALTER SESSION SET CURRENT_SCHEMA = \"APPDEMO\"");

    assertThat(buildConfig("\"C##APP$1\"").sqlInitSeq())
        .containsExactly("ALTER SESSION SET CURRENT_SCHEMA = \"C##APP$1\"");

    assertThat(buildConfig("  \"AppSchema\" ").sqlInitSeq())
        .containsExactly("ALTER SESSION SET CURRENT_SCHEMA = \"AppSchema\"");
  }

  @Test
  public void testInvalidNamespaceRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getJdbcIOWrapperConfigBuilder("APPDEMO; DROP TABLE USERS"));
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getSourceSchemaReference("ORCLPDB1", "APP\"DEMO"));
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getSourceSchemaReference("ORCLPDB1", "\"\""));
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getSourceSchemaReference("ORCLPDB1", "\"   \""));
    assertThrows(
        IllegalArgumentException.class, () -> connector.getSourceSchemaReference("ORCLPDB1", "\""));
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getSourceSchemaReference("ORCLPDB1", "\"APPDEMO"));
    assertThrows(
        IllegalArgumentException.class,
        () -> connector.getSourceSchemaReference("ORCLPDB1", "APPDEMO\""));
    assertThrows(
        IllegalArgumentException.class, () -> connector.getJdbcIOWrapperConfigBuilder("APP\nDEMO"));
  }
}
