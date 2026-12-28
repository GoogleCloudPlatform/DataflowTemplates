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

import com.google.cloud.teleport.v2.options.OptionsToConfigBuilder;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.JdbcIOWrapperConfig;
import com.google.cloud.teleport.v2.reader.io.jdbc.iowrapper.config.SQLDialect;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcValueMappingsProvider;
import com.google.cloud.teleport.v2.reader.io.schema.SourceSchemaReference;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapper;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.UnifiedTypeMapping;
import com.google.cloud.teleport.v2.reader.io.schema.typemapping.provider.unified.UnifiedMappingProvider;
import com.google.cloud.teleport.v2.source.jdbc.AbstractJdbcSrcToSpSourceConnector;
import com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.iowrapper.config.defaults.OracleConfigDefaults;
import com.google.cloud.teleport.v2.spanner.migrations.constants.Constants;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.commons.lang3.StringUtils;

public class OracleSrcToSpSourceConnector extends AbstractJdbcSrcToSpSourceConnector {

  private static final ImmutableMap<String, UnifiedTypeMapping> MAPPING =
      ImmutableMap.<String, UnifiedMappingProvider.Type>builder()
          .put("VARCHAR", UnifiedMappingProvider.Type.STRING)
          .put("VARCHAR2", UnifiedMappingProvider.Type.STRING)
          .put("CHAR", UnifiedMappingProvider.Type.STRING)
          .put("NVARCHAR2", UnifiedMappingProvider.Type.STRING)
          .put("NCHAR", UnifiedMappingProvider.Type.STRING)
          .put("NUMBER", UnifiedMappingProvider.Type.NUMBER)
          .put("DECIMAL", UnifiedMappingProvider.Type.DECIMAL)
          // Oracle FLOAT, FLOAT(p), DOUBLE PRECISION, and REAL are subtypes of NUMBER (up to 126
          // binary digits) and all report TYPE_NAME="FLOAT" via JDBC metadata. Map to DOUBLE to
          // avoid narrowing 64-bit values to 32-bit float precision.
          .put("FLOAT", UnifiedMappingProvider.Type.DOUBLE)
          .put("DOUBLE PRECISION", UnifiedMappingProvider.Type.DOUBLE)
          .put("BINARY_FLOAT", UnifiedMappingProvider.Type.FLOAT)
          .put("BINARY_DOUBLE", UnifiedMappingProvider.Type.DOUBLE)
          .put("INTEGER", UnifiedMappingProvider.Type.LONG)
          .put("INT", UnifiedMappingProvider.Type.LONG)
          .put("SMALLINT", UnifiedMappingProvider.Type.LONG)
          .put("DATE", UnifiedMappingProvider.Type.TIMESTAMP)
          .put("TIMESTAMP", UnifiedMappingProvider.Type.TIMESTAMP_NANO)
          .put("TIMESTAMP WITH TIME ZONE", UnifiedMappingProvider.Type.TIMESTAMP_NANO)
          .put("TIMESTAMP WITH LOCAL TIME ZONE", UnifiedMappingProvider.Type.TIMESTAMP_NANO)
          .put("INTERVAL YEAR TO MONTH", UnifiedMappingProvider.Type.STRING)
          .put("INTERVAL DAY TO SECOND", UnifiedMappingProvider.Type.STRING)
          .put("RAW", UnifiedMappingProvider.Type.BYTES)
          .put("BOOLEAN", UnifiedMappingProvider.Type.BOOLEAN)
          .put("CLOB", UnifiedMappingProvider.Type.STRING)
          .put("NCLOB", UnifiedMappingProvider.Type.STRING)
          .put("BLOB", UnifiedMappingProvider.Type.BYTES)
          .put("ROWID", UnifiedMappingProvider.Type.STRING)
          .put("UROWID", UnifiedMappingProvider.Type.STRING)
          // BFILE references external OS files not readable via JDBC without opening them, and
          // Datastream writes NULL for BFILE. Map to UNSUPPORTED (NULL) for Bulk/Live parity and
          // compatibility with both STRING/VARCHAR and BYTES/BYTEA Spanner targets.
          .put("BFILE", UnifiedMappingProvider.Type.UNSUPPORTED)
          .put("LONG RAW", UnifiedMappingProvider.Type.BYTES)
          .put("LONG", UnifiedMappingProvider.Type.STRING)
          .put("JSON", UnifiedMappingProvider.Type.JSON)
          .build()
          .entrySet()
          .stream()
          .map(e -> Map.entry(e.getKey(), UnifiedMappingProvider.getMapping(e.getValue())))
          .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue));

  @Override
  public ImmutableMap<String, UnifiedTypeMapping> getTypeMapping() {
    return MAPPING;
  }

  public String getSourceType() {
    return Constants.ORACLE_SOURCE_TYPE;
  }

  @Override
  public JdbcValueMappingsProvider getJdbcValueMappingsProvider() {
    return OracleConfigDefaults.DEFAULT_ORACLE_VALUE_MAPPING_PROVIDER;
  }

  @Override
  public JdbcIOWrapperConfig.Builder getJdbcIOWrapperConfigBuilder() {
    return JdbcIOWrapperConfig.builder()
        .setSourceDbDialect(SQLDialect.ORACLE)
        .setUnifiedTypeMapper(new UnifiedTypeMapper(getTypeMapping()))
        .setDialectAdapter(OracleConfigDefaults.DEFAULT_ORACLE_DIALECT_ADAPTER)
        .setValueMappingsProvider(OracleConfigDefaults.DEFAULT_ORACLE_VALUE_MAPPING_PROVIDER)
        .setMaxConnections(OracleConfigDefaults.DEFAULT_ORACLE_MAX_CONNECTIONS)
        .setSqlInitSeq(OracleConfigDefaults.DEFAULT_ORACLE_INIT_SEQ)
        .setSchemaDiscoveryBackOff(OracleConfigDefaults.DEFAULT_ORACLE_SCHEMA_DISCOVERY_BACKOFF)
        .setTables(ImmutableList.of())
        .setTableVsPartitionColumns(ImmutableMap.of())
        .setReadWithUniformPartitionsFeatureEnabled(true)
        .setMaxPartitions(null)
        .setWaitOn(null)
        .setDbParallelizationForReads(null)
        .setDbParallelizationForSplitProcess(
            JdbcIOWrapperConfig.DEFAULT_PARALLELIZATION_FOR_SLIT_PROCESS)
        .setTestOnBorrow(JdbcIOWrapperConfig.DEFAULT_TEST_ON_BORROW)
        .setTestOnCreate(JdbcIOWrapperConfig.DEFAULT_TEST_ON_CREATE)
        .setTestOnReturn(JdbcIOWrapperConfig.DEFAULT_TEST_ON_RETURN)
        .setTestWhileIdle(JdbcIOWrapperConfig.DEFAULT_TEST_WILE_IDLE)
        .setValidationQuery("SELECT 1 FROM DUAL")
        .setRemoveAbandonedTimeout(JdbcIOWrapperConfig.DEFAULT_REMOVE_ABANDONED_TIMEOUT)
        .setMinEvictableIdleTimeMillis(JdbcIOWrapperConfig.DEFAULT_MIN_EVICTABLE_IDLE_TIME_MILLIS)
        .setSchemaDiscoveryConnectivityTimeoutMilliSeconds(
            JdbcIOWrapperConfig.DEFAULT_SCHEMA_DISCOVERY_CONNECTIVITY_TIMEOUT_MILLISECONDS)
        .setSplitStageCountHint(-1L)
        .setWorkerMemoryBytes(null)
        .setWorkerCores(null);
  }

  @Override
  public JdbcIOWrapperConfig.Builder getJdbcIOWrapperConfigBuilder(String namespace) {
    JdbcIOWrapperConfig.Builder builder = getJdbcIOWrapperConfigBuilder();
    if (StringUtils.isNotBlank(namespace)) {
      String normalizedNamespace = normalizeNamespace(namespace);
      ImmutableList<String> initSeq =
          ImmutableList.<String>builder()
              .addAll(OracleConfigDefaults.DEFAULT_ORACLE_INIT_SEQ)
              .add("ALTER SESSION SET CURRENT_SCHEMA = \"" + normalizedNamespace + "\"")
              .build();
      builder.setSqlInitSeq(initSeq);
    }
    return builder;
  }

  @Override
  public SourceSchemaReference getSourceSchemaReference(String dbName, String namespace) {
    JdbcSchemaReference.Builder builder = JdbcSchemaReference.builder().setDbName(dbName);
    if (StringUtils.isNotBlank(namespace)) {
      builder.setNamespace(normalizeNamespace(namespace));
    }
    return SourceSchemaReference.ofJdbc(builder.build());
  }

  /**
   * Normalizes and validates an Oracle schema/namespace identifier so it can be safely passed to
   * JDBC metadata lookups and double-quoted in {@code ALTER SESSION SET CURRENT_SCHEMA}.
   *
   * <p>Matching is case-sensitive and must match Oracle's data-dictionary case (uppercase for
   * standard unquoted schemas, exact case for quoted schemas). Matching outer double quotes are
   * unwrapped so both {@code AppSchema} and {@code "AppSchema"} normalize to {@code AppSchema}.
   */
  static String normalizeNamespace(String namespace) {
    String trimmed = namespace.trim();
    if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
      trimmed = trimmed.substring(1, trimmed.length() - 1);
    }
    if (StringUtils.isBlank(trimmed)) {
      throw new IllegalArgumentException("Oracle namespace must not be empty.");
    }
    for (int i = 0; i < trimmed.length(); i++) {
      char c = trimmed.charAt(i);
      if (c == '"' || c == ';' || Character.isISOControl(c)) {
        throw new IllegalArgumentException("Invalid Oracle namespace identifier: " + namespace);
      }
    }
    return trimmed;
  }

  @Override
  public String getJdbcUrl(
      String host,
      int port,
      String dbName,
      String connectionProperties,
      String namespace,
      Integer fetchSize) {
    String url = "jdbc:oracle:thin:@//" + host + ":" + port + "/" + dbName;
    if (StringUtils.isNotBlank(connectionProperties)) {
      url = url + "?" + connectionProperties;
    }
    if (fetchSize != null && fetchSize > 0) {
      url =
          OptionsToConfigBuilder.addParamToJdbcUrl(
              url, "defaultRowPrefetch", String.valueOf(fetchSize));
    }
    return url;
  }
}
