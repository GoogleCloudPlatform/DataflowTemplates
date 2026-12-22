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
package com.google.cloud.teleport.v2.mapper;

import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.constants.GCSSpannerDVConstants;
import com.google.cloud.teleport.v2.dto.Column;
import com.google.cloud.teleport.v2.dto.ComparisonRecord;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.IndexColumn;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.avro.GenericRecordTypeConvertor;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.spanner.utils.ISpannerMigrationTransformer;
import com.google.cloud.teleport.v2.visitor.IUnifiedVisitor;
import com.google.cloud.teleport.v2.visitor.UnifiedHasherVisitor;
import com.google.cloud.teleport.v2.visitor.UnifiedStringVisitor;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Mapper class to convert various inputs into a {@link ComparisonRecord}. It handles the logic of
 * extracting data, converting types, and computing hashes.
 */
public class ComparisonRecordMapper implements Serializable {

  private static final Logger LOG = LoggerFactory.getLogger(ComparisonRecordMapper.class);
  private static final int CANONICAL_UUID_LENGTH = 36;
  private final ISchemaMapper schemaMapper;
  private final ISpannerMigrationTransformer transformer;
  private final Ddl ddl;
  private transient Map<Table, Set<String>> uuidColumnsByTable;

  public ComparisonRecordMapper(
      ISchemaMapper schemaMapper, ISpannerMigrationTransformer transformer, Ddl ddl) {
    this.schemaMapper = schemaMapper;
    this.transformer = transformer;
    this.ddl = ddl;
  }

  public ComparisonRecord mapFrom(GenericRecord avroRecord) {
    try {
      String tableName = avroRecord.get("tableName").toString();
      Object shardIdObj = avroRecord.get("shardId");
      String shardId =
          (shardIdObj != null && !shardIdObj.toString().trim().isEmpty())
              ? shardIdObj.toString()
              : null;
      GenericRecord payload = (GenericRecord) avroRecord.get("payload");
      GenericRecordTypeConvertor convertor =
          new GenericRecordTypeConvertor(schemaMapper, "", shardId, transformer);
      Map<String, Value> values = convertor.transformChangeEvent(payload, tableName);

      if (values == null) {
        return null;
      }
      // Map to Spanner table using mapper
      String spannerTableName = schemaMapper.getSpannerTableName("", tableName);
      String cleanSpannerTableName = getCleanTableName(spannerTableName);
      Table table = ddl.table(cleanSpannerTableName);
      if (table == null) {
        throw new RuntimeException("Table not found in DDL: " + cleanSpannerTableName);
      }
      List<String> pkNames =
          table.primaryKeys().stream().map(IndexColumn::name).collect(Collectors.toList());
      TreeMap<String, Value> sourceValues = new TreeMap<>(values);
      normalizeUuidValues(table, sourceValues);
      return buildRecord(spannerTableName, sourceValues, pkNames, shardId);
    } catch (Exception e) {
      throw new RuntimeException(
          "Error mapping GenericRecord to ComparisonRecord: " + e.getMessage(), e);
    }
  }

  public ComparisonRecord mapFrom(Struct spannerStruct) {
    TreeMap<String, Value> values = new TreeMap<>();
    String tableName = spannerStruct.getString(GCSSpannerDVConstants.TABLE_NAME_COLUMN);
    spannerStruct.getType().getStructFields().stream()
        .filter(field -> !field.getName().equals(GCSSpannerDVConstants.TABLE_NAME_COLUMN))
        .filter(field -> !schemaMapper.isGeneratedColumn("", tableName, field.getName()))
        .forEach(field -> values.put(field.getName(), spannerStruct.getValue(field.getName())));
    String cleanTableName = getCleanTableName(tableName);
    Table table = ddl.table(cleanTableName);
    if (table == null) {
      throw new RuntimeException("Table not found in DDL: " + cleanTableName);
    }
    List<String> pkNames =
        table.primaryKeys().stream().map(IndexColumn::name).collect(Collectors.toList());

    return buildRecord(tableName, values, pkNames, null);
  }

  /**
   * Builds the {@link ComparisonRecord} from the mapped data.
   *
   * <p><b>1. Strict Ordering with TreeMap:</b><br>
   * A {@link TreeMap} is used to store the data before hashing. This ensures that the keys (column
   * names) are always processed in their natural order (alphabetical). This is critical for
   * deterministic hashing; regardless of the order in which columns appear in the input source
   * (Avro or Spanner), the resulting hash must be identical for the same record content.
   *
   * <p><b>2. Type-Aware Hashing:</b><br>
   * This implementation uses a {@link UnifiedHasherVisitor} to perform type-aware hashing. Instead
   * of converting everything to strings (which risks collisions, e.g., "123" vs 123), specific
   * types are hashed with unique prefixes (sentinels). This ensures that a string "true" has a
   * different hash from a boolean {@code true}, enhancing collision resistance.
   *
   * <p><b>3. Murmur3 128-bit Hash:</b><br>
   * We use Murmur3 128-bit hashing. The 128-bit has a one in a quadrillion probability of collision
   * in a dataset of size 2.6 trillion. This provides scale assurance for most practical workloads.
   * 128 bit is also small enough for Dataflow's shuffle and GBK operations to be highly efficient
   * on.
   */
  private ComparisonRecord buildRecord(
      String tableName, TreeMap<String, Value> data, List<String> pkNames, String shardId) {

    // 1. Use the record data to compute the hash
    Hasher hasher = Hashing.murmur3_128().newHasher();
    UnifiedHasherVisitor hasherVisitor = new UnifiedHasherVisitor(hasher);
    for (Map.Entry<String, Value> entry : data.entrySet()) {
      // Hash the columnNames
      hasher.putString(entry.getKey(), StandardCharsets.UTF_8);
      // Hash the columnValues
      IUnifiedVisitor.dispatch(entry.getValue(), hasherVisitor);
    }
    // Add the tableName to the hasher at the end
    hasher.putString(tableName, StandardCharsets.UTF_8);
    String hash = hasher.hash().toString();

    // 2. Use the pk column names to form the full primary keys from the record data
    UnifiedStringVisitor stringVisitor = new UnifiedStringVisitor();
    List<Column> primaryKeyColumns =
        pkNames.stream()
            .map(
                pkName -> {
                  Value val = data.get(pkName);
                  IUnifiedVisitor.dispatch(val, stringVisitor);
                  return Column.builder()
                      .setColName(pkName)
                      .setColValue(stringVisitor.getResult())
                      .build();
                })
            .collect(Collectors.toList());

    String schemaName = getSchemaName(tableName);
    String cleanTableName = getCleanTableName(tableName);

    // 3. Build the final record
    return ComparisonRecord.builder()
        .setTableName(cleanTableName)
        .setHash(hash)
        .setPrimaryKeyColumns(primaryKeyColumns)
        .setSchemaName(schemaName)
        .setShardId(shardId)
        .build();
  }

  /**
   * Converts source values of Spanner UUID columns from strings to UUID values.
   *
   * <p>Source UUIDs reach the mapper as strings in the format of the source database (for example,
   * SQL Server returns {@code uniqueidentifier} values in uppercase), while Spanner returns UUID
   * values, which hash in the lowercase canonical form. Parsing the source string makes both sides
   * hash the same value. Strings that are not canonical 36-character UUIDs are left unchanged, so
   * that they are reported as mismatches.
   */
  private void normalizeUuidValues(Table table, Map<String, Value> values) {
    Set<String> uuidColumns = getUuidColumns(table);
    if (uuidColumns.isEmpty()) {
      return;
    }
    for (Map.Entry<String, Value> entry : values.entrySet()) {
      if (!uuidColumns.contains(entry.getKey().toLowerCase(Locale.ROOT))) {
        continue;
      }
      Value value = entry.getValue();
      if (value == null
          || value.isNull()
          || value.getType().getCode() != com.google.cloud.spanner.Type.Code.STRING) {
        continue;
      }
      String uuid = value.getString();
      // UUID.fromString also accepts short forms such as "1-2-3-4-5" and malformed 36-character
      // strings with shifted hyphens or a leading '+', so only the canonical 8-4-4-4-12 form is
      // converted.
      if (uuid.length() != CANONICAL_UUID_LENGTH) {
        continue;
      }
      try {
        UUID parsed = UUID.fromString(uuid);
        if (parsed.toString().equalsIgnoreCase(uuid)) {
          entry.setValue(Value.uuid(parsed));
        }
      } catch (IllegalArgumentException e) {
        LOG.debug("Source value of UUID column {} is not a valid UUID", entry.getKey(), e);
      }
    }
  }

  /**
   * Returns the lowercase names of the Spanner UUID columns of the table. The result is cached per
   * table, so that tables without UUID columns cost a single map lookup per row.
   */
  private Set<String> getUuidColumns(Table table) {
    if (uuidColumnsByTable == null) {
      uuidColumnsByTable = new IdentityHashMap<>();
    }
    return uuidColumnsByTable.computeIfAbsent(
        table,
        t -> {
          Set<String> uuidColumns =
              t.columns().stream()
                  .filter(
                      column ->
                          column.type().getCode() == Type.Code.UUID
                              || column.type().getCode() == Type.Code.PG_UUID)
                  .map(column -> column.name().toLowerCase(Locale.ROOT))
                  .collect(Collectors.toSet());
          return uuidColumns.isEmpty() ? Collections.emptySet() : uuidColumns;
        });
  }

  private static String getCleanTableName(String tableName) {
    if (tableName == null) {
      return null;
    }
    int dotIndex = tableName.indexOf('.');
    return dotIndex == -1 ? tableName : tableName.substring(dotIndex + 1);
  }

  private static String getSchemaName(String tableName) {
    if (tableName == null) {
      return null;
    }
    int dotIndex = tableName.indexOf('.');
    return dotIndex == -1 ? null : tableName.substring(0, dotIndex);
  }
}
