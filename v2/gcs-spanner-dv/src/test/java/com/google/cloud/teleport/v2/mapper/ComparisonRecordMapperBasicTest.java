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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Value;
import com.google.cloud.teleport.v2.constants.GCSSpannerDVConstants;
import com.google.cloud.teleport.v2.dto.ComparisonRecord;
import com.google.cloud.teleport.v2.spanner.ddl.Column;
import com.google.cloud.teleport.v2.spanner.ddl.Ddl;
import com.google.cloud.teleport.v2.spanner.ddl.IndexColumn;
import com.google.cloud.teleport.v2.spanner.ddl.Table;
import com.google.cloud.teleport.v2.spanner.migrations.schema.ISchemaMapper;
import com.google.cloud.teleport.v2.spanner.type.Type;
import com.google.cloud.teleport.v2.spanner.utils.ISpannerMigrationTransformer;
import com.google.cloud.teleport.v2.spanner.utils.MigrationTransformationResponse;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * This test tests for coverage of mapping scenarios from {@link GenericRecord} and {@link Struct}.
 */
@RunWith(JUnit4.class)
public class ComparisonRecordMapperBasicTest {

  private ISchemaMapper mockSchemaMapper;
  private ISpannerMigrationTransformer mockTransformer;
  private Ddl mockDdl;
  private ComparisonRecordMapper mapper;

  @Before
  public void setUp() {
    mockSchemaMapper = mock(ISchemaMapper.class);
    mockTransformer = mock(ISpannerMigrationTransformer.class);
    mockDdl = mock(Ddl.class);
    mapper = new ComparisonRecordMapper(mockSchemaMapper, mockTransformer, mockDdl);
  }

  @Test
  public void testMapFromSpannerStruct() throws Exception {
    String tableName = "public.Users";
    String cleanTableName = "Users";
    Struct struct =
        Struct.newBuilder()
            .set("id")
            .to(1L)
            .set("name")
            .to("Alice")
            .set(GCSSpannerDVConstants.TABLE_NAME_COLUMN)
            .to(tableName)
            .build();

    Table mockTable = mock(Table.class);

    when(mockTable.columns()).thenReturn(com.google.common.collect.ImmutableList.of());
    when(mockDdl.table(cleanTableName)).thenReturn(mockTable);

    // Mock primary keys
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    ComparisonRecord record = mapper.mapFrom(struct);

    assertNotNull(record);
    assertEquals(cleanTableName, record.getTableName());
    assertEquals("public", record.getSchemaName());
    assertEquals(1, record.getPrimaryKeyColumns().size());
    assertEquals("id", record.getPrimaryKeyColumns().get(0).getColName());
    assertEquals("1", record.getPrimaryKeyColumns().get(0).getColValue());
    assertNull(record.getShardId());
  }

  @Test
  public void testMapFromSpannerStruct_WithGeneratedColumn() throws Exception {
    String tableName = "public.Users";
    String cleanTableName = "Users";
    Struct struct =
        Struct.newBuilder()
            .set("id")
            .to(1L)
            .set("name")
            .to("Alice")
            .set("gen_name")
            .to("Alice_gen")
            .set(GCSSpannerDVConstants.TABLE_NAME_COLUMN)
            .to(tableName)
            .build();

    Table mockTable = mock(Table.class);

    when(mockTable.columns()).thenReturn(com.google.common.collect.ImmutableList.of());
    when(mockDdl.table(cleanTableName)).thenReturn(mockTable);

    when(mockSchemaMapper.isGeneratedColumn("", tableName, "id")).thenReturn(false);
    when(mockSchemaMapper.isGeneratedColumn("", tableName, "name")).thenReturn(false);
    when(mockSchemaMapper.isGeneratedColumn("", tableName, "gen_name")).thenReturn(true);

    // Mock primary keys
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    ComparisonRecord record = mapper.mapFrom(struct);

    assertNotNull(record);
    assertEquals(cleanTableName, record.getTableName());
    assertEquals("public", record.getSchemaName());
    assertEquals(1, record.getPrimaryKeyColumns().size());
    assertEquals("id", record.getPrimaryKeyColumns().get(0).getColName());
    assertEquals("1", record.getPrimaryKeyColumns().get(0).getColValue());
    assertNull(record.getShardId());

    // Verify that the filtering logic did execute and checked if gen_name is a generated column
    verify(mockSchemaMapper).isGeneratedColumn("", tableName, "gen_name");

    // To verify that 'gen_name' was indeed excluded from 'values',
    // we can assert that its hash is exactly the same as a struct that never had it.
    Struct structWithoutGenName =
        Struct.newBuilder()
            .set("id")
            .to(1L)
            .set("name")
            .to("Alice")
            .set(GCSSpannerDVConstants.TABLE_NAME_COLUMN)
            .to(tableName)
            .build();

    ComparisonRecord recordWithoutGenName = mapper.mapFrom(structWithoutGenName);
    assertEquals(
        "Hash should exactly match the struct without 'gen_name', proving it was omitted from 'values'",
        recordWithoutGenName.getHash(),
        record.getHash());
  }

  @Test
  public void testMapFromAvroRecord() throws Exception {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(
        Arrays.asList(
            new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null),
            new Schema.Field("name", Schema.create(Schema.Type.STRING), null, null)));

    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord payload = new GenericData.Record(payloadSchema);
    payload.put("id", 1L);
    payload.put("name", "Alice");

    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "public.Users");
    avroRecord.put("shardId", "shard1");
    avroRecord.put("payload", payload);

    String cleanTableName = "Users";
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("public.Users");
    when(mockSchemaMapper.getSpannerColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2)); // Identity column mapping

    when(mockSchemaMapper.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(Arrays.asList("id", "name"));
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(Type.int64());
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("name")))
        .thenReturn(Type.string());
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);

    Table mockTable = mock(Table.class);

    when(mockTable.columns()).thenReturn(com.google.common.collect.ImmutableList.of());
    when(mockDdl.table(cleanTableName)).thenReturn(mockTable);
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(false);
    when(mockResponse.getResponseRow()).thenReturn(Collections.emptyMap());
    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);

    ComparisonRecord record = mapper.mapFrom(avroRecord);

    assertNotNull(record);
    assertEquals(cleanTableName, record.getTableName());
    assertEquals("public", record.getSchemaName());
    assertEquals("shard1", record.getShardId());
    assertNotNull(record.getHash());
  }

  @Test
  public void testMapFromAvroRecord_uppercaseUuidStringMatchesSpannerUuid() throws Exception {
    // SQL Server returns uniqueidentifier values as uppercase strings, while Spanner returns UUID
    // values. Both must hash the same.
    String uuid = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
    mockUuidTable(Type.uuid());

    assertEquals(
        spannerUuidRecord(Value.uuid(UUID.fromString(uuid))).getHash(),
        mapper.mapFrom(createUuidAvroRecord(uuid)).getHash());
  }

  @Test
  public void testMapFromAvroRecord_uppercasePgUuidStringMatchesSpannerUuid() throws Exception {
    String uuid = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
    mockUuidTable(Type.pgUuid());

    assertEquals(
        spannerUuidRecord(Value.uuid(UUID.fromString(uuid))).getHash(),
        mapper.mapFrom(createUuidAvroRecord(uuid)).getHash());
  }

  @Test
  public void testMapFromAvroRecord_nullUuidMatchesSpannerNullUuid() throws Exception {
    mockUuidTable(Type.uuid());

    assertEquals(
        spannerUuidRecord(Value.uuid(null)).getHash(),
        mapper.mapFrom(createUuidAvroRecord(null)).getHash());
  }

  @Test
  public void testMapFromAvroRecord_uuidStringInStringColumnIsNotNormalized() throws Exception {
    // A uniqueidentifier mapped to a Spanner STRING column keeps its original case.
    String uuid = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
    mockUuidTable(Type.string());

    ComparisonRecord sourceRecord = mapper.mapFrom(createUuidAvroRecord(uuid));

    assertEquals(spannerUuidRecord(Value.string(uuid)).getHash(), sourceRecord.getHash());
    assertNotEquals(
        spannerUuidRecord(Value.string(uuid.toLowerCase())).getHash(), sourceRecord.getHash());
  }

  @Test
  public void testMapFromAvroRecord_invalidCanonicalLengthUuidStringIsReportedAsMismatch()
      throws Exception {
    mockUuidTable(Type.uuid());

    assertNotEquals(
        spannerUuidRecord(Value.uuid(UUID.fromString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")))
            .getHash(),
        mapper.mapFrom(createUuidAvroRecord("ZZZZZZZZ-ZZZZ-ZZZZ-ZZZZ-ZZZZZZZZZZZZ")).getHash());
  }

  @Test
  public void testMapFromAvroRecord_nonCanonicalUuidStringsAreReportedAsMismatch()
      throws Exception {
    // UUID.fromString parses all of these as 00000001-0002-0003-0004-000000000005.
    mockUuidTable(Type.uuid());
    String spannerHash =
        spannerUuidRecord(Value.uuid(UUID.fromString("00000001-0002-0003-0004-000000000005")))
            .getHash();

    for (String nonCanonical :
        Arrays.asList(
            "1-2-3-4-5",
            "1000000001-2-3-4-0000000000000000005",
            "00000001-00010002-3-4-00000000000005",
            "+0000001-0002-0003-0004-000000000005")) {
      assertNotEquals(
          nonCanonical, spannerHash, mapper.mapFrom(createUuidAvroRecord(nonCanonical)).getHash());
    }
  }

  @Test
  public void testMapFromAvroRecord_lowercaseUuidStringHashIsUnchanged() throws Exception {
    // Sources that already send lowercase canonical UUIDs must keep the same hash as when the value
    // was hashed as a plain string.
    String uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    mockUuidTable(Type.uuid());
    String uuidColumnHash = mapper.mapFrom(createUuidAvroRecord(uuid)).getHash();

    ComparisonRecordMapper stringColumnMapper =
        new ComparisonRecordMapper(mockSchemaMapper, mockTransformer, mockDdl);
    mockUuidTable(Type.string());

    assertEquals(stringColumnMapper.mapFrom(createUuidAvroRecord(uuid)).getHash(), uuidColumnHash);
  }

  @Test
  public void testMapFromAvroRecord_uppercaseUuidPrimaryKeyMatchesSpannerUuid() throws Exception {
    String uuid = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";
    mockUuidTable(Type.uuid());
    Table table = mockDdl.table("Users");
    IndexColumn pkCol = IndexColumn.create("uid", IndexColumn.Order.ASC);
    when(table.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    ComparisonRecord sourceRecord = mapper.mapFrom(createUuidAvroRecord(uuid));
    ComparisonRecord spannerRecord = spannerUuidRecord(Value.uuid(UUID.fromString(uuid)));

    assertEquals(
        spannerRecord.getPrimaryKeyColumns().get(0).getColValue(),
        sourceRecord.getPrimaryKeyColumns().get(0).getColValue());
    assertEquals(
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        sourceRecord.getPrimaryKeyColumns().get(0).getColValue());
    assertEquals(spannerRecord.getHash(), sourceRecord.getHash());
  }

  private ComparisonRecord spannerUuidRecord(Value uid) {
    return mapper.mapFrom(
        Struct.newBuilder()
            .set("id")
            .to(1L)
            .set("uid")
            .to(uid)
            .set(GCSSpannerDVConstants.TABLE_NAME_COLUMN)
            .to("Users")
            .build());
  }

  private GenericRecord createUuidAvroRecord(String uuid) {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(
        Arrays.asList(
            new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null),
            new Schema.Field(
                "uid",
                Schema.createUnion(
                    Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
                null,
                null)));
    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord payload = new GenericData.Record(payloadSchema);
    payload.put("id", 1L);
    payload.put("uid", uuid);
    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "Users");
    avroRecord.put("shardId", "");
    avroRecord.put("payload", payload);
    return avroRecord;
  }

  /** Mocks a {@code Users(id INT64, uid <uidType>)} table, with the source column {@code uid}. */
  private void mockUuidTable(Type uidType) throws Exception {
    boolean postgres = uidType.getCode() == Type.Code.PG_UUID;
    Type idType = postgres ? Type.pgInt8() : Type.int64();
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("Users");
    when(mockSchemaMapper.getSpannerColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(mockSchemaMapper.getDialect())
        .thenReturn(postgres ? Dialect.POSTGRESQL : Dialect.GOOGLE_STANDARD_SQL);
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(Arrays.asList("id", "uid"));
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(idType);
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("uid")))
        .thenReturn(uidType);
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);

    Column idColumn = mock(Column.class);
    when(idColumn.name()).thenReturn("id");
    when(idColumn.type()).thenReturn(idType);
    Column uidColumn = mock(Column.class);
    when(uidColumn.name()).thenReturn("uid");
    when(uidColumn.type()).thenReturn(uidType);
    Table mockTable = mock(Table.class);
    when(mockTable.columns())
        .thenReturn(com.google.common.collect.ImmutableList.of(idColumn, uidColumn));
    when(mockDdl.table("Users")).thenReturn(mockTable);
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(false);
    when(mockResponse.getResponseRow()).thenReturn(Collections.emptyMap());
    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);
  }

  @Test
  public void testMapFromAvroRecord_FilteredEvent() throws Exception {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(Collections.emptyList());
    GenericRecord payload = new GenericData.Record(payloadSchema);

    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "Users");
    avroRecord.put("shardId", "shard1");
    avroRecord.put("payload", payload);

    // Mock transformer to filter the event
    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(true);
    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);

    ComparisonRecord record = mapper.mapFrom(avroRecord);
    org.junit.Assert.assertNull(record);
  }

  @Test(expected = RuntimeException.class)
  public void testMapFromAvroRecord_TableNotFound() throws Exception {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(Collections.emptyList());
    GenericRecord payload = new GenericData.Record(payloadSchema);

    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "Users");
    avroRecord.put("shardId", "shard1");
    avroRecord.put("payload", payload);

    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("Users");
    when(mockDdl.table("Users")).thenReturn(null); // Table not found

    // Transformer returns valid response but table check fails later
    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(false);
    when(mockResponse.getResponseRow()).thenReturn(Collections.emptyMap());
    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);

    mapper.mapFrom(avroRecord);
  }

  @Test(expected = RuntimeException.class)
  public void testMapFromAvroRecord_MappingException() {
    // Just throw empty mocks to cause NPE/Exception inside mapFrom
    mapper.mapFrom((GenericRecord) null);
  }

  @Test(expected = RuntimeException.class)
  public void testMapFromSpannerStruct_TableNotFound() {
    Struct struct =
        Struct.newBuilder().set(GCSSpannerDVConstants.TABLE_NAME_COLUMN).to("UnknownTable").build();

    when(mockDdl.table("UnknownTable")).thenReturn(null);
    mapper.mapFrom(struct);
  }

  @Test
  public void testMapFromAvroRecord_NullShardId() throws Exception {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(
        Arrays.asList(
            new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null),
            new Schema.Field("name", Schema.create(Schema.Type.STRING), null, null)));

    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord payload = new GenericData.Record(payloadSchema);
    payload.put("id", 1L);
    payload.put("name", "Alice");

    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "Users");
    avroRecord.put("shardId", null); // Check null shardId
    avroRecord.put("payload", payload);

    String tableName = "Users";
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn(tableName);
    when(mockSchemaMapper.getSpannerColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(Arrays.asList("id", "name"));
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(Type.int64());
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("name")))
        .thenReturn(Type.string());

    Table mockTable = mock(Table.class);

    when(mockTable.columns()).thenReturn(com.google.common.collect.ImmutableList.of());
    when(mockDdl.table(tableName)).thenReturn(mockTable);
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    when(mockSchemaMapper.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));

    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(false);
    when(mockResponse.getResponseRow()).thenReturn(Collections.emptyMap());
    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);

    ComparisonRecord record = mapper.mapFrom(avroRecord);
    assertNotNull(record);
  }

  @Test
  public void testMapFromAvroRecord_WithCustomTransformation() throws Exception {
    Schema payloadSchema = Schema.createRecord("Payload", null, "ns", false);
    payloadSchema.setFields(
        Arrays.asList(
            new Schema.Field("id", Schema.create(Schema.Type.LONG), null, null),
            new Schema.Field("name", Schema.create(Schema.Type.STRING), null, null)));

    Schema avroSchema = Schema.createRecord("SourceRow", null, "ns", false);
    avroSchema.setFields(
        Arrays.asList(
            new Schema.Field("tableName", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("shardId", Schema.create(Schema.Type.STRING), null, null),
            new Schema.Field("payload", payloadSchema, null, null)));

    GenericRecord payload = new GenericData.Record(payloadSchema);
    payload.put("id", 1L);
    payload.put("name", "Alice");

    GenericRecord avroRecord = new GenericData.Record(avroSchema);
    avroRecord.put("tableName", "public.Users");
    avroRecord.put("shardId", "shard1");
    avroRecord.put("payload", payload);

    String cleanTableName = "Users";
    when(mockSchemaMapper.getSpannerTableName(anyString(), anyString())).thenReturn("public.Users");
    when(mockSchemaMapper.getSpannerColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));

    when(mockSchemaMapper.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
    when(mockSchemaMapper.getSpannerColumns(anyString(), anyString()))
        .thenReturn(Arrays.asList("id", "name"));
    when(mockSchemaMapper.getSourceColumnName(anyString(), anyString(), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("id")))
        .thenReturn(Type.int64());
    when(mockSchemaMapper.getSpannerColumnType(
            anyString(), anyString(), org.mockito.ArgumentMatchers.eq("name")))
        .thenReturn(Type.string());
    when(mockSchemaMapper.colExistsAtSource(anyString(), anyString(), anyString()))
        .thenReturn(true);

    Table mockTable = mock(Table.class);

    when(mockTable.columns()).thenReturn(com.google.common.collect.ImmutableList.of());
    when(mockDdl.table(cleanTableName)).thenReturn(mockTable);
    IndexColumn pkCol = IndexColumn.create("id", IndexColumn.Order.ASC);
    when(mockTable.primaryKeys()).thenReturn(com.google.common.collect.ImmutableList.of(pkCol));

    MigrationTransformationResponse mockResponse = mock(MigrationTransformationResponse.class);
    when(mockResponse.isEventFiltered()).thenReturn(false);

    // Custom transformation modifies 'id' from 1L to 2L and keeps 'name' unmodified as 'Alice'
    java.util.Map<String, Object> responseRow = new java.util.HashMap<>();
    responseRow.put("id", 2L);
    responseRow.put("name", "Alice");
    when(mockResponse.getResponseRow()).thenReturn(responseRow);

    when(mockTransformer.toSpannerRow(org.mockito.ArgumentMatchers.any())).thenReturn(mockResponse);

    ComparisonRecord record = mapper.mapFrom(avroRecord);

    assertNotNull(record);
    assertEquals(cleanTableName, record.getTableName());
    assertEquals("public", record.getSchemaName());

    // Verify that the primary key value is indeed modified by the transformer (from 1 to 2)
    assertEquals(1, record.getPrimaryKeyColumns().size());
    assertEquals("id", record.getPrimaryKeyColumns().get(0).getColName());
    assertEquals("2", record.getPrimaryKeyColumns().get(0).getColValue());
  }
}
