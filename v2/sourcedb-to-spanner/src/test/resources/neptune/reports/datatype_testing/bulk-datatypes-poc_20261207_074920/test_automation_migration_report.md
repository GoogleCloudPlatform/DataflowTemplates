# Neptune SourceDB-to-Spanner POC Integration Test Report

## 1. Test Suite Details

- **Scenario ID**: `bulk-datatypes-poc` (scoped single-graph POC derived from `bulk-datatypes` in `v2/sourcedb-to-spanner/src/test/manifest.yaml`)
- **Target Source Dialect**: `NEPTUNE` (Amazon Neptune Property Graph simulated via embedded Apache TinkerPop `GremlinServer` 3.7.3 + `TinkerGraph` over GraphBinary v1 WebSocket)
- **Target Spanner Dialect**: `GOOGLE_STANDARD_SQL` (Enterprise Edition instance `dhwanilpatel-neptune` with `CREATE PROPERTY GRAPH SocialGraph`)
- **Test Class**: `com.google.cloud.teleport.v2.templates.neptune.NeptuneDataTypesIT`
- **Summary**: End-to-end DirectRunner integration test validating a multi-label Property Graph (`Person` and `Organization` vertices + FK-constrained `KNOWS` and `WORKS_AT` directed edges) migrated through the full `SourceDbToSpanner` template into Cloud Spanner GoogleSQL. Covers 21 representative Neptune Property Graph types (including alternative `Int -> STRING` mapping, multi-valued `ARRAY<T>` properties, `ARRAY<FLOAT32>(vector_length=>3)` vector embeddings, `UUID`, `NUMERIC`, `BYTES` Base64 & Hex, `DATE`/`TIMESTAMP`, `NULL`/absent properties, schemaless JSON overflow `properties`), 4-way ID-range partitioning (`numPartitions=4`), cursor pagination (`fetchSize=2`), Level 0 -> Level 1 foreign-key migration ordering, zero DLQ verification, and a live 2-hop Spanner Graph GQL traversal (`GRAPH SocialGraph MATCH ...`).

## 2. Execution Result & Final Command

- **Final Status**: `SUCCESS` (`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`, Time elapsed: `102.0 s`, zero DLQ files, clean teardown of Spanner DB, GremlinServer, and GCS artifacts)
- **Final Maven Command** (executed on remote VM `dhwanilpatel-test` via `REMOTE_EXEC_TEMPLATE`):

```bash
cd /home/dhwanilpatel_google_com/MyStorage/Neptune/DataflowTemplates && rm -f live_logs && mvn verify -f pom.xml -U -PtemplatesIntegrationTests,splunkDeps -pl v2/sourcedb-to-spanner -am -Dtest=NeptuneDataTypesIT -e -DdirectRunnerTest -Dmdep.analyze.skip -Dcheckstyle.skip -Dspotless.check.skip=true -Djib.skip -DskipShade -DartifactBucket="dhwanilpatel-test" -DstageBucket="dhwanilpatel-test" -Dproject="span-cloud-migrations-testing" -Dregion=us-central1 -DspannerInstanceId="dhwanilpatel-neptune" -Dsurefire.useFile=false -DitParallelismType=none -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false -DhostIp=10.128.0.48 -DprivateConnectivity=datastream-connect-2 -DcloudProxyHost=10.128.0.48 -DcloudProxyPassword="TestPassword123" -DcloudProxyUsername="system" > live_logs 2>&1
```

## 3. Source Code Bugs & Fixes

- No production bugs were encountered during this POC run. All existing Neptune production classes (`NeptuneSrcToSpSourceConnector`, `NeptuneIoWrapper`, `NeptuneTableReaderTransform`, `NeptuneRowMapper`, `NeptuneSchemaDiscovery`, `NeptuneMappingsProvider`, `NeptuneConnectionConfig`, `SourceConfigParser`, `Column`, `AvroToValueMapper`) worked out of the box with both Spanner base tables and `CREATE PROPERTY GRAPH`.
- **Test infrastructure changes added**:
  - Created `v2/sourcedb-to-spanner/src/test/java/com/google/cloud/teleport/v2/templates/neptune/NeptuneResourceManager.java` (embedded TinkerPop Gremlin Server + optional static Neptune endpoint support).
  - Updated `v2/sourcedb-to-spanner/src/test/java/com/google/cloud/teleport/v2/templates/SourceDbToSpannerITBase.java` (`setUpNeptuneResourceManager()`, `getNeptuneParameters(...)`, and `sqlDialectFrom(...)`).
  - Created `v2/sourcedb-to-spanner/src/test/resources/neptune/NeptuneDataTypesIT/neptune-GOOGLE_STANDARD_SQL-spanner-schema.sql`.
  - Created `v2/sourcedb-to-spanner/src/test/java/com/google/cloud/teleport/v2/templates/neptune/NeptuneDataTypesIT.java`.

## 4. Self-Healing & Retry History

| Retry # | Issue/Exception Encountered | Fix Applied |
| :--- | :--- | :--- |
| 1 | `SpannerException: FAILED_PRECONDITION: Feature GRAPH is not available to Instance projects/span-cloud-migrations-testing/instances/dhwanilpatel-test, in Edition STANDARD. The minimum required Edition for this feature is ENTERPRISE.` | User provisioned an Enterprise Edition Spanner instance (`dhwanilpatel-neptune`); re-ran Maven with `-DspannerInstanceId="dhwanilpatel-neptune"`, which passed completely on first execution. |

## 5. Exhaustive Type Testing Matrix (POC Scope)

| Type Category | Source Type | Spanner Type | Edge Cases Tested | Pass/Fail |
| :--- | :--- | :--- | :--- | :--- |
| Numeric Types | `Byte` | `INT64` | `-128`, `0`, `127`, `NULL` (absent) | Pass |
| Numeric Types | `Short` | `INT64` | `-32768`, `0`, `32767`, `NULL` | Pass |
| Numeric Types | `Int` | `INT64` | `-2147483648`, `0`, `2147483647`, `NULL` | Pass |
| Numeric Types | `Int` (Alternative) | `STRING(MAX)` | `1998`, `2020` -> `"1998"`, `"2020"` | Pass |
| Numeric Types | `Long` | `INT64` | `-9223372036854775808`, `0`, `2020`, `2023`, `9223372036854775807`, `NULL` | Pass |
| Numeric Types | `UnsignedLong` / `BigDecimal` | `NUMERIC` | `0`, `1234567890.123456789`, `18446744073709551615`, `NULL` | Pass |
| Numeric Types | `Float` | `FLOAT32` | `-3.4028235e38`, `0.0`, `3.4028235e38`, `NULL` | Pass |
| Numeric Types | `Double` | `FLOAT64` | `-1.7976931348623157e308`, `0.0`, `0.6`, `0.95`, `1.7976931348623157e308`, `NULL` | Pass |
| Boolean Types | `Bool` | `BOOL` | `true`, `false` | Pass |
| Character/String Types | `String` | `STRING(MAX)` | `""`, `"Carol"`, `"Alice 🚀"`, `"Bob 日本語"`, `"Staff Engineer"` | Pass |
| Binary/LOB Types | `ByteBuffer` / `Bytes` | `BYTES(MAX)` | Base64 `"SGVsbG8gTmVwdHVuZQ=="` (`"Hello Neptune"`), Hex `"0xdeadbeef"`, `NULL` | Pass |
| Temporal Types | `LocalDate` | `DATE` | `"0001-01-01"`, `"2021-03-15"`, `"2024-02-29"`, `"9999-12-31"`, `NULL` | Pass |
| Temporal Types | `Date` / `DateTime` | `TIMESTAMP` | `"1970-01-01T00:00:00Z"`, `"1998-09-04T00:00:00Z"`, `"2020-05-01T10:30:00Z"`, `"2026-12-07T04:28:08.123Z"`, `NULL` | Pass |
| Temporal Types | `Duration` | `STRING(MAX)` | `"PT0S"`, `"P1Y2M3DT4H5M6.789S"`, `NULL` | Pass |
| Geometric/Spatial Types | `Point` / WKT | `STRING(MAX)` | `"POINT(-122.4194 37.7749)"`, `""`, `NULL` | Pass |
| Array/Collection Types | `String[]` (`Cardinality.set`) | `ARRAY<STRING(MAX)>` | `["eng", "graph"]`, `["ml"]`, `NULL` | Pass |
| Array/Collection Types | `Long[]` (`Cardinality.list`) | `ARRAY<INT64>` | `[-100, 0, 9223372036854775807]`, `[42]`, `NULL` | Pass |
| Array/Collection Types | `Vector` | `ARRAY<FLOAT32>(vector_length=>3)` | `[0.25, -0.5, 1.0]`, `[0.0, 0.0, 0.0]`, `NULL` | Pass |
| Array/Collection Types | `Map` / `List` | `JSON` | `{"level":3,"tier":"gold"}`, `[1,"two",true]`, `NULL` | Pass |
| UUID/Identifier Types | `UUID` | `UUID` | `00000000-0000-0000-0000-000000000000`, `123e4567-e89b-12d3-a456-426614174000`, `ffffffff-ffff-ffff-ffff-ffffffffffff`, `NULL` | Pass |
| UUID/Identifier Types | `~id` (PK) | `STRING(MAX) NOT NULL` | `"person-1".."person-4"`, `"org-1".."org-2"`, `"e-knows-1".."e-knows-2"`, `"e-works-1".."e-works-2"` | Pass |
| System/Internal Types | `~from` / `~to` (FKs) | `STRING(MAX) NOT NULL` + `FOREIGN KEY` | `person-1 -> person-2 -> org-1`, `person-2 -> person-3 -> org-2` | Pass |
| System/Internal Types | Schemaless Overflow (`VertexProperty`) | `JSON` (`properties`) | `{"department":"Core"}`, `{"extra_note":"advisor"}`, `{"hq":"Mountain View"}`, `{"context":"work"}`, `{"remote":true}`, `NULL` | Pass |
| System/Internal Types | `Vertex` / `Edge` / `Path` | `CREATE PROPERTY GRAPH SocialGraph` (GQL) | 2-hop GQL `MATCH (p:Person)-[k:KNOWS]->(f:Person)-[w:WORKS_AT]->(o:Organization)` | Pass |

## 6. Coverage vs. Initial Baseline

This POC intentionally validates a single realistic Property Graph end-to-end (per user scope) rather than exhausting all 108 rows (including RDF/SPARQL XSD literals) in `neptune_datatype_mapping_matrix.csv`.

| Source Type | Target Spanner Type | Covered? | Table Name | Verification | Values Tested | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `Byte` | `INT64` | Yes | `Person` | Pass | `-128, 0, 127, NULL` | Verified exact round-trip |
| `Short` | `INT64` | Yes | `Person` | Pass | `-32768, 0, 32767, NULL` | Verified exact round-trip |
| `Int` | `INT64` / `STRING` (alt) | Yes | `Person`, `Organization` | Pass | `-2147483648, 0, 2147483647, 1998, 2020, NULL` | Tested default `INT64` and alternative `STRING` |
| `Long` | `INT64` | Yes | `Person`, `KNOWS` | Pass | `-9223372036854775808, 0, 2020, 2023, 9223372036854775807, NULL` | Verified on both vertex and edge |
| `UnsignedLong` / `BigDecimal` | `NUMERIC` | Yes | `Person` | Pass | `0, 1234567890.123456789, 18446744073709551615, NULL` | Verified uint64 > INT64 max |
| `Float` | `FLOAT32` | Yes | `Person` | Pass | `-3.4028235e38, 0.0, 3.4028235e38, NULL` | Verified IEEE 754 float32 bounds |
| `Double` | `FLOAT64` | Yes | `Person`, `KNOWS` | Pass | `-1.7976931348623157e308, 0.0, 0.6, 0.95, 1.7976931348623157e308, NULL` | Verified on vertex and edge |
| `Bool` | `BOOL` | Yes | `Person`, `KNOWS` | Pass | `true, false` | Verified on vertex and edge |
| `String` | `STRING(MAX)` | Yes | `Person`, `Organization`, `WORKS_AT` | Pass | `"", "Carol", "Alice 🚀", "Bob 日本語", "Google", "Staff Engineer"` | Verified UTF-8 emoji/CJK and empty string |
| `ByteBuffer` | `BYTES(MAX)` | Yes | `Person` | Pass | Base64 `"SGVsbG8gTmVwdHVuZQ=="`, Hex `"0xdeadbeef"`, `NULL` | Exercised both Base64 and Hex decoders |
| `LocalDate` | `DATE` | Yes | `Person`, `WORKS_AT` | Pass | `0001-01-01, 2021-03-15, 2024-02-29, 9999-12-31, NULL` | Verified min/max/leap-year DATE |
| `Date` / `DateTime` | `TIMESTAMP` | Yes | `Person`, `Organization`, `KNOWS` | Pass | `1970-01-01T00:00:00Z, 1998-09-04T00:00:00Z, 2020-05-01T10:30:00Z, 2026-12-07T04:28:08.123Z, NULL` | Verified UTC millisecond instants |
| `Duration` | `STRING(MAX)` | Yes | `Person` | Pass | `"PT0S", "P1Y2M3DT4H5M6.789S", NULL` | Verified ISO-8601 duration string fallback |
| `Point` | `STRING(MAX)` | Yes | `Person` | Pass | `"POINT(-122.4194 37.7749)", "", NULL` | Verified WKT string fallback |
| `String[]` / `Set` | `ARRAY<STRING(MAX)>` | Yes | `Person` | Pass | `["eng", "graph"], ["ml"], NULL` | Verified Gremlin `Cardinality.set` |
| `Long[]` | `ARRAY<INT64>` | Yes | `Person` | Pass | `[-100, 0, 9223372036854775807], [42], NULL` | Verified Gremlin `Cardinality.list` |
| `Vector` | `ARRAY<FLOAT32>(vector_length=>3)` | Yes | `Person` | Pass | `[0.25, -0.5, 1.0], [0.0, 0.0, 0.0], NULL` | Verified fixed-length FP32 vector column |
| `Map` / `List` | `JSON` | Yes | `Person` | Pass | `{"level":3,"tier":"gold"}, [1,"two",true], NULL` | Verified JSON object and mixed JSON array |
| `UUID` | `UUID` | Yes | `Person` | Pass | `00000000-0000-0000-0000-000000000000, 123e4567-e89b-12d3-a456-426614174000, ffffffff-ffff-ffff-ffff-ffffffffffff, NULL` | Verified native Spanner GoogleSQL `UUID` |
| `~id` / `~from` / `~to` | `STRING(MAX)` PK & FK | Yes | `Person`, `Organization`, `KNOWS`, `WORKS_AT` | Pass | 6 vertices + 4 edges across 4 partitions, `fetchSize=2` | Verified Level 0 -> Level 1 FK ordering |
| `Vertex` / `Edge` / `Path` | Spanner Graph (`CREATE PROPERTY GRAPH`) | Yes | `SocialGraph` | Pass | 2-hop GQL `MATCH` returning `[[person-1, Alice 🚀, Bob 日本語, Google, 2020, Staff Engineer], [person-2, Bob 日本語, Carol, Acme Corp, 2023, Advisor]]` | Verified end-to-end Graph-to-Spanner-Graph traversal |
| `VertexProperty` (Overflow) | `JSON` (`properties`) | Yes | `Person`, `Organization`, `KNOWS`, `WORKS_AT` | Pass | `{"department":"Core"}`, `{"extra_note":"advisor"}`, `{"hq":"Mountain View"}`, `{"context":"work"}`, `{"remote":true}` | Verified schemaless property capture |
| `Null` (Absent property) | Nullable SQL `NULL` | Yes | `Person`, `Organization`, `KNOWS`, `WORKS_AT` | Pass | `person-3` sparse row, `e-knows-2`, `org-2`, `e-works-2` | Verified absent Gremlin properties map to SQL `NULL` |
| Remaining RDF/SPARQL XSD literals (`xsd:*`, `rdf:*`, `geo:wktLiteral`, `IRI`, `Blank Node`, `Named Graph`) & remaining array/PG variants | Various | Skipped (Out of POC scope) | N/A | N/A | N/A | Intentionally deferred from single-graph POC; full exhaustive matrix suite will cover these in follow-up |
