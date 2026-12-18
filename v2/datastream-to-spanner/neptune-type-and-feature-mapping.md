# Amazon Neptune to Cloud Spanner: Type and Feature Mapping

This document defines the data type mapping matrix and feature mapping for migrating **Amazon Neptune (Property Graph)** CDC changes directly from **Amazon Neptune Streams (`PG_JSON`)** to **Cloud Spanner** (GoogleSQL and PostgreSQL dialects) in the `v2/datastream-to-spanner` template.

Reference documentation:
- [Amazon Neptune Property-Graph Data Model & Supported Data Types](https://docs.aws.amazon.com/neptune/latest/userguide/feature-overview-data-model.html)
- [Amazon Neptune openCypher Data Types](https://docs.aws.amazon.com/neptune/latest/userguide/access-graph-opencypher-bolt.html)
- [Amazon Neptune Streams Data Format (`PG_JSON`)](https://docs.aws.amazon.com/neptune/latest/userguide/streams-data-format.html)
- [Amazon Neptune Streams REST API](https://docs.aws.amazon.com/neptune/latest/userguide/streams-using-api.html)
- [Cloud Spanner Data Types (GoogleSQL)](https://cloud.google.com/spanner/docs/reference/standard-sql/data-types) & [Spanner PostgreSQL Data Types](https://cloud.google.com/spanner/docs/reference/postgresql/data-types)

---

## 1. Graph Model to Spanner Relational / Spanner Graph Mapping

Because Amazon Neptune is a property graph database and Google Cloud Datastream does not natively support Neptune, the template reads directly from the **Neptune Streams REST API (`GET /propertygraph/stream`)** and maps Property Graph entities to Spanner tables (compatible with both relational Spanner tables and **Spanner Graph** `CREATE PROPERTY GRAPH` node/edge tables):

| Neptune Concept | Neptune Streams `PG_JSON` `type` | Spanner Target | Primary Key / System Columns |
| --- | --- | --- | --- |
| **Vertex (Node) Label** | `vl` (`key: "label"`) | Table named `<Label>` (e.g., `Person`, `Company`, `Project`) | `neptune_id` (`STRING(MAX)` / `character varying`) populated from `data.id` |
| **Vertex Property** | `vp` (`key: <prop>`) | Column `<prop>` on the vertex label table | Stored on `<Label>` row keyed by `neptune_id` |
| **Edge (Relationship)** | `e` (`key: "label"`, `from`, `to`) | Table named `<EdgeLabel>` (e.g., `WORKS_AT`, `MANAGES`) | `neptune_id` (`STRING(MAX)`), `from_id` (`STRING(MAX)` from `data.from`), `to_id` (`STRING(MAX)` from `data.to`) |
| **Edge Property** | `ep` (`key: <prop>`) | Column `<prop>` on the edge label table | Stored on `<EdgeLabel>` row keyed by `neptune_id` |

> **Table/Column Name Overrides:** Standard `datastream-to-spanner` `sessionFilePath`, `tableOverrides`, `columnOverrides`, and `schemaOverridesFilePath` remain supported on top of these defaults. Extra Neptune properties that do not have a matching column in Spanner are safely ignored by `ChangeEventConvertor.verifySpannerSchema`.

---

## 2. Datatype Mapping Matrix

Amazon Neptune Property Graph supports the following primitive property types (reported in Neptune Streams `PG_JSON` under `data.value.dataType`), along with Gremlin multi-valued properties:

| Neptune Property Graph Type | Neptune Streams `dataType` | Spanner GoogleSQL Type | Spanner PostgreSQL Type | Conversion Notes & Edge Cases |
| --- | --- | --- | --- | --- |
| **Boolean** (`Bool`) | `Boolean` | `BOOL` | `boolean` | Native JSON boolean or `"true"`/`"false"` string. |
| **Byte** (8-bit signed int) | `Byte` | `INT64` | `bigint` | Widened losslessly to 64-bit integer. |
| **Short** (16-bit signed int) | `Short` | `INT64` | `bigint` | Widened losslessly to 64-bit integer. |
| **Integer** (32-bit signed int) | `Integer` | `INT64` | `bigint` | Widened losslessly to 64-bit integer. |
| **Long** (64-bit signed int) | `Long` | `INT64` | `bigint` | Direct 1:1 64-bit signed integer mapping. |
| **Float** (32-bit IEEE 754) | `Float` | `FLOAT32` (or `FLOAT64`) | `real` (or `double precision`) | Supports `NaN`, `Infinity`, `-Infinity` (serialized as string if non-finite). |
| **Double** (64-bit IEEE 754) | `Double` | `FLOAT64` | `double precision` | Supports `NaN`, `Infinity`, `-Infinity` (serialized as string if non-finite). |
| **DateTime / Date** | `Date` / `DateTime` | `TIMESTAMP` (or `DATE`) | `timestamptz` (or `date`) | Neptune Streams may emit ISO-8601 UTC strings (`2026-12-07T16:00:00Z`) or epoch milliseconds; normalized to ISO-8601 UTC (`DateTimeFormatter.ISO_INSTANT`). When target Spanner column is `DATE`, `ChangeEventTypeConvertor` extracts the UTC date component. |
| **String** (UTF-8) | `String` | `STRING(MAX)` | `character varying` / `text` | Direct UTF-8 string mapping. Also supports target `UUID` / `NUMERIC` / `JSON` columns if string values are valid representations. |
| **Multi-valued Property** (Gremlin `Cardinality.set` / `Cardinality.list`) | Multiple `vp` records with same `key` | `JSON` or `STRING(MAX)` | `jsonb` or `text` | Serialized as a JSON array string (e.g., `["a","b"]`). Native Spanner `ARRAY` columns are not yet supported in `ChangeEventTypeConvertor` (`b/422928714`). |
| **Null / Property Removal** | `op: "REMOVE"` on `vp`/`ep` without matching `ADD` | `NULL` | `NULL` | Emits JSON `null` for the removed property column on `UPDATE`. |

---

## 3. Feature Mapping Matrix

| Amazon Neptune Feature | Support Status | Implementation / Behavior in `datastream-to-spanner` |
| --- | --- | --- |
| **CDC Transport (Neptune Streams)** | **Supported** | Direct polling via `NeptuneStreamsIO` (`GET /propertygraph/stream`) instead of `DataStreamIO`. Supports `TRIM_HORIZON`, `LATEST`, `AT_SEQUENCE_NUMBER`, and `AFTER_SEQUENCE_NUMBER` iterators with Beam `CheckpointMark` persistence of `(commitNum, opNum)`. |
| **IAM Database Authentication (SigV4)** | **Supported** | Requests are signed using `AWS4-HMAC-SHA256` (`service=neptune-db`) over HTTPS/TLS. Supports credentials via `sourceConfigURL` (`NeptuneConnectionConfig` / Secret Manager) or standard AWS environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`). |
| **Private VPC Connectivity / Proxy** | **Supported** | Direct VPC access on Dataflow workers, plus optional SOCKS5 proxy (`--neptuneSocksProxyHost` / `--neptuneSocksProxyPort`) for tunneled connectivity while preserving full TLS certificate verification and SigV4 `Host` headers. |
| **Atomic Commit Aggregation** | **Supported** | Neptune Streams emits fine-grained per-property/per-label records (`vl`, `vp`, `e`, `ep`) grouped by `eventId.commitNum` and delimited by `isLastOp: true`. `NeptuneStreamEventAggregator` buffers until `isLastOp: true` and aggregates operations per entity into unified `INSERT`, `UPDATE`, or `DELETE` change events. |
| **Vertex & Edge `INSERT`** | **Supported** | `vl` (`ADD`) + `vp` (`ADD`) → `INSERT` on vertex label table; `e` (`ADD`) + `ep` (`ADD`) → `INSERT` on edge label table. Within a commit, vertex inserts are emitted before edge inserts to minimize foreign-key retries. |
| **Partial Property `UPDATE`** | **Supported** | Neptune emits only modified `vp`/`ep` records (`REMOVE` old + `ADD` new) without repeating the vertex/edge label. `NeptuneStreamEventAggregator` resolves labels via an in-memory cache with automatic fallback lookup against Neptune REST (`POST /openCypher` with parameterized `$elemId`), hydrating missing context cleanly. |
| **Property Removal (`REMOVE vp`/`ep`)** | **Supported** | Removing a property without deleting the element emits an `UPDATE` with the removed column set to `NULL`. |
| **Vertex & Edge `DELETE`** | **Supported** | `vl` (`REMOVE`) or `e` (`REMOVE`) emits a `DELETE` event keyed by `neptune_id`. Within a commit, edge deletes are emitted before vertex deletes to satisfy foreign-key constraints. |
| **Multi-label Vertices** | **Supported** | Vertices with multiple labels (`vl` records) emit one change event per label table; unmapped labels are safely routed to the `skip/` directory via `DroppedTableException`. |
| **Event Ordering & Shadow Tables** | **Supported** | Shadow tables store `(timestamp INT64/bigint, commit_num INT64/bigint, op_num INT64/bigint)` per primary key. `NeptuneChangeEventSequence` orders strictly by `commit_num`, then `op_num`, then `timestamp` for both GoogleSQL and PostgreSQL dialects. |
| **Dead Letter Queue (DLQ) & Retries** | **Supported** | Reuses `DeadLetterQueueManager` (`retry/`, `severe/`, `skip/`) and `SpannerTransactionWriter` transient error classification. |
| **Schema / Table / Column Overrides & Custom Transforms** | **Supported** | Reuses `ChangeEventTransformerDoFn` (session file, table/column overrides, custom transformation JAR). |
| **RDF / SPARQL Streams (`/sparql/stream`)** | **Not Supported** | Out of scope; only Property Graph (`PG_JSON` via `/propertygraph/stream`) is supported. |
| **Neptune Analytics (`neptune-graph`)** | **Not Supported** | Out of scope; targets Amazon Neptune Database clusters. |
| **Spanner `ARRAY` Column Targets** | **Not Supported** | `ChangeEventTypeConvertor` skips `ARRAY` columns (`b/422928714`); map multi-valued Neptune properties to `JSON` / `STRING(MAX)` (or `jsonb` / `text`). |
| **DDL Propagation** | **Not Supported** | Target Spanner tables (and optional `CREATE PROPERTY GRAPH` definition) must be created prior to running the pipeline. |
