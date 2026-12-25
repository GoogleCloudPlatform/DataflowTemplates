CREATE TABLE bool_table (id INT64 NOT NULL, bool_col BOOL) PRIMARY KEY(id);
CREATE TABLE smallint_table (id INT64 NOT NULL, smallint_col INT64) PRIMARY KEY(id);
CREATE TABLE integer_table (id INT64 NOT NULL, integer_col INT64) PRIMARY KEY(id);
CREATE TABLE int64_table (id INT64 NOT NULL, int64_col INT64) PRIMARY KEY(id);
CREATE TABLE float64_table (id INT64 NOT NULL, float64_col FLOAT64) PRIMARY KEY(id);
CREATE TABLE real_table (id INT64 NOT NULL, real_col FLOAT32) PRIMARY KEY(id);
CREATE TABLE numeric_table (id INT64 NOT NULL, numeric_col NUMERIC) PRIMARY KEY(id);
CREATE TABLE string_table (id INT64 NOT NULL, string_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE varchar_table (id INT64 NOT NULL, varchar_col STRING(50)) PRIMARY KEY(id);
CREATE TABLE char_table (id INT64 NOT NULL, char_col STRING(10)) PRIMARY KEY(id);
CREATE TABLE name_table (id INT64 NOT NULL, name_col STRING(63)) PRIMARY KEY(id);
CREATE TABLE bytes_table (id INT64 NOT NULL, bytes_col BYTES(MAX)) PRIMARY KEY(id);
CREATE TABLE date_table (id INT64 NOT NULL, date_col DATE) PRIMARY KEY(id);
CREATE TABLE time_table (id INT64 NOT NULL, time_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE timetz_table (id INT64 NOT NULL, timetz_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE timestamp_table (id INT64 NOT NULL, timestamp_col TIMESTAMP) PRIMARY KEY(id);
CREATE TABLE timestamp_ntz_table (id INT64 NOT NULL, timestamp_ntz_col TIMESTAMP) PRIMARY KEY(id);
CREATE TABLE json_table (id INT64 NOT NULL, json_col JSON) PRIMARY KEY(id);
CREATE TABLE plain_json_table (id INT64 NOT NULL, plain_json_col JSON) PRIMARY KEY(id);
CREATE TABLE uuid_table (id INT64 NOT NULL, uuid_col UUID) PRIMARY KEY(id);
CREATE TABLE enum_table (id INT64 NOT NULL, enum_col STRING(MAX)) PRIMARY KEY(id);

CREATE TABLE bytes_to_text_table (id INT64 NOT NULL, bytes_to_text_col BYTES(MAX)) PRIMARY KEY(id);
CREATE TABLE string_to_bool_table (id INT64 NOT NULL, string_to_bool_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE string_to_numeric_table (id INT64 NOT NULL, string_to_numeric_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE string_to_uuid_table (id INT64 NOT NULL, string_to_uuid_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE string_to_array_table (id INT64 NOT NULL, string_to_array_col STRING(MAX)) PRIMARY KEY(id);

CREATE TABLE pk_bool_table (id BOOL NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_smallint_table (id INT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_int_table (id INT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_double_precision_table (id FLOAT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
-- Uses FLOAT64 instead of FLOAT32 because GoogleSQL Spanner disallows FLOAT32 key columns (and ChangeEventSpannerConvertor.changeEventToPrimaryKey lacks FLOAT32 support, b/179070999).
CREATE TABLE pk_real_table (id FLOAT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_numeric_table (id NUMERIC NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_text_table (id STRING(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_char_table (id STRING(10) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_bytea_table (id BYTES(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_bytes_to_text_table (id BYTES(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_date_table (id DATE NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_time_table (id STRING(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_timestamptz_table (id TIMESTAMP NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_timestamp_ntz_table (id TIMESTAMP NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
-- GoogleSQL Spanner disallows JSON primary keys, so STRING(MAX) maps to PostgreSQL jsonb.
CREATE TABLE pk_jsonb_table (id STRING(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_uuid_table (id UUID NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_enum_table (id STRING(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);

CREATE TABLE all_pk_table (id1 INT64 NOT NULL, id2 STRING(MAX) NOT NULL) PRIMARY KEY(id1, id2);
CREATE TABLE composite_pk_table (k1 INT64 NOT NULL, k2 UUID NOT NULL, val STRING(MAX)) PRIMARY KEY(k1, k2);

-- Generated PK columns stay nullable because SourceWriterFn.getShadowTableMutation passes the
-- primary DDL instead of shadowTableDdl, so shadow-table writes omit generated PK columns.
CREATE TABLE gen_pk_table (
  first_name STRING(50),
  last_name STRING(50),
  val STRING(50),
  updated_at TIMESTAMP,
  full_name STRING(120) AS (
    CONCAT(COALESCE(first_name, 'empty'), '_', COALESCE(last_name, 'null'))
  ) STORED
) PRIMARY KEY(full_name);

CREATE TABLE gen_composite_pk_table (
  tenant_id INT64 NOT NULL,
  code STRING(50),
  val STRING(50),
  code_key STRING(100) AS (CONCAT(code, '_gen')) STORED
) PRIMARY KEY(tenant_id, code_key);

CREATE TABLE `Order` (id INT64 NOT NULL, `select` STRING(MAX)) PRIMARY KEY(id);

CREATE CHANGE STREAM allstream
  FOR ALL OPTIONS (
  value_capture_type = 'NEW_ROW',
  retention_period = '7d',
  allow_txn_exclusion = true
);
