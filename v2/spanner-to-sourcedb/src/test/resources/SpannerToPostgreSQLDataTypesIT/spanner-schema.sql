CREATE TABLE bool_table (id INT64, bool_col BOOL) PRIMARY KEY(id);
CREATE TABLE int64_table (id INT64, int64_col INT64) PRIMARY KEY(id);
CREATE TABLE float64_table (id INT64, float64_col FLOAT64) PRIMARY KEY(id);
CREATE TABLE real_table (id INT64, real_col FLOAT32) PRIMARY KEY(id);
CREATE TABLE string_table (id INT64, string_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE bytes_table (id INT64, bytes_col BYTES(MAX)) PRIMARY KEY(id);
CREATE TABLE bytes_to_text_table (id INT64, bytes_to_text_col BYTES(MAX)) PRIMARY KEY(id);
CREATE TABLE date_table (id INT64, date_col DATE) PRIMARY KEY(id);
CREATE TABLE time_table (id INT64, time_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE numeric_table (id INT64, numeric_col NUMERIC) PRIMARY KEY(id);
CREATE TABLE timestamp_table (id INT64, timestamp_col TIMESTAMP) PRIMARY KEY(id);
CREATE TABLE timestamp_ntz_table (id INT64, timestamp_ntz_col TIMESTAMP) PRIMARY KEY(id);
CREATE TABLE json_table (id INT64, json_col JSON) PRIMARY KEY(id);
CREATE TABLE uuid_table (id INT64, uuid_col UUID) PRIMARY KEY(id);
CREATE TABLE enum_table (id INT64, enum_col STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_real_table (id FLOAT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_float64_table (id FLOAT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_numeric_table (id NUMERIC NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_uuid_table (id UUID NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_date_table (id DATE NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_timestamptz_table (id TIMESTAMP NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_bytea_table (id BYTES(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_bool_table (id BOOL NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_int_table (id INT64 NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_text_table (id STRING(MAX) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE pk_char_table (id STRING(10) NOT NULL, val STRING(MAX)) PRIMARY KEY(id);
CREATE TABLE gen_pk_table (first_name STRING(50), last_name STRING(50), full_name STRING(100) AS (CONCAT(first_name, '_gen')) STORED) PRIMARY KEY(full_name);

CREATE CHANGE STREAM allstream
  FOR ALL OPTIONS (
  value_capture_type = 'NEW_ROW',
  retention_period = '7d',
  allow_txn_exclusion = true
);
