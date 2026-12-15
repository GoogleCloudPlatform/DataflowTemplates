CREATE TYPE mood_enum AS ENUM ('happy', 'sad');

CREATE TABLE bool_table (id bigint PRIMARY KEY, bool_col boolean);
CREATE TABLE smallint_table (id bigint PRIMARY KEY, smallint_col smallint);
CREATE TABLE integer_table (id bigint PRIMARY KEY, integer_col integer);
CREATE TABLE int64_table (id bigint PRIMARY KEY, int64_col bigint);
CREATE TABLE float64_table (id bigint PRIMARY KEY, float64_col double precision);
CREATE TABLE real_table (id bigint PRIMARY KEY, real_col real);
CREATE TABLE numeric_table (id bigint PRIMARY KEY, numeric_col numeric);
CREATE TABLE string_table (id bigint PRIMARY KEY, string_col text);
CREATE TABLE varchar_table (id bigint PRIMARY KEY, varchar_col character varying(50));
CREATE TABLE char_table (id bigint PRIMARY KEY, char_col character(10));
CREATE TABLE name_table (id bigint PRIMARY KEY, name_col name);
CREATE TABLE bytes_table (id bigint PRIMARY KEY, bytes_col bytea);
CREATE TABLE date_table (id bigint PRIMARY KEY, date_col date);
CREATE TABLE time_table (id bigint PRIMARY KEY, time_col time without time zone);
CREATE TABLE timetz_table (id bigint PRIMARY KEY, timetz_col time with time zone);
CREATE TABLE timestamp_table (id bigint PRIMARY KEY, timestamp_col timestamp with time zone);
CREATE TABLE timestamp_ntz_table (id bigint PRIMARY KEY, timestamp_ntz_col timestamp without time zone);
CREATE TABLE json_table (id bigint PRIMARY KEY, json_col jsonb);
CREATE TABLE plain_json_table (id bigint PRIMARY KEY, plain_json_col json);
CREATE TABLE uuid_table (id bigint PRIMARY KEY, uuid_col uuid);
CREATE TABLE enum_table (id bigint PRIMARY KEY, enum_col mood_enum);

CREATE TABLE bytes_to_text_table (id bigint PRIMARY KEY, bytes_to_text_col text);
CREATE TABLE string_to_bool_table (id bigint PRIMARY KEY, string_to_bool_col boolean);
CREATE TABLE string_to_numeric_table (id bigint PRIMARY KEY, string_to_numeric_col numeric);
CREATE TABLE string_to_uuid_table (id bigint PRIMARY KEY, string_to_uuid_col uuid);
CREATE TABLE string_to_array_table (id bigint PRIMARY KEY, string_to_array_col text[]);

CREATE TABLE pk_bool_table (id boolean PRIMARY KEY, val text);
CREATE TABLE pk_smallint_table (id smallint PRIMARY KEY, val text);
CREATE TABLE pk_int_table (id integer PRIMARY KEY, val text);
CREATE TABLE pk_double_precision_table (id double precision PRIMARY KEY, val text);
CREATE TABLE pk_real_table (id real PRIMARY KEY, val text);
CREATE TABLE pk_numeric_table (id numeric PRIMARY KEY, val text);
CREATE TABLE pk_text_table (id text PRIMARY KEY, val text);
CREATE TABLE pk_char_table (id character(10) PRIMARY KEY, val text);
CREATE TABLE pk_bytea_table (id bytea PRIMARY KEY, val text);
CREATE TABLE pk_bytes_to_text_table (id text PRIMARY KEY, val text);
CREATE TABLE pk_date_table (id date PRIMARY KEY, val text);
CREATE TABLE pk_time_table (id time without time zone PRIMARY KEY, val text);
CREATE TABLE pk_timestamptz_table (id timestamp with time zone PRIMARY KEY, val text);
CREATE TABLE pk_timestamp_ntz_table (id timestamp without time zone PRIMARY KEY, val text);
CREATE TABLE pk_jsonb_table (id jsonb PRIMARY KEY, val text);
CREATE TABLE pk_uuid_table (id uuid PRIMARY KEY, val text);
CREATE TABLE pk_enum_table (id mood_enum PRIMARY KEY, val text);

CREATE TABLE all_pk_table (id1 bigint, id2 text, PRIMARY KEY (id1, id2));
CREATE TABLE composite_pk_table (k1 integer, k2 uuid, val text, PRIMARY KEY (k1, k2));

CREATE TABLE gen_pk_table (
  first_name text,
  last_name text,
  val text,
  updated_at timestamp with time zone,
  full_name text GENERATED ALWAYS AS (
    COALESCE(first_name, 'empty') || '_' || COALESCE(last_name, 'null')
  ) STORED PRIMARY KEY
);

CREATE TABLE gen_composite_pk_table (
  tenant_id bigint,
  code text,
  val text,
  code_key text GENERATED ALWAYS AS (code || '_gen') STORED,
  PRIMARY KEY (tenant_id, code_key)
);

CREATE TABLE "Order" (id bigint PRIMARY KEY, "select" text);
