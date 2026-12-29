CREATE TABLE IF NOT EXISTS large_heap_table (
  id INT64 NOT NULL,
  payload STRING(2000)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS partitioned_heap_table (
  id INT64 NOT NULL,
  part_tag STRING(32),
  payload STRING(2000)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS bigfile_heap_table (
  id INT64 NOT NULL,
  payload STRING(2000)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS varchar_pk_heap_table (
  id STRING(64) NOT NULL,
  payload STRING(2000)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS empty_deferred_table (
  id INT64 NOT NULL,
  val STRING(100)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS no_pk_heap_table (
  id INT64 NOT NULL,
  val STRING(100)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS iot_table (
  id INT64 NOT NULL,
  val STRING(100)
) PRIMARY KEY (id);
