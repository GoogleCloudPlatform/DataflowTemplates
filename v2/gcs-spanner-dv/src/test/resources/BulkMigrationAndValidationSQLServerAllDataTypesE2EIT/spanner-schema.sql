CREATE TABLE IF NOT EXISTS tinyint_table (
    id INT64 NOT NULL,
    col INT64
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS smallint_table (
    id INT64 NOT NULL,
    col INT64
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS int_table (
    id INT64 NOT NULL,
    col INT64
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS bigint_table (
    id INT64 NOT NULL,
    col INT64
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS bit_table (
    id INT64 NOT NULL,
    col BOOL
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS float_table (
    id INT64 NOT NULL,
    col FLOAT64
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS real_table (
    id INT64 NOT NULL,
    col FLOAT32
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS decimal_to_string_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS numeric_to_string_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS money_to_string_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS smallmoney_to_string_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS date_table (
    id INT64 NOT NULL,
    col DATE
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS time_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS datetime_table (
    id INT64 NOT NULL,
    col TIMESTAMP
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS datetime2_table (
    id INT64 NOT NULL,
    col TIMESTAMP
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS smalldatetime_table (
    id INT64 NOT NULL,
    col TIMESTAMP
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS datetimeoffset_table (
    id INT64 NOT NULL,
    col TIMESTAMP
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS char_table (
    id INT64 NOT NULL,
    col STRING(10)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS varchar_table (
    id INT64 NOT NULL,
    col STRING(255)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS varchar_max_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS text_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS nchar_table (
    id INT64 NOT NULL,
    col STRING(10)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS nvarchar_table (
    id INT64 NOT NULL,
    col STRING(255)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS nvarchar_max_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS ntext_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS binary_table (
    id INT64 NOT NULL,
    col BYTES(4)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS varbinary_table (
    id INT64 NOT NULL,
    col BYTES(255)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS varbinary_max_table (
    id INT64 NOT NULL,
    col BYTES(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS image_table (
    id INT64 NOT NULL,
    col BYTES(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS uniqueidentifier_table (
    id INT64 NOT NULL,
    col UUID
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS xml_table (
    id INT64 NOT NULL,
    col STRING(MAX)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS rowversion_table (
    id INT64 NOT NULL,
    col BYTES(8)
) PRIMARY KEY (id);

CREATE TABLE IF NOT EXISTS timestamp_table (
    id INT64 NOT NULL,
    col BYTES(8)
) PRIMARY KEY (id);
