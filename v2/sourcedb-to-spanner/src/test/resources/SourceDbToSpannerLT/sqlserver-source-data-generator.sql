-- Generates the static source dataset used by SQLServerSourceDbToSpannerManualLT.
--
-- Same shape as the PostgreSQL bulk LT: 10 tables (table1..table10), each with a BIGINT primary key
-- and 10 VARCHAR columns of ~100 characters (~1 KB per row).
--
-- Usage:
--   1. Create the database once: CREATE DATABASE lt_bulk_static;
--   2. Set @RowsPerTable below and run this file in that database. Batches are separated by GO,
--      e.g. sqlcmd -S <host> -U <user> -d lt_bulk_static -i sqlserver-source-data-generator.sql
--
-- Every table gets exactly @RowsPerTable rows (ids 1..@RowsPerTable). The script is resumable: it
-- continues from the current MAX(id) of each table, so it can be re-run after an interruption.
-- Full target: 10500000 rows per table (~100 GB in total). The LT expects @RowsPerTable rows per
-- table (system property sqlServerRowsPerTable, default 10500000).

SET NOCOUNT ON;
GO

DECLARE @RowsPerTable BIGINT = 10500000;
DECLARE @BatchSize BIGINT = 500000;
DECLARE @t INT = 1;
DECLARE @table NVARCHAR(16);
DECLARE @sql NVARCHAR(MAX);
DECLARE @start BIGINT;
DECLARE @cnt BIGINT;

WHILE @t <= 10
BEGIN
  SET @table = N'table' + CAST(@t AS NVARCHAR(2));

  SET @sql = N'IF OBJECT_ID(N''dbo.' + @table + N''', N''U'') IS NULL
    CREATE TABLE dbo.' + @table + N' (
      id BIGINT NOT NULL PRIMARY KEY,
      col1 VARCHAR(255), col2 VARCHAR(255), col3 VARCHAR(255), col4 VARCHAR(255),
      col5 VARCHAR(255), col6 VARCHAR(255), col7 VARCHAR(255), col8 VARCHAR(255),
      col9 VARCHAR(255), col10 VARCHAR(255));';
  EXEC sp_executesql @sql;

  SET @sql = N'SELECT @s = ISNULL(MAX(id), 0) + 1 FROM dbo.' + @table + N';';
  EXEC sp_executesql @sql, N'@s BIGINT OUTPUT', @s = @start OUTPUT;

  WHILE @start <= @RowsPerTable
  BEGIN
    SET @cnt = @RowsPerTable - @start + 1;
    IF @cnt > @BatchSize SET @cnt = @BatchSize;

    SET @sql = N'INSERT INTO dbo.' + @table + N' WITH (TABLOCK)
        (id, col1, col2, col3, col4, col5, col6, col7, col8, col9, col10)
      SELECT n,
        CONCAT(''c1-'', n, ''-'', REPLICATE(CHAR(97 + n % 26), 85)),
        CONCAT(''c2-'', n, ''-'', REPLICATE(CHAR(97 + (n + 1) % 26), 85)),
        CONCAT(''c3-'', n, ''-'', REPLICATE(CHAR(97 + (n + 2) % 26), 85)),
        CONCAT(''c4-'', n, ''-'', REPLICATE(CHAR(97 + (n + 3) % 26), 85)),
        CONCAT(''c5-'', n, ''-'', REPLICATE(CHAR(97 + (n + 4) % 26), 85)),
        CONCAT(''c6-'', n, ''-'', REPLICATE(CHAR(97 + (n + 5) % 26), 85)),
        CONCAT(''c7-'', n, ''-'', REPLICATE(CHAR(97 + (n + 6) % 26), 85)),
        CONCAT(''c8-'', n, ''-'', REPLICATE(CHAR(97 + (n + 7) % 26), 85)),
        CONCAT(''c9-'', n, ''-'', REPLICATE(CHAR(97 + (n + 8) % 26), 85)),
        CONCAT(''c10-'', n, ''-'', REPLICATE(CHAR(97 + (n + 9) % 26), 85))
      FROM (
        SELECT TOP (@c) @s - 1 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
        FROM sys.all_columns a CROSS JOIN sys.all_columns b CROSS JOIN sys.all_columns c) nums;';
    EXEC sp_executesql @sql, N'@s BIGINT, @c BIGINT', @s = @start, @c = @cnt;

    SET @start = @start + @cnt;
  END;

  SET @t = @t + 1;
END;
GO

SELECT 'table1' AS table_name, COUNT_BIG(*) AS row_count FROM dbo.table1
UNION ALL SELECT 'table2', COUNT_BIG(*) FROM dbo.table2
UNION ALL SELECT 'table3', COUNT_BIG(*) FROM dbo.table3
UNION ALL SELECT 'table4', COUNT_BIG(*) FROM dbo.table4
UNION ALL SELECT 'table5', COUNT_BIG(*) FROM dbo.table5
UNION ALL SELECT 'table6', COUNT_BIG(*) FROM dbo.table6
UNION ALL SELECT 'table7', COUNT_BIG(*) FROM dbo.table7
UNION ALL SELECT 'table8', COUNT_BIG(*) FROM dbo.table8
UNION ALL SELECT 'table9', COUNT_BIG(*) FROM dbo.table9
UNION ALL SELECT 'table10', COUNT_BIG(*) FROM dbo.table10;
GO
