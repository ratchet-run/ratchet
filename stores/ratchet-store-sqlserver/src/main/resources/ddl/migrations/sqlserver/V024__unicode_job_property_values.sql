-- ratchet:single-statement
-- Stop writers during the column conversion and index rebuild.
DECLARE @table INT = OBJECT_ID(N'scheduler_job_properties');
DECLARE @value INT = COLUMNPROPERTY(@table, N'value', 'ColumnId');
IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = @table AND column_id = @value
           AND TYPE_NAME(system_type_id) = N'varchar')
BEGIN
    -- Statistics keys and filter predicates are separate dependencies. In SQL Server 2022 a
    -- filtered statistic's referencing_minor_id is its stats_id and referenced_minor_id is the
    -- column in its predicate. Resolve them before dropping anything.
    DECLARE @predicates TABLE (object_id INT, stats_id INT, column_id INT);
    IF EXISTS (SELECT 1 FROM sys.stats WHERE user_created = 1 AND has_filter = 1
               AND object_id = @table)
    BEGIN
        INSERT INTO @predicates
        SELECT d.referencing_id, d.referencing_minor_id, d.referenced_minor_id
        FROM sys.sql_expression_dependencies d
        WHERE d.referencing_class_desc = N'STATISTICS' AND d.referenced_id = d.referencing_id
          AND d.referenced_minor_id <> 0 AND d.referencing_id = @table;
        IF EXISTS (
            SELECT 1 FROM sys.stats s
            WHERE s.user_created = 1 AND s.has_filter = 1 AND s.object_id = @table
              AND NOT EXISTS (SELECT 1 FROM @predicates p WHERE p.object_id = s.object_id AND p.stats_id = s.stats_id))
            THROW 50024, 'Cannot inspect filtered statistic dependencies; grant migration user metadata access before retrying', 1;
    END;
    DECLARE @statistics TABLE (sequence INT IDENTITY, drop_sql NVARCHAR(MAX), create_sql NVARCHAR(MAX));
    INSERT INTO @statistics (drop_sql, create_sql)
    SELECT N'DROP STATISTICS ' + QUOTENAME(OBJECT_SCHEMA_NAME(s.object_id)) + N'.'
               + QUOTENAME(OBJECT_NAME(s.object_id)) + N'.' + QUOTENAME(s.name),
           N'CREATE STATISTICS ' + QUOTENAME(s.name) + N' ON '
               + QUOTENAME(OBJECT_SCHEMA_NAME(s.object_id)) + N'.'
               + QUOTENAME(OBJECT_NAME(s.object_id)) + N' ('
               + (SELECT STRING_AGG(CONVERT(NVARCHAR(MAX), QUOTENAME(c.name)), N', ')
                         WITHIN GROUP (ORDER BY sc.stats_column_id)
                  FROM sys.stats_columns sc JOIN sys.columns c
                    ON c.object_id = sc.object_id AND c.column_id = sc.column_id
                  WHERE sc.object_id = s.object_id AND sc.stats_id = s.stats_id)
               + N')' + CASE WHEN s.has_filter = 1 THEN N' WHERE ' + s.filter_definition ELSE N'' END
               + CASE WHEN s.has_persisted_sample = 1
                      THEN N' WITH SAMPLE ' + CONVERT(NVARCHAR(32), p.persisted_sample_percent)
                          + N' PERCENT, PERSIST_SAMPLE_PERCENT = ON'
                      ELSE N' WITH FULLSCAN' END
               + CASE WHEN s.no_recompute = 1 THEN N', NORECOMPUTE' ELSE N'' END
               + CASE WHEN s.is_incremental = 1 THEN N', INCREMENTAL = ON' ELSE N'' END
               + CASE WHEN s.auto_drop = 1 THEN N', AUTO_DROP = ON' ELSE N', AUTO_DROP = OFF' END
    FROM sys.stats s
    OUTER APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) p
    WHERE s.user_created = 1 AND s.object_id = @table AND (
        EXISTS (SELECT 1 FROM sys.stats_columns sc WHERE sc.object_id = @table
                AND sc.stats_id = s.stats_id AND sc.column_id = @value)
        OR EXISTS (SELECT 1 FROM @predicates fp WHERE fp.object_id = @table
                   AND fp.stats_id = s.stats_id AND fp.column_id = @value));
    IF EXISTS (SELECT 1 FROM @statistics WHERE drop_sql IS NULL OR create_sql IS NULL)
        THROW 50024, 'Cannot reconstruct a dependent statistic; verify metadata permissions before retrying', 1;
    DECLARE @sql NVARCHAR(MAX), @sequence INT;
    SET @sequence = 1;
    WHILE @sequence <= (SELECT COUNT(*) FROM @statistics)
    BEGIN
        SELECT @sql = drop_sql FROM @statistics WHERE sequence = @sequence;
        EXEC sys.sp_executesql @sql;
        SET @sequence += 1;
    END;

    DROP INDEX idx_property_kv ON scheduler_job_properties;
    ALTER TABLE scheduler_job_properties ALTER COLUMN value NVARCHAR(1024) COLLATE Latin1_General_100_BIN2 NULL;
    EXEC(N'ALTER TABLE scheduler_job_properties ADD value_prefix AS CONVERT(NVARCHAR(512), value)');
    EXEC(N'CREATE INDEX idx_property_kv ON scheduler_job_properties (value_prefix, property_key) INCLUDE (value)');

    SET @sequence = 1;
    WHILE @sequence <= (SELECT COUNT(*) FROM @statistics)
    BEGIN
        SELECT @sql = create_sql FROM @statistics WHERE sequence = @sequence;
        EXEC sys.sp_executesql @sql;
        SET @sequence += 1;
    END;
END;
-- A database may have been provisioned from the consolidated schema. Accept that shape only.
IF NOT EXISTS (
    SELECT 1
    FROM sys.columns v
    JOIN sys.computed_columns p ON p.object_id = v.object_id AND p.name = N'value_prefix'
    JOIN sys.indexes i ON i.object_id = v.object_id AND i.name = N'idx_property_kv'
    WHERE v.object_id = @table AND v.column_id = @value
      AND TYPE_NAME(v.system_type_id) = N'nvarchar' AND v.max_length = 2048
      AND v.collation_name = N'Latin1_General_100_BIN2' AND v.is_nullable = 1
      AND TYPE_NAME(p.system_type_id) = N'nvarchar' AND p.max_length = 1024
      AND p.collation_name = v.collation_name
      AND REPLACE(REPLACE(REPLACE(p.definition, N'[', N''), N']', N''), N' ', N'')
          = N'(CONVERT(nvarchar(512),value))'
      AND i.type = 2 AND i.is_unique = 0 AND i.is_disabled = 0 AND i.has_filter = 0
      AND INDEX_COL(OBJECT_NAME(@table), i.index_id, 1) = N'value_prefix'
      AND INDEX_COL(OBJECT_NAME(@table), i.index_id, 2) = N'property_key'
      AND INDEX_COL(OBJECT_NAME(@table), i.index_id, 3) IS NULL
      AND EXISTS (SELECT 1 FROM sys.index_columns ic WHERE ic.object_id = @table
                  AND ic.index_id = i.index_id AND ic.column_id = @value AND ic.is_included_column = 1))
    THROW 50024, 'Unexpected scheduler_job_properties schema; verify the Unicode value, prefix and idx_property_kv before retrying', 1;
