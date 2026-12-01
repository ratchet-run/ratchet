-- ratchet:single-statement
-- Run in a transaction with writers stopped. Preserve the code page of existing VARCHAR data.
DECLARE @columns TABLE (sequence INT IDENTITY, object_id INT NOT NULL, column_id INT NOT NULL, alter_sql NVARCHAR(MAX));
INSERT INTO @columns (object_id, column_id, alter_sql)
SELECT c.object_id, c.column_id, N'ALTER TABLE ' + QUOTENAME(OBJECT_SCHEMA_NAME(c.object_id)) + N'.'
    + QUOTENAME(OBJECT_NAME(c.object_id)) + N' ALTER COLUMN ' + QUOTENAME(c.name) + N' '
    + t.type_name + N' COLLATE ' + CASE WHEN t.type_name LIKE N'NVARCHAR%'
        THEN N'Latin1_General_100_BIN2' ELSE bin.name END
    + CASE WHEN c.is_nullable = 1 THEN N' NULL' ELSE N' NOT NULL' END
FROM (VALUES
    (N'scheduler_job', N'caller_principal', N'NVARCHAR(255)'),
    (N'scheduler_recurring_job', N'caller_principal', N'NVARCHAR(255)'),
    (N'scheduler_recurring_job_archive', N'caller_principal', N'NVARCHAR(255)'),
    (N'scheduler_job_properties', N'property_key', N'VARCHAR(255)'),
    (N'scheduler_job_properties', N'value', N'VARCHAR(1024)'),
    (N'scheduler_job_extension_state', N'namespace', N'VARCHAR(64)')) t(table_name, column_name, type_name)
JOIN sys.columns c ON c.object_id = OBJECT_ID(t.table_name) AND c.name = t.column_name
OUTER APPLY (
        SELECT TOP (1) h.name
        FROM sys.fn_helpcollations() h
        WHERE (h.name LIKE N'%[_]BIN2' OR h.name LIKE N'%[_]BIN2[_]UTF8')
          AND COLLATIONPROPERTY(h.name, 'CodePage') = COLLATIONPROPERTY(c.collation_name, 'CodePage')
        ORDER BY CASE WHEN h.name IN (N'Latin1_General_100_BIN2', N'Latin1_General_100_BIN2_UTF8')
                      THEN 0 ELSE 1 END, h.name
) bin
WHERE c.collation_name NOT LIKE N'%[_]BIN2' AND c.collation_name NOT LIKE N'%[_]BIN2[_]UTF8';

IF EXISTS (SELECT 1 FROM @columns WHERE alter_sql IS NULL)
    THROW 50022, 'No binary collation for the existing extension column code page', 1;

IF EXISTS (SELECT 1 FROM @columns)
BEGIN
    -- Statistics keys and filter predicates are separate dependencies. In SQL Server 2022 a
    -- filtered statistic's referencing_minor_id is its stats_id and referenced_minor_id is the
    -- column in its predicate. Resolve them before dropping anything.
    DECLARE @predicates TABLE (object_id INT, stats_id INT, column_id INT);
    IF EXISTS (SELECT 1 FROM sys.stats WHERE user_created = 1 AND has_filter = 1
               AND object_id IN (SELECT object_id FROM @columns))
    BEGIN
        INSERT INTO @predicates
        SELECT d.referencing_id, d.referencing_minor_id, d.referenced_minor_id
        FROM sys.sql_expression_dependencies d
        WHERE d.referencing_class_desc = N'STATISTICS' AND d.referenced_id = d.referencing_id
          AND d.referenced_minor_id <> 0 AND d.referencing_id IN (SELECT object_id FROM @columns);
        IF EXISTS (
            SELECT 1 FROM sys.stats s
            WHERE s.user_created = 1 AND s.has_filter = 1 AND s.object_id IN (SELECT object_id FROM @columns)
              AND NOT EXISTS (SELECT 1 FROM @predicates p WHERE p.object_id = s.object_id AND p.stats_id = s.stats_id))
            THROW 50022, 'Cannot inspect filtered statistic dependencies; grant migration user metadata access before retrying', 1;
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
    WHERE s.user_created = 1 AND EXISTS (
        SELECT 1 FROM @columns t
        WHERE t.object_id = s.object_id AND (
            EXISTS (SELECT 1 FROM sys.stats_columns sc WHERE sc.object_id = s.object_id
                    AND sc.stats_id = s.stats_id AND sc.column_id = t.column_id)
            OR EXISTS (SELECT 1 FROM @predicates fp WHERE fp.object_id = s.object_id
                       AND fp.stats_id = s.stats_id AND fp.column_id = t.column_id)));
    IF EXISTS (SELECT 1 FROM @statistics WHERE drop_sql IS NULL OR create_sql IS NULL)
        THROW 50022, 'Cannot reconstruct a dependent statistic; verify metadata permissions before retrying', 1;
    DECLARE @sql NVARCHAR(MAX), @sequence INT;
    SET @sequence = 1;
    WHILE @sequence <= (SELECT COUNT(*) FROM @statistics)
    BEGIN
        SELECT @sql = drop_sql FROM @statistics WHERE sequence = @sequence;
        EXEC sys.sp_executesql @sql;
        SET @sequence += 1;
    END;

    IF EXISTS (SELECT 1 FROM @columns WHERE object_id = OBJECT_ID(N'scheduler_job_properties'))
    BEGIN
        DROP INDEX idx_property_kv ON scheduler_job_properties;
        ALTER TABLE scheduler_job_properties DROP CONSTRAINT pk_scheduler_job_properties;
    END;
    IF EXISTS (SELECT 1 FROM @columns WHERE object_id = OBJECT_ID(N'scheduler_job_extension_state'))
        ALTER TABLE scheduler_job_extension_state DROP CONSTRAINT pk_scheduler_job_extension_state;

    SET @sequence = 1;
    WHILE @sequence <= (SELECT COUNT(*) FROM @columns)
    BEGIN
        SELECT @sql = alter_sql FROM @columns WHERE sequence = @sequence;
        EXEC sys.sp_executesql @sql;
        SET @sequence += 1;
    END;

    IF EXISTS (SELECT 1 FROM @columns WHERE object_id = OBJECT_ID(N'scheduler_job_properties'))
    BEGIN
        EXEC(N'ALTER TABLE scheduler_job_properties ADD CONSTRAINT pk_scheduler_job_properties PRIMARY KEY (job_id, property_key)');
        EXEC(N'CREATE INDEX idx_property_kv ON scheduler_job_properties (property_key, value)');
    END;
    IF EXISTS (SELECT 1 FROM @columns WHERE object_id = OBJECT_ID(N'scheduler_job_extension_state'))
        EXEC(N'ALTER TABLE scheduler_job_extension_state ADD CONSTRAINT pk_scheduler_job_extension_state PRIMARY KEY (job_id, namespace)');
    SET @sequence = 1;
    WHILE @sequence <= (SELECT COUNT(*) FROM @statistics)
    BEGIN
        SELECT @sql = create_sql FROM @statistics WHERE sequence = @sequence;
        EXEC sys.sp_executesql @sql;
        SET @sequence += 1;
    END;
END;
