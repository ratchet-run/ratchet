-- The check for an active run must not read all finished runs of a schedule, so its index needs
-- the status too.

SET @ratchet_overlap_ddl =
    (SELECT IF(COUNT(*) = 0,
               'ALTER TABLE scheduler_recurring_job ADD COLUMN overlap_policy ENUM (''ALLOW'',''SKIP'') NOT NULL DEFAULT ''ALLOW''',
               'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_recurring_job'
        AND column_name = 'overlap_policy');
PREPARE ratchet_overlap_statement FROM @ratchet_overlap_ddl;
EXECUTE ratchet_overlap_statement;
DEALLOCATE PREPARE ratchet_overlap_statement;

SET @ratchet_overlap_ddl =
    (SELECT IF(COUNT(*) = 0,
               'CREATE INDEX idx_job_recurring_terminal ON scheduler_job (recurring_master_id, terminal_status)',
               'SELECT 1')
       FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job'
        AND index_name = 'idx_job_recurring_terminal');
PREPARE ratchet_overlap_statement FROM @ratchet_overlap_ddl;
EXECUTE ratchet_overlap_statement;
DEALLOCATE PREPARE ratchet_overlap_statement;

SET @ratchet_overlap_ddl =
    (SELECT IF(COUNT(*) > 0,
               'DROP INDEX idx_job_recurring_master_id ON scheduler_job',
               'SELECT 1')
       FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job'
        AND index_name = 'idx_job_recurring_master_id');
PREPARE ratchet_overlap_statement FROM @ratchet_overlap_ddl;
EXECUTE ratchet_overlap_statement;
DEALLOCATE PREPARE ratchet_overlap_statement;
