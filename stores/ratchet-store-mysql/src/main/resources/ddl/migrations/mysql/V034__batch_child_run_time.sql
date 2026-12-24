SET @ratchet_child_run_time_ms_ddl =
    (SELECT IF(COUNT(*) = 0,
               'ALTER TABLE scheduler_batch ADD child_run_time_ms BIGINT NOT NULL DEFAULT 0',
               'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_batch'
        AND column_name = 'child_run_time_ms');
PREPARE ratchet_child_run_time_ms_statement FROM @ratchet_child_run_time_ms_ddl;
EXECUTE ratchet_child_run_time_ms_statement;
DEALLOCATE PREPARE ratchet_child_run_time_ms_statement;
