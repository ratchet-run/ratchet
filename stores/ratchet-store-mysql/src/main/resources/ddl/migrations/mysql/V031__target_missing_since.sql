-- Add the time when a node first found that it does not have the job's code.
SET @ratchet_target_missing_since_ddl =
    (SELECT IF(COUNT(*) = 0,
               'ALTER TABLE scheduler_job_queue ADD target_missing_since DATETIME(6) NULL',
               'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job_queue'
        AND column_name = 'target_missing_since');
PREPARE ratchet_target_missing_since_statement FROM @ratchet_target_missing_since_ddl;
EXECUTE ratchet_target_missing_since_statement;
DEALLOCATE PREPARE ratchet_target_missing_since_statement;
