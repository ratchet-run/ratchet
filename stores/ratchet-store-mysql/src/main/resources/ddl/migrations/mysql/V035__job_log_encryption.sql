SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'ALTER TABLE scheduler_job_log ADD encrypted_message BOOLEAN NOT NULL DEFAULT FALSE', 'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND column_name = 'encrypted_message');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'ALTER TABLE scheduler_job_log ADD message_key_id VARCHAR(256) NULL', 'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND column_name = 'message_key_id');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'ALTER TABLE scheduler_job_log ADD encrypted_mdc BOOLEAN NOT NULL DEFAULT FALSE', 'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND column_name = 'encrypted_mdc');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'ALTER TABLE scheduler_job_log ADD mdc_key_id VARCHAR(256) NULL', 'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND column_name = 'mdc_key_id');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'CREATE INDEX idx_joblog_message_key_id ON scheduler_job_log (message_key_id)', 'SELECT 1')
       FROM information_schema.statistics
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND index_name = 'idx_joblog_message_key_id');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) = 0, 'CREATE INDEX idx_joblog_mdc_key_id ON scheduler_job_log (mdc_key_id)', 'SELECT 1')
       FROM information_schema.statistics
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND index_name = 'idx_joblog_mdc_key_id');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
SET @ratchet_log_ddl =
    (SELECT IF(COUNT(*) > 0, 'ALTER TABLE scheduler_job_log MODIFY message LONGTEXT NOT NULL', 'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_log'
        AND column_name = 'message' AND data_type = 'mediumtext');
PREPARE ratchet_log_statement FROM @ratchet_log_ddl;
EXECUTE ratchet_log_statement;
DEALLOCATE PREPARE ratchet_log_statement;
