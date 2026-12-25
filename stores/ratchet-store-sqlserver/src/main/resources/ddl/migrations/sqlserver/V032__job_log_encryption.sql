IF COL_LENGTH('scheduler_job_log', 'encrypted_message') IS NULL
    ALTER TABLE scheduler_job_log ADD encrypted_message BIT NOT NULL DEFAULT 0;
IF COL_LENGTH('scheduler_job_log', 'message_key_id') IS NULL
    ALTER TABLE scheduler_job_log ADD message_key_id VARCHAR(256) NULL;
IF COL_LENGTH('scheduler_job_log', 'encrypted_mdc') IS NULL
    ALTER TABLE scheduler_job_log ADD encrypted_mdc BIT NOT NULL DEFAULT 0;
IF COL_LENGTH('scheduler_job_log', 'mdc_key_id') IS NULL
    ALTER TABLE scheduler_job_log ADD mdc_key_id VARCHAR(256) NULL;
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID('scheduler_job_log') AND name = 'idx_joblog_message_key_id')
    CREATE INDEX idx_joblog_message_key_id ON scheduler_job_log (message_key_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID('scheduler_job_log') AND name = 'idx_joblog_mdc_key_id')
    CREATE INDEX idx_joblog_mdc_key_id ON scheduler_job_log (mdc_key_id);
