ALTER TABLE scheduler_job_log ADD COLUMN IF NOT EXISTS encrypted_message BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE scheduler_job_log ADD COLUMN IF NOT EXISTS message_key_id VARCHAR(256) NULL;
ALTER TABLE scheduler_job_log ADD COLUMN IF NOT EXISTS encrypted_mdc BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE scheduler_job_log ADD COLUMN IF NOT EXISTS mdc_key_id VARCHAR(256) NULL;
CREATE INDEX IF NOT EXISTS idx_joblog_message_key_id ON scheduler_job_log (message_key_id);
CREATE INDEX IF NOT EXISTS idx_joblog_mdc_key_id ON scheduler_job_log (mdc_key_id);
