ALTER TABLE scheduler_job_queue ADD COLUMN IF NOT EXISTS target_missing_since TIMESTAMPTZ(6) NULL;
