IF COL_LENGTH('scheduler_job_queue', 'target_missing_since') IS NULL
    ALTER TABLE scheduler_job_queue ADD target_missing_since DATETIME2(6) NULL;
