IF COL_LENGTH('scheduler_batch', 'child_run_time_ms') IS NULL
    ALTER TABLE scheduler_batch ADD child_run_time_ms BIGINT NOT NULL DEFAULT 0;
