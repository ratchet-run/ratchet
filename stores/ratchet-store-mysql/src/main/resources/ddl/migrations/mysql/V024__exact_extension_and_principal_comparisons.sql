-- Stop writers while indexes are rebuilt. Each ALTER commits separately and can be retried.
ALTER TABLE scheduler_job
    MODIFY caller_principal VARCHAR(255) COLLATE utf8mb4_bin NULL;
ALTER TABLE scheduler_recurring_job
    MODIFY caller_principal VARCHAR(255) COLLATE utf8mb4_bin NULL;
ALTER TABLE scheduler_recurring_job_archive
    MODIFY caller_principal VARCHAR(255) COLLATE utf8mb4_bin NULL;
ALTER TABLE scheduler_job_properties
    MODIFY property_key VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
    MODIFY value VARCHAR(1024) COLLATE utf8mb4_bin NULL;
ALTER TABLE scheduler_job_extension_state
    MODIFY namespace VARCHAR(64) COLLATE utf8mb4_bin NOT NULL;
