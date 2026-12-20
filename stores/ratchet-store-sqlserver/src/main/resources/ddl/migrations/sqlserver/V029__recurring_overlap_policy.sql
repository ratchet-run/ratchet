-- The check for an active run must not read all finished runs of a schedule, so its index needs
-- the status too.
IF COL_LENGTH('scheduler_recurring_job', 'overlap_policy') IS NULL
    ALTER TABLE scheduler_recurring_job
        ADD overlap_policy VARCHAR(16) NOT NULL
            CONSTRAINT df_rec_overlap_policy DEFAULT 'ALLOW';

IF NOT EXISTS (
    SELECT 1 FROM sys.check_constraints
     WHERE name = 'chk_rec_overlap_policy'
       AND parent_object_id = OBJECT_ID('scheduler_recurring_job'))
    EXEC('ALTER TABLE scheduler_recurring_job
        ADD CONSTRAINT chk_rec_overlap_policy CHECK (overlap_policy IN (''ALLOW'', ''SKIP''))');

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
     WHERE name = 'idx_job_recurring_terminal'
       AND object_id = OBJECT_ID('scheduler_job'))
    CREATE INDEX idx_job_recurring_terminal ON scheduler_job (recurring_master_id, terminal_status);

IF EXISTS (
    SELECT 1 FROM sys.indexes
     WHERE name = 'idx_job_recurring_master_id'
       AND object_id = OBJECT_ID('scheduler_job'))
    DROP INDEX idx_job_recurring_master_id ON scheduler_job;
