-- ratchet:single-statement
-- The check for an active run must not read all finished runs of a schedule, so its index needs
-- the status too.
DO $$
BEGIN
  ALTER TABLE scheduler_recurring_job
      ADD COLUMN IF NOT EXISTS overlap_policy TEXT NOT NULL DEFAULT 'ALLOW';

  IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
       WHERE conname = 'chk_rec_overlap_policy'
         AND conrelid = 'scheduler_recurring_job'::regclass) THEN
    ALTER TABLE scheduler_recurring_job
        ADD CONSTRAINT chk_rec_overlap_policy CHECK (overlap_policy IN ('ALLOW', 'SKIP'));
  END IF;

  CREATE INDEX IF NOT EXISTS idx_job_recurring_terminal
      ON scheduler_job (recurring_master_id, terminal_status);
  DROP INDEX IF EXISTS idx_job_recurring_master_id;
END
$$;
