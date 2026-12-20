-- ratchet:single-statement
-- The check for an active run must not read all finished runs of a schedule, so its index needs
-- the status too.
DECLARE
  artifact_count PLS_INTEGER;
BEGIN
  SELECT COUNT(*) INTO artifact_count FROM user_tab_columns
   WHERE table_name = 'SCHEDULER_RECURRING_JOB' AND column_name = 'OVERLAP_POLICY';
  IF artifact_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_recurring_job ADD (overlap_policy VARCHAR2(16) DEFAULT ''ALLOW'' NOT NULL)';
  END IF;

  SELECT COUNT(*) INTO artifact_count FROM user_constraints
   WHERE constraint_name = 'CHK_REC_OVERLAP_POLICY';
  IF artifact_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_recurring_job ADD CONSTRAINT chk_rec_overlap_policy CHECK (overlap_policy IN (''ALLOW'', ''SKIP''))';
  END IF;

  SELECT COUNT(*) INTO artifact_count FROM user_indexes
   WHERE index_name = 'IDX_JOB_RECURRING_TERMINAL';
  IF artifact_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_job_recurring_terminal ON scheduler_job (recurring_master_id, terminal_status)';
  END IF;

  SELECT COUNT(*) INTO artifact_count FROM user_indexes
   WHERE index_name = 'IDX_JOB_RECURRING_MASTER_ID';
  IF artifact_count > 0 THEN
    EXECUTE IMMEDIATE 'DROP INDEX idx_job_recurring_master_id';
  END IF;
END;
