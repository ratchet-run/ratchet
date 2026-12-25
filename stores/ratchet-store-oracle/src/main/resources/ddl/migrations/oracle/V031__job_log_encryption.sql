-- ratchet:single-statement
DECLARE
  column_count PLS_INTEGER;
BEGIN
  SELECT COUNT(*) INTO column_count FROM all_tab_columns
   WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
     AND table_name = 'SCHEDULER_JOB_LOG' AND column_name = 'ENCRYPTED_MESSAGE';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_log ADD encrypted_message BOOLEAN DEFAULT FALSE NOT NULL';
  END IF;
  SELECT COUNT(*) INTO column_count FROM all_tab_columns
   WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
     AND table_name = 'SCHEDULER_JOB_LOG' AND column_name = 'MESSAGE_KEY_ID';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_log ADD message_key_id VARCHAR2(256)';
  END IF;
  SELECT COUNT(*) INTO column_count FROM all_tab_columns
   WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
     AND table_name = 'SCHEDULER_JOB_LOG' AND column_name = 'ENCRYPTED_MDC';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_log ADD encrypted_mdc BOOLEAN DEFAULT FALSE NOT NULL';
  END IF;
  SELECT COUNT(*) INTO column_count FROM all_tab_columns
   WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
     AND table_name = 'SCHEDULER_JOB_LOG' AND column_name = 'MDC_KEY_ID';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_log ADD mdc_key_id VARCHAR2(256)';
  END IF;
  EXECUTE IMMEDIATE 'CREATE INDEX IF NOT EXISTS idx_joblog_message_key_id ON scheduler_job_log (message_key_id)';
  EXECUTE IMMEDIATE 'CREATE INDEX IF NOT EXISTS idx_joblog_mdc_key_id ON scheduler_job_log (mdc_key_id)';
END;
