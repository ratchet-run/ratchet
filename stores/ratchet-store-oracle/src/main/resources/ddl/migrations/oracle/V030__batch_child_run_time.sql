-- ratchet:single-statement
DECLARE
  column_count PLS_INTEGER;
BEGIN
  SELECT COUNT(*) INTO column_count FROM all_tab_columns
   WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
     AND table_name = 'SCHEDULER_BATCH'
     AND column_name = 'CHILD_RUN_TIME_MS';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_batch ADD child_run_time_ms NUMBER(19) DEFAULT 0 NOT NULL';
  END IF;
END;
