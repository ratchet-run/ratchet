-- ratchet:single-statement
DECLARE
  column_count PLS_INTEGER;
BEGIN
  SELECT COUNT(*) INTO column_count FROM user_tab_columns
   WHERE table_name = 'SCHEDULER_JOB_QUEUE'
     AND column_name = 'TARGET_MISSING_SINCE';
  IF column_count = 0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_queue ADD target_missing_since TIMESTAMP(6) NULL';
  END IF;
END;
