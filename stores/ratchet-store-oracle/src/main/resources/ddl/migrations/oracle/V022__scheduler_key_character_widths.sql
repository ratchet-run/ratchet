-- ratchet:single-statement
-- Oracle commits each ALTER. Reapplying the same widening after an interruption is safe.
DECLARE
  charset VARCHAR2(128);
BEGIN
  SELECT value INTO charset FROM nls_database_parameters WHERE parameter = 'NLS_CHARACTERSET';
  IF charset <> 'AL32UTF8' THEN
    RAISE_APPLICATION_ERROR(-20022, 'Ratchet scheduler keys require AL32UTF8. Current database character set: ' || charset);
  END IF;
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_node MODIFY (node_id VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_lock MODIFY (lock_name VARCHAR2(128 CHAR), owner_node VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_resource_limit MODIFY (resource_name VARCHAR2(100 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_recurring_job MODIFY (business_key VARCHAR2(255 CHAR), resource_name VARCHAR2(100 CHAR), execution_target VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_recurring_job_archive MODIFY (business_key VARCHAR2(255 CHAR), execution_target VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job MODIFY (idempotency_key VARCHAR2(36 CHAR), business_key VARCHAR2(255 CHAR), resource_name VARCHAR2(100 CHAR), execution_target VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_queue MODIFY (business_key VARCHAR2(255 CHAR), picked_by VARCHAR2(64 CHAR), signal_key VARCHAR2(255 CHAR), execution_target VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_business_key_reservation MODIFY (business_key VARCHAR2(255 CHAR), held_by_node VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_tag MODIFY (tag VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_execution MODIFY (node_id VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_archive MODIFY (business_key VARCHAR2(255 CHAR), archived_by VARCHAR2(64 CHAR), tags VARCHAR2(512 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_resource_permit MODIFY (resource_name VARCHAR2(100 CHAR), node_id VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_idempotency_key MODIFY (idempotency_key VARCHAR2(36 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_event_outbox MODIFY (business_key VARCHAR2(255 CHAR), node_id VARCHAR2(64 CHAR))';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_partition_set MODIFY (set_key VARCHAR2(36 CHAR))';
  -- Oracle treats the descending priority column as a function-based index.
  EXECUTE IMMEDIATE 'DROP INDEX IF EXISTS idx_resource_waiter_order';
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_resource_waiter MODIFY (resource_name VARCHAR2(100 CHAR))';
  EXECUTE IMMEDIATE 'CREATE INDEX idx_resource_waiter_order ON scheduler_resource_waiter (resource_name, priority DESC, wait_since ASC, job_id ASC)';
END;
