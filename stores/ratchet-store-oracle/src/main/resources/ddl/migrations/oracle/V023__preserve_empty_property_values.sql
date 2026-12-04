-- ratchet:single-statement
-- Keep existing nulls as NULL and leave the property value index in place.
DECLARE
  matching_marker PLS_INTEGER;
  marker_default VARCHAR2(32);
  schema_owner VARCHAR2(128) := SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA');
BEGIN
  EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_properties ADD (
    value_is_empty BOOLEAN DEFAULT FALSE NOT NULL,
    CONSTRAINT chk_job_property_empty CHECK (value_is_empty = FALSE OR value IS NULL)
  )';
EXCEPTION
  WHEN OTHERS THEN
    IF SQLCODE <> -1430 THEN
      RAISE;
    END IF;
    -- Oracle can commit the column and check before the migrator records the version.
    SELECT COUNT(*) INTO matching_marker
      FROM all_tab_columns col
      JOIN all_constraints chk ON chk.owner = col.owner AND chk.table_name = col.table_name
     WHERE col.owner = schema_owner
       AND col.table_name = 'SCHEDULER_JOB_PROPERTIES'
       AND col.column_name = 'VALUE_IS_EMPTY'
       AND col.data_type = 'BOOLEAN'
       AND col.nullable = 'N'
       AND col.default_length BETWEEN 1 AND 32
       AND chk.constraint_name = 'CHK_JOB_PROPERTY_EMPTY'
       AND chk.constraint_type = 'C'
       AND chk.status = 'ENABLED'
       AND chk.validated = 'VALIDATED'
       AND REGEXP_REPLACE(UPPER(chk.search_condition_vc), '[[:space:]]', '') =
           'VALUE_IS_EMPTY=FALSEORVALUEISNULL';
    IF matching_marker <> 1 THEN
      RAISE;
    END IF;
    SELECT data_default INTO marker_default FROM all_tab_columns
     WHERE owner = schema_owner
       AND table_name = 'SCHEDULER_JOB_PROPERTIES'
       AND column_name = 'VALUE_IS_EMPTY';
    IF NVL(UPPER(TRIM(marker_default)), '-') <> 'FALSE' THEN
      RAISE;
    END IF;
END;
