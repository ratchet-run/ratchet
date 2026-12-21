-- ratchet:single-statement
-- A job can have any number of tags, so the archive needs more than 512 characters for them.
-- Oracle cannot change VARCHAR2 to CLOB in place, and it commits every DDL statement. The old column
-- is renamed first: from then on no node can write to it, so a late archive pass cannot lose tags.
-- Every step checks the columns that exist, so an interrupted migration continues where it stopped.
DECLARE
  resource_busy EXCEPTION;
  PRAGMA EXCEPTION_INIT(resource_busy, -54);
  from_id RAW(16) := HEXTORAW('00');
  to_id RAW(16);

  FUNCTION type_of(wanted_column VARCHAR2) RETURN VARCHAR2 IS
    found_type all_tab_columns.data_type%TYPE;
  BEGIN
    SELECT MAX(data_type) INTO found_type FROM all_tab_columns
     WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
       AND table_name = 'SCHEDULER_JOB_ARCHIVE' AND column_name = wanted_column;
    RETURN found_type;
  END;

  -- DDL fails at once when another transaction uses the table, so try again for about a minute.
  PROCEDURE alter_archive(change VARCHAR2) IS
  BEGIN
    FOR attempt IN 1 .. 600 LOOP
      BEGIN
        EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_archive ' || change;
        RETURN;
      EXCEPTION
        WHEN resource_busy THEN
          IF attempt = 600 THEN
            RAISE;
          END IF;
          DBMS_SESSION.SLEEP(0.1);
      END;
    END LOOP;
  END;
BEGIN
  IF type_of('TAGS') = 'VARCHAR2' THEN
    alter_archive('RENAME COLUMN tags TO tags_before_v029');
  END IF;

  IF type_of('TAGS') IS NULL THEN
    alter_archive('ADD (tags CLOB)');
  END IF;

  IF type_of('TAGS_BEFORE_V029') IS NOT NULL THEN
    -- Commit in parts to keep the undo small. Rows archived after the rename need no copy.
    LOOP
      EXECUTE IMMEDIATE
        'SELECT MAX(archive_id) FROM (SELECT archive_id FROM scheduler_job_archive'
          || ' WHERE archive_id > :from_id ORDER BY archive_id FETCH FIRST 5000 ROWS ONLY)'
        INTO to_id USING from_id;
      EXIT WHEN to_id IS NULL;
      EXECUTE IMMEDIATE
        'UPDATE scheduler_job_archive SET tags = tags_before_v029'
          || ' WHERE archive_id > :from_id AND archive_id <= :to_id'
          || ' AND tags IS NULL AND tags_before_v029 IS NOT NULL'
        USING from_id, to_id;
      COMMIT;
      from_id := to_id;
    END LOOP;
    -- This only changes the data dictionary. DROP COLUMN would rewrite every row.
    alter_archive('SET UNUSED (tags_before_v029)');
  END IF;
END;
