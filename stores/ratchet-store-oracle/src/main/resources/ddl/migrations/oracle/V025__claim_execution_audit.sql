-- ratchet:single-statement
-- Copyright 2026 Ratchet Contributors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Keep legacy execution rows unassociated with a claim.
DECLARE
  PROCEDURE add_column_if_missing(column_name_arg VARCHAR2, column_type VARCHAR2) IS
    column_count PLS_INTEGER;
  BEGIN
    SELECT COUNT(*) INTO column_count FROM user_tab_columns
     WHERE table_name = 'SCHEDULER_JOB_EXECUTION'
       AND column_name = UPPER(column_name_arg);
    IF column_count = 0 THEN
      EXECUTE IMMEDIATE 'ALTER TABLE scheduler_job_execution ADD '
                        || column_name_arg || ' ' || column_type || ' NULL';
    END IF;
  END;
BEGIN
  add_column_if_missing('claim_seq', 'NUMBER(19)');
  add_column_if_missing('cancel_accepted_at', 'TIMESTAMP(6)');
END;
