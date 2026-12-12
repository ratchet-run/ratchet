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
SET @ratchet_execution_audit_ddl =
    (SELECT IF(COUNT(*) = 0,
               'ALTER TABLE scheduler_job_execution ADD claim_seq BIGINT NULL',
               'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job_execution'
        AND column_name = 'claim_seq');
PREPARE ratchet_execution_audit_statement FROM @ratchet_execution_audit_ddl;
EXECUTE ratchet_execution_audit_statement;
DEALLOCATE PREPARE ratchet_execution_audit_statement;

SET @ratchet_execution_audit_ddl =
    (SELECT IF(COUNT(*) = 0,
               'ALTER TABLE scheduler_job_execution ADD cancel_accepted_at DATETIME(6) NULL',
               'SELECT 1')
       FROM information_schema.columns
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job_execution'
        AND column_name = 'cancel_accepted_at');
PREPARE ratchet_execution_audit_statement FROM @ratchet_execution_audit_ddl;
EXECUTE ratchet_execution_audit_statement;
DEALLOCATE PREPARE ratchet_execution_audit_statement;
