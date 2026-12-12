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

-- NULL claim sequences remain repeatable for legacy execution rows.
SET @ratchet_unique_claim_ddl =
    (SELECT IF(COUNT(*) = 0,
               'CREATE UNIQUE INDEX uq_execution_job_claim ON scheduler_job_execution (job_id, claim_seq)',
               'SELECT 1')
       FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name = 'scheduler_job_execution'
        AND index_name = 'uq_execution_job_claim');
PREPARE ratchet_unique_claim_statement FROM @ratchet_unique_claim_ddl;
EXECUTE ratchet_unique_claim_statement;
DEALLOCATE PREPARE ratchet_unique_claim_statement;
