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

-- MySQL and MariaDB use different fields to report invisible or ignored indexes.
SET @ratchet_unique_claim_visibility =
    (SELECT CASE
              WHEN SUM(UPPER(column_name) = 'IS_VISIBLE') > 0 THEN 'SUM(is_visible = ''YES'') = 2'
              WHEN SUM(UPPER(column_name) = 'IGNORED') > 0 THEN 'SUM(ignored = ''NO'') = 2'
              ELSE 'TRUE'
            END
       FROM information_schema.columns
      WHERE UPPER(table_schema) = 'INFORMATION_SCHEMA'
        AND UPPER(table_name) = 'STATISTICS');

SET @ratchet_unique_claim_check = CONCAT(
    'SELECT COUNT(*) = 2 AND SUM(non_unique) = 0 AND COUNT(sub_part) = 0',
    ' AND SUM(seq_in_index = 1 AND column_name = ''job_id'') = 1',
    ' AND SUM(seq_in_index = 2 AND column_name = ''claim_seq'') = 1',
    ' AND ', @ratchet_unique_claim_visibility,
    ' INTO @ratchet_unique_claim_valid FROM information_schema.statistics',
    ' WHERE table_schema = DATABASE() AND table_name = ''scheduler_job_execution''',
    ' AND index_name = ''uq_execution_job_claim''');
PREPARE ratchet_unique_claim_statement FROM @ratchet_unique_claim_check;
EXECUTE ratchet_unique_claim_statement;
DEALLOCATE PREPARE ratchet_unique_claim_statement;

-- A usable existing index can be replayed. An unusable one fails with a duplicate name,
-- so the migrator cannot record V029. NULL claim sequences remain repeatable.
SET @ratchet_unique_claim_ddl = IF(@ratchet_unique_claim_valid,
    'SELECT 1',
    'CREATE UNIQUE INDEX uq_execution_job_claim ON scheduler_job_execution (job_id, claim_seq)');
PREPARE ratchet_unique_claim_statement FROM @ratchet_unique_claim_ddl;
EXECUTE ratchet_unique_claim_statement;
DEALLOCATE PREPARE ratchet_unique_claim_statement;
