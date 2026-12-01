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

CREATE TABLE IF NOT EXISTS ratchet_upgrade_check (
    check_name VARCHAR2(64) PRIMARY KEY,
    completed INTEGER NOT NULL
);

MERGE INTO ratchet_upgrade_check t
USING (SELECT 'strip-stored-keys-v1' check_name FROM dual) s
ON (t.check_name = s.check_name)
WHEN NOT MATCHED THEN INSERT (check_name, completed) VALUES (s.check_name, 0);
