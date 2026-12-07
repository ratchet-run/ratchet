/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.store.sqlserver;

import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobStatusTransitions;

final class SqlserverJobStatusTransitions extends SqlJobStatusTransitions {
  // language=SQL Server
  private static final String PICKUP =
      """
      UPDATE scheduler_job_queue
      SET status = 'RUNNING', claim_seq = claim_seq + 1, picked_by = ?, picked_at = SYSUTCDATETIME(),
          updated_at = SYSUTCDATETIME(), version = version + 1
      WHERE job_id = ? AND status = 'PENDING'
      """;

  // language=SQL Server
  private static final String PAUSE =
      """
      UPDATE scheduler_job_queue
      SET status = 'PAUSED', paused_from_status = ?, updated_at = SYSUTCDATETIME(), version = version + 1
      WHERE job_id = ? AND status = ?
      """;

  // language=SQL Server
  private static final String RESUME =
      """
      UPDATE scheduler_job_queue
      SET status = ?, paused_from_status = NULL, updated_at = SYSUTCDATETIME(), version = version + 1
      WHERE job_id = ? AND status = 'PAUSED'
      """;

  // language=SQL Server
  private static final String LOCK_PAUSED =
      """
      SELECT paused_from_status FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK)
      WHERE job_id = ? AND status = 'PAUSED'
      """;

  SqlserverJobStatusTransitions(SqlserverStoreContext ctx) {
    super(ctx, SqlDialectCodec.SQLSERVER, PICKUP, PAUSE, RESUME, LOCK_PAUSED);
  }
}
