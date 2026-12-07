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
package run.ratchet.store.mysql;

import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobStatusTransitions;

final class MysqlJobStatusTransitions extends SqlJobStatusTransitions {
  // language=MySQL
  private static final String PICKUP =
      """
      UPDATE scheduler_job_queue
      SET status = 'RUNNING', claim_seq = claim_seq + 1, picked_by = ?, picked_at = NOW(3), updated_at = NOW(3), version = version + 1
      WHERE job_id = ? AND status = 'PENDING'
      """;

  // language=MySQL
  private static final String PAUSE =
      """
      UPDATE scheduler_job_queue
      SET status = 'PAUSED', paused_from_status = ?, updated_at = NOW(3), version = version + 1
      WHERE job_id = ? AND status = ?
      """;

  // language=MySQL
  private static final String RESUME =
      """
      UPDATE scheduler_job_queue
      SET status = ?, paused_from_status = NULL, updated_at = NOW(3), version = version + 1
      WHERE job_id = ? AND status = 'PAUSED'
      """;

  // language=MySQL
  private static final String LOCK_PAUSED =
      """
      SELECT paused_from_status FROM scheduler_job_queue
      WHERE job_id = ? AND status = 'PAUSED'
      FOR UPDATE
      """;

  MysqlJobStatusTransitions(MysqlStoreContext ctx) {
    super(ctx, SqlDialectCodec.MYSQL, PICKUP, PAUSE, RESUME, LOCK_PAUSED);
  }
}
