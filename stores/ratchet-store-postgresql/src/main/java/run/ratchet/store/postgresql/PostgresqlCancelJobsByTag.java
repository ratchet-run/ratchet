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
package run.ratchet.store.postgresql;

import jakarta.persistence.Query;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobResetAndTagCancellation;

final class PostgresqlCancelJobsByTag {

  private static final String RESET_ONE_TEMPLATE =
      """
      UPDATE scheduler_job_queue
      SET status = 'PENDING', picked_by = NULL, picked_at = NULL,
          updated_at = statement_timestamp(), version = version + 1
      WHERE job_id = ? AND status = 'RUNNING' AND %s AND claim_seq = ?
      """;

  private static final String RESET_ALL_TEMPLATE =
      """
      UPDATE scheduler_job_queue
      SET status = 'PENDING', picked_by = NULL, picked_at = NULL,
          updated_at = statement_timestamp(), version = version + 1
      WHERE status = 'RUNNING' AND %s
      """;

  private static final String CLOSE_EXECUTIONS_TEMPLATE =
      """
      UPDATE scheduler_job_execution
      SET status = 'FAILED', ended_at = statement_timestamp(),
          error_message = ?
      WHERE status = 'RUNNING' AND cancel_accepted_at IS NULL AND job_id IN (
        SELECT job_id FROM scheduler_job_queue
        WHERE status = 'RUNNING' AND %s
      )
      """;

  private final PostgresqlStoreContext ctx;

  static SqlJobResetAndTagCancellation create(PostgresqlStoreContext ctx) {
    var strategy = new PostgresqlCancelJobsByTag(ctx);
    return new SqlJobResetAndTagCancellation(
        ctx,
        SqlDialectCodec.POSTGRESQL,
        RESET_ONE_TEMPLATE,
        RESET_ALL_TEMPLATE,
        CLOSE_EXECUTIONS_TEMPLATE,
        strategy::cancel);
  }

  private PostgresqlCancelJobsByTag(PostgresqlStoreContext ctx) {
    this.ctx = ctx;
  }

  private int cancel(String tag) {
    // Lock the candidate hot rows first, inside the method transaction, before touching the cold
    // row. PostgreSQL's UPDATE ... FROM does NOT lock the FROM-referenced rows, so a cold UPDATE
    // alone leaves the queue row free for a concurrent poller to claim into RUNNING between the
    // cancel and the hot DELETE — the DELETE (which only matches PENDING/PAUSED/WAITING) would then
    // skip the now-RUNNING row, stranding it forever while the reservation is still freed. Holding
    // FOR UPDATE on each queue row makes the claim path's FOR UPDATE SKIP LOCKED step past it, so a
    // claim cannot interleave. Mirrors the single-job cancel gate in
    // PostgresqlJobTerminalOperations. PostgreSQL locks the rows after sorting them, so they are
    // locked in job_id order, the order that completion and delete use.
    // language=PostgreSQL
    String lockSql =
        """
        SELECT q.job_id
        FROM scheduler_job_queue q
        JOIN scheduler_job j ON j.job_id = q.job_id
        JOIN scheduler_job_tag t ON t.job_id = q.job_id
        WHERE t.tag = ?
          AND j.job_type <> 'RECURRING'
          AND j.terminal_status IS NULL
          AND q.status IN ('PENDING','PAUSED','WAITING')
        ORDER BY q.job_id
        FOR UPDATE OF q
        """;
    @SuppressWarnings("unchecked")
    List<Object> lockedRows =
        NativeQueries.create(ctx.em(), lockSql).setParameter(1, tag).getResultList();
    if (lockedRows.isEmpty()) {
      return 0;
    }
    List<UUID> ids = new ArrayList<>(lockedRows.size());
    for (Object row : lockedRows) {
      ids.add((UUID) row);
    }
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));

    // language=PostgreSQL
    String coldSql =
        """
        UPDATE scheduler_job c
        SET row_version = row_version + 1, terminal_status = 'CANCELED',
            claim_seq = q.claim_seq, canceled_claim_seq = NULL,
            terminated_at = statement_timestamp()
        FROM scheduler_job_queue q
        WHERE q.job_id = c.job_id AND c.job_id IN (%s)
          AND c.terminal_status IS NULL
        """
            .formatted(placeholders);
    int cancelled = bindIds(coldSql, ids).executeUpdate();

    // language=PostgreSQL
    String hotSql = "DELETE FROM scheduler_job_queue WHERE job_id IN (%s)".formatted(placeholders);
    int hotDeleted = bindIds(hotSql, ids).executeUpdate();
    if (hotDeleted != cancelled) {
      throw new IllegalStateException(
          "cancel-by-tag canceled "
              + cancelled
              + " cold rows but removed "
              + hotDeleted
              + " hot rows for tag "
              + tag);
    }

    // language=PostgreSQL
    String reservationsSql =
        "DELETE FROM scheduler_business_key_reservation WHERE owner_job_id IN (%s) AND owner_table = 'QUEUE'"
            .formatted(placeholders);
    bindIds(reservationsSql, ids).executeUpdate();
    return cancelled;
  }

  private Query bindIds(String sql, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (UUID id : ids) {
      query.setParameter(parameter++, id);
    }
    return query;
  }
}
