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

import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import jakarta.persistence.Query;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.sql.SqlAttemptIncrement;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlFailedJobReset;
import run.ratchet.store.sql.SqlTerminalTransitions;

final class MysqlJobTerminalOperations
    implements SqlTerminalTransitions.NativeTransitions, SqlFailedJobReset.BatchAndReservations {

  private final SqlTerminalTransitions transitions;
  private final SqlFailedJobReset reset;
  private static final SqlFailedJobReset.Statements RESET =
      new SqlFailedJobReset.Statements(
          """
          SELECT terminal_status, job_type, priority, business_key, timeout_sec, max_retries,
                 execution_target, claim_seq, depends_on, execution_duration_ms
          FROM scheduler_job
          WHERE job_id = ?
          FOR UPDATE
          """,
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          VALUES (?, 'PENDING', ?, ?, NOW(3), ?, ?, ?, 0, 0, NOW(3), ?, ?)
          """,
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          SELECT job_id, 'PENDING', job_type, priority, NOW(3), business_key,
                 timeout_sec, max_retries, 0, 0, NOW(3), execution_target, claim_seq
          FROM scheduler_job
          WHERE job_id IN (%s)
          """,
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          SELECT business_key, job_id, 'QUEUE', NOW(3)
          FROM scheduler_job
          WHERE business_key IS NOT NULL AND job_id IN (%s)
          """);
  private static final String LIVE_STATUS =
      """
      UPDATE scheduler_job_queue
      SET status = ?, %supdated_at = NOW(3), version = version + 1
      WHERE job_id = ?%s
      """;
  private static final String RESCHEDULE =
      """
      UPDATE scheduler_job_queue
      SET status = '%s', paused_from_status = %s,
          last_error = ?, scheduled_time = ?%s,
          picked_by = NULL, picked_at = NULL, updated_at = NOW(3), version = version + %d
      WHERE job_id = ? AND %s%s
      """;
  private static final SqlAttemptIncrement INCREMENT =
      SqlAttemptIncrement.updateThenRead(
          """
          UPDATE scheduler_job_queue
          SET attempts = LAST_INSERT_ID(attempts + 1), updated_at = NOW(3), version = version + 1
          WHERE job_id = ? AND status IN ('RUNNING', 'WAITING')%s%s
          """,
          (ctx, id) -> NativeQueries.create(ctx.em(), "SELECT LAST_INSERT_ID()"));

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;
  private final MysqlBatchOperations batches;

  MysqlJobTerminalOperations(
      MysqlStoreContext ctx,
      MysqlBusinessKeyReservations reservations,
      MysqlBatchOperations batches) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.batches = batches;
    this.reset = new SqlFailedJobReset(ctx, SqlDialectCodec.MYSQL, RESET, this);
    this.transitions =
        new SqlTerminalTransitions(
            ctx, SqlDialectCodec.MYSQL, this, LIVE_STATUS, RESCHEDULE, INCREMENT);
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    ctx.timedStoreOperation(
        "update_status",
        () -> {
          try {
            return transitions.updateJobStatus(id, status, errorMessage);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("update status", e);
          }
        },
        updated -> updated > 0 ? "updated" : "miss");
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return ctx.timedStoreOperation(
        "compare_and_swap_status",
        () -> {
          try {
            return transitions.compareAndSwapStatus(id, expected, newStatus, error);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("compare-and-swap status", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return transitions.incrementRetryAttempt(id, expectedClaimSeq, expectedAttempts);
  }

  @Override
  public boolean markJobSucceeded(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    return ctx.timedStoreOperation(
        "mark_succeeded",
        () -> {
          try {
            return doMarkTerminalSuccessWithResult(
                id, resultJson, resultType, start, end, durationMs, queueWaitMs);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("mark job succeeded", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return ctx.timedStoreOperation(
        "mark_succeeded_minimal",
        () -> {
          try {
            return doMarkTerminalSuccessMinimal(id, start, end, durationMs, queueWaitMs);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("mark job succeeded minimally", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean markJobSucceededAndUpdateBatch(
      UUID jobId,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs,
      UUID batchId) {
    try {
      boolean succeeded =
          markJobSucceeded(jobId, resultJson, resultType, start, end, durationMs, queueWaitMs);
      if (succeeded) {
        batches.incrementCompletedAtomic(
            batchId, JobCompletionPlan.batchContributionMs(durationMs));
      }
      return succeeded;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("mark job succeeded and update batch", e);
    }
  }

  @Override
  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    return transitions.retryClaim(retry);
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    return transitions.scheduleJobRetry(id, error, newScheduledTime, attempts, expectedClaimSeq);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    return transitions.retryWaitingAfterSignalTimeout(
        id, error, scheduledTime, expectedAttempts, expectedVersion);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return transitions.releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq);
  }

  @Override
  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return transitions.releaseClaimForMissingTarget(
        id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince);
  }

  @Override
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return transitions.markMissingTarget(id, missingSince);
  }

  @Override
  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return transitions.clearMissingTarget(id, claimSeq);
  }

  @Override
  public boolean releaseClaimAfter(
      UUID id,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      BooleanSupplier beforeRelease) {
    return transitions.releaseClaimAfter(
        id, scheduledTime, expectedAttempts, claimSeq, beforeRelease);
  }

  @Override
  public boolean retryIntoPausedBatch(UUID id) {
    return retryIntoPausedBatch(ctx, id);
  }

  @Override
  public int retryWrite(String operation, IntSupplier write) {
    try {
      return write.getAsInt();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(operation, e);
    }
  }

  static boolean retryIntoPausedBatch(MysqlStoreContext ctx, UUID id) {
    // Lock the parent before releasing the child, serializing with batch pause/resume sweeps.
    // language=MySQL
    String sql =
        """
        SELECT status FROM scheduler_job_queue
        WHERE job_id = (
          SELECT depends_on FROM scheduler_job WHERE job_id = ? AND job_type = 'BATCH_CHILD')
        FOR UPDATE
        """;
    try {
      List<?> parents =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .getResultList();
      return !parents.isEmpty() && "PAUSED".equals(parents.get(0));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("read retry batch status", e);
    }
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id,
      String terminalError,
      int totalAttempts,
      @Nullable Long expectedClaimSeq,
      @Nullable Long childRunTimeMs) {

    return ctx.timedStoreOperation(
        "mark_failed_terminal",
        () -> {
          try {
            return markJobFailedTerminalFromStatus(
                id,
                terminalError,
                totalAttempts,
                JobStatus.RUNNING,
                expectedClaimSeq,
                childRunTimeMs);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("mark job failed terminal", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean lockExpectedQueueStatus(UUID id, JobStatus expected) {
    return lockExpectedQueueClaim(id, expected) != null;
  }

  private Object[] lockExpectedQueueClaim(UUID id, JobStatus expected) {
    // The terminal cancel path deletes any live queue row after updating the cold row. Lock the
    // expected hot row first so this multi-statement path preserves CAS semantics inside the
    // method transaction: either this caller owns the expected status, or it reports a miss.
    // language=MySQL
    String gateSql =
        """
        SELECT picked_by, claim_seq
        FROM scheduler_job_queue
        WHERE job_id = ? AND status = ?
        FOR UPDATE
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), gateSql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .setParameter(2, expected.name())
            .getResultList();
    return rows.isEmpty() ? null : rows.get(0);
  }

  @Override
  public boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    return ctx.timedStoreOperation(
        "cancel_running_job",
        () -> {
          try {
            Object[] claim = lockExpectedQueueClaim(id, JobStatus.RUNNING);
            return claim != null && doCancelJob(id, keyHeldUntil, claim);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("cancel running job", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return reservations.releaseBusinessKeyHold(jobId, claimSeq);
  }

  @Override
  public boolean cancelJob(UUID id) {
    return ctx.timedStoreOperation(
        "cancel_job",
        () -> {
          try {
            // Match the queue-then-job lock order of cancelRunningJob and the fenced state writes.
            if (NativeQueries.create(
                    ctx.em(), "SELECT 1 FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE")
                .setParameter(1, UuidByteArrayConverter.toBytes(id))
                .getResultList()
                .isEmpty()) {
              return false;
            }
            return doCancelJob(id);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("cancel job", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  private boolean doCancelJob(UUID id) {
    return doCancelJob(id, null, null);
  }

  private boolean doCancelJob(UUID id, @Nullable Instant keyHeldUntil, Object[] claim) {
    // language=MySQL
    String cancelNonRecurringSql =
        """
        UPDATE scheduler_job c
        JOIN scheduler_job_queue q ON q.job_id = c.job_id
        SET c.row_version = c.row_version + 1, c.terminal_status = 'CANCELED',
            c.claim_seq = q.claim_seq,
              c.canceled_claim_seq = CASE WHEN q.status = 'RUNNING' THEN q.claim_seq ELSE NULL END,
            c.terminated_at = NOW(3),
            c.execution_start_time =
                CASE WHEN q.status = 'RUNNING'
                     THEN COALESCE(c.execution_start_time, q.picked_at, NOW(3))
                     ELSE c.execution_start_time END,
            c.execution_end_time =
                CASE WHEN q.status = 'RUNNING' THEN NOW(3) ELSE c.execution_end_time END,
            c.execution_duration_ms =
                CASE WHEN q.status = 'RUNNING'
                     THEN GREATEST(
                         0,
                         TIMESTAMPDIFF(
                             MICROSECOND,
                             COALESCE(c.execution_start_time, q.picked_at, NOW(3)),
                             NOW(3)) DIV 1000)
                     ELSE c.execution_duration_ms END
        WHERE c.job_id = ? AND c.job_type <> 'RECURRING' AND c.terminal_status IS NULL
          AND q.status IN ('PENDING','RUNNING','PAUSED','WAITING')
        """;
    int nonRecurringUpdated =
        NativeQueries.create(ctx.em(), cancelNonRecurringSql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (nonRecurringUpdated > 0) {
      // language=MySQL
      String deleteHotSql =
          """
          DELETE FROM scheduler_job_queue
          WHERE job_id = ? AND status IN ('PENDING','RUNNING','PAUSED','WAITING')
          """;
      return transitions.finishCancel(deleteHotSql, id, keyHeldUntil, claim);
    }

    // Recurring masters live in scheduler_recurring_job, not scheduler_job, so a job missing
    // from the hot queue with no terminal row is either a terminal-only survivor (no-op) or a
    // missing id. Either way, the cancel is a no-op here; recurring cancel routes through
    // RecurringJobStore.cancelRecurringAndArchive.
    return false;
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    try {
      return reset.reset(id);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("reset failed to pending", e);
    }
  }

  @Override
  public int resetFailedToPending(List<UUID> ids) {
    return reset.reset(ids);
  }

  @Override
  public void reserveRetry(String businessKey, UUID id) {
    reservations.insertReservation(businessKey, id, MysqlBusinessKeyReservations.OWNER_TABLE_QUEUE);
  }

  @Override
  public boolean lockOpenRetryBatch(UUID batchId) {
    List<?> parents =
        NativeQueries.create(
                ctx.em(),
                """
                SELECT status FROM scheduler_job_queue
                WHERE job_id = ? FOR UPDATE
                """)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (parents.isEmpty() || !List.of("PENDING", "PAUSED").contains(parents.get(0))) {
      return false;
    }
    String sql =
        """
        SELECT completion_processed FROM scheduler_batch
        WHERE batch_id = ? FOR UPDATE
        """;
    List<?> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (rows.isEmpty()) {
      return false;
    }
    Object processed = rows.get(0);
    return Boolean.FALSE.equals(processed)
        || processed instanceof Number number && number.intValue() == 0;
  }

  @Override
  public void pauseRetriedChildren(UUID batchId, List<UUID> ids) {
    // The reset already owns these child hot rows and has locked the parent and batch.
    List<?> parents =
        NativeQueries.create(
                ctx.em(),
                """
                SELECT status FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE
                """)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (parents.isEmpty() || !"PAUSED".equals(parents.get(0))) {
      return;
    }
    String placeholders = String.join(", ", Collections.nCopies(ids.size(), "?"));
    String selectionSql =
        """
        SELECT job_id FROM scheduler_job
        WHERE job_id IN (%s) AND depends_on = ?
        """
            .formatted(placeholders);
    List<?> childIds =
        bindIds(selectionSql, ids)
            .setParameter(ids.size() + 1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (childIds.isEmpty()) {
      return;
    }
    String updateSql =
        """
        UPDATE scheduler_job_queue SET status = 'PAUSED', paused_from_status = 'PENDING', version = version + 1
        WHERE job_id IN (%s)
        """
            .formatted(String.join(", ", Collections.nCopies(childIds.size(), "?")));
    var update = NativeQueries.create(ctx.em(), updateSql);
    for (int i = 0; i < childIds.size(); i++) {
      update.setParameter(i + 1, childIds.get(i));
    }
    update.executeUpdate();
  }

  @Override
  public void decrementRetryFailures(UUID batchId, int count, long durationMs) {
    String sql =
        """
        UPDATE scheduler_batch SET failed_items = GREATEST(0, failed_items - ?),
        child_run_time_ms = GREATEST(0, child_run_time_ms - ?)
        WHERE batch_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, count)
        .setParameter(2, durationMs)
        .setParameter(3, UuidByteArrayConverter.toBytes(batchId))
        .executeUpdate();
  }

  private Query bindIds(String sql, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql);
    for (int i = 0; i < ids.size(); i++) {
      query.setParameter(i + 1, UuidByteArrayConverter.toBytes(ids.get(i)));
    }
    return query;
  }

  @Override
  public boolean markJobFailedTerminalFromStatus(
      UUID id,
      String terminalError,
      Integer totalAttempts,
      JobStatus expectedStatus,
      @Nullable Long expectedClaimSeq,
      @Nullable Long childRunTimeMs) {

    String duration =
        childRunTimeMs != null
            ? "?"
            : """
            CASE WHEN q.status = 'RUNNING'
                 THEN GREATEST(
                     0,
                     TIMESTAMPDIFF(
                         MICROSECOND,
                         COALESCE(c.execution_start_time, q.picked_at, NOW(3)),
                         NOW(3)) DIV 1000)
                 ELSE c.execution_duration_ms END
            """;
    String attemptsExpression = totalAttempts == null ? "q.attempts" : "?";
    // language=MySQL
    String updateColdSql =
        """
        UPDATE scheduler_job c
        JOIN scheduler_job_queue q ON q.job_id = c.job_id
        SET c.row_version = c.row_version + 1, c.terminal_status = 'FAILED',
            c.claim_seq = q.claim_seq,
            c.terminal_error = ?,
            c.total_attempts = %s,
            c.terminated_at = NOW(3),
            c.execution_start_time =
                CASE WHEN q.status = 'RUNNING'
                     THEN COALESCE(c.execution_start_time, q.picked_at, NOW(3))
                     ELSE c.execution_start_time END,
            c.execution_end_time =
                CASE WHEN q.status = 'RUNNING' THEN NOW(3) ELSE c.execution_end_time END,
            c.execution_duration_ms =
                %s
        WHERE c.job_id = ? AND c.terminal_status IS NULL AND q.status = ?
        """
                .formatted(attemptsExpression, duration)
            + (expectedClaimSeq == null ? "" : " AND q.claim_seq = ?");
    return transitions.fail(
        updateColdSql,
        id,
        terminalError,
        totalAttempts,
        expectedStatus,
        expectedClaimSeq,
        childRunTimeMs);
  }

  private boolean doMarkTerminalSuccessWithResult(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {

    // language=MySQL
    String sql =
        """
        UPDATE scheduler_job c
        JOIN scheduler_job_queue q ON q.job_id = c.job_id
        SET c.row_version = c.row_version + 1, c.terminal_status = 'SUCCEEDED',
            c.claim_seq = q.claim_seq,
            c.job_result = ?, c.result_type = ?,
            c.execution_start_time = ?, c.execution_end_time = ?,
            c.execution_duration_ms = ?, c.queue_wait_ms = ?,
            c.total_attempts = q.attempts, c.terminated_at = NOW(3)
        WHERE c.job_id = ? AND c.terminal_status IS NULL
          AND q.status = 'RUNNING'
        """;
    return transitions.succeed(
        sql, id, resultJson, resultType, start, end, durationMs, queueWaitMs);
  }

  private boolean doMarkTerminalSuccessMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {

    // language=MySQL
    String sql =
        """
        UPDATE scheduler_job c
        JOIN scheduler_job_queue q ON q.job_id = c.job_id
        SET c.row_version = c.row_version + 1, c.terminal_status = 'SUCCEEDED',
            c.claim_seq = q.claim_seq,
            c.execution_start_time = ?, c.execution_end_time = ?,
            c.execution_duration_ms = ?, c.queue_wait_ms = ?,
            c.total_attempts = q.attempts, c.terminated_at = NOW(3)
        WHERE c.job_id = ? AND c.terminal_status IS NULL
          AND q.status = 'RUNNING'
        """;
    return transitions.succeedMinimal(sql, id, start, end, durationMs, queueWaitMs);
  }

  @Override
  public void deleteQueueReservation(UUID id) {
    reservations.deleteReservationByOwner(id, OWNER_TABLE_QUEUE);
  }

  @Override
  public void holdReservation(UUID id, Instant heldUntil, String owner, long claimSeq) {
    reservations.holdReservation(id, heldUntil, owner, claimSeq);
  }

  @Override
  public void incrementFailedBatch(UUID batchId) {
    batches.incrementFailedAtomic(batchId, 0L);
  }

  @Override
  public void deleteHotRowAndReservationAfterSuccess(UUID id) {
    // language=MySQL
    String sql =
        """
        DELETE q, br FROM scheduler_job_queue q
        LEFT JOIN scheduler_business_key_reservation br
          ON br.owner_job_id = q.job_id AND br.owner_table = 'QUEUE'
        WHERE q.job_id = ? AND q.status = 'RUNNING'
        """;
    int deleted =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (deleted == 0) {
      throw new IllegalStateException(
          "terminal success updated cold row but failed to remove hot row for job " + id);
    }
  }
}
