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

import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import jakarta.persistence.Query;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlAttemptIncrement;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlFailedJobReset;
import run.ratchet.store.sql.SqlTerminalTransitions;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;

final class SqlserverJobTerminalOperations
    implements SqlTerminalTransitions.NativeTransitions, SqlFailedJobReset.BatchAndReservations {

  // Compare at the precision of the persisted timestamps before flooring the elapsed milliseconds.
  private static final String RUNNING_DURATION =
      """
      CASE WHEN q.status = 'RUNNING'
           THEN CASE WHEN elapsed.milliseconds < 0 THEN 0 ELSE elapsed.milliseconds END
           ELSE c.execution_duration_ms END
      """;
  private static final String RUNNING_TERMINAL_TIMING =
      """
      terminated_at = clock.ended_at,
      execution_start_time =
          CASE WHEN q.status = 'RUNNING' THEN timing.started_at ELSE c.execution_start_time END,
      execution_end_time =
          CASE WHEN q.status = 'RUNNING' THEN clock.ended_at ELSE c.execution_end_time END,
      execution_duration_ms =
          %s
      FROM scheduler_job c JOIN scheduler_job_queue q ON q.job_id = c.job_id
      CROSS APPLY (VALUES (CAST(SYSUTCDATETIME() AS DATETIME2(6)))) clock(ended_at)
      CROSS APPLY (VALUES (COALESCE(c.execution_start_time, q.picked_at, clock.ended_at))) timing(started_at)
      CROSS APPLY (VALUES (DATEDIFF_BIG(MICROSECOND, timing.started_at, clock.ended_at) / 1000)) elapsed(milliseconds)
      """;

  private final SqlTerminalTransitions transitions;
  private final SqlFailedJobReset reset;
  private static final SqlFailedJobReset.Statements RESET =
      new SqlFailedJobReset.Statements(
          """
          SELECT terminal_status, job_type, priority, business_key, timeout_sec, max_retries,
                 execution_target, claim_seq, depends_on, execution_duration_ms
          FROM scheduler_job WITH (UPDLOCK, ROWLOCK)
          WHERE job_id = ?
          """,
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          VALUES (?, 'PENDING', ?, ?, DATEADD(MICROSECOND, -1, SYSUTCDATETIME()), ?, ?, ?, 0, 0,
                  SYSUTCDATETIME(), ?, ?)
          """,
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          SELECT job_id, 'PENDING', job_type, priority,
                 DATEADD(MICROSECOND, -1, SYSUTCDATETIME()), business_key,
                 timeout_sec, max_retries, 0, 0, SYSUTCDATETIME(), execution_target, claim_seq
          FROM scheduler_job
          WHERE job_id IN (%s)
          """,
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          SELECT business_key, job_id, 'QUEUE', SYSUTCDATETIME()
          FROM scheduler_job
          WHERE business_key IS NOT NULL AND job_id IN (%s)
          """);
  private static final String LIVE_STATUS =
      """
      UPDATE scheduler_job_queue
      SET status = ?, %supdated_at = SYSUTCDATETIME(), version = version + 1
      WHERE job_id = ?%s
      """;
  private static final String RESCHEDULE =
      """
      UPDATE scheduler_job_queue
      SET status = '%s', paused_from_status = %s,
          last_error = ?, scheduled_time = ?%s,
          picked_by = NULL, picked_at = NULL, updated_at = SYSUTCDATETIME(), version = version + %d
      WHERE job_id = ? AND %s%s
      """;
  private static final SqlAttemptIncrement INCREMENT =
      SqlAttemptIncrement.returning(
          """
          UPDATE scheduler_job_queue
          SET attempts = attempts + 1, updated_at = SYSUTCDATETIME(), version = version + 1
          OUTPUT inserted.attempts
          WHERE job_id = ? AND status IN ('RUNNING', 'WAITING')%s%s
          """);

  private final SqlserverStoreContext ctx;
  private final SqlserverBusinessKeyReservations reservations;
  private final SqlserverBatchOperations batches;

  SqlserverJobTerminalOperations(
      SqlserverStoreContext ctx,
      SqlserverBusinessKeyReservations reservations,
      SqlserverBatchOperations batches) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.batches = batches;
    this.reset = new SqlFailedJobReset(ctx, SqlDialectCodec.SQLSERVER, RESET, this);
    this.transitions =
        new SqlTerminalTransitions(
            ctx, SqlDialectCodec.SQLSERVER, this, LIVE_STATUS, RESCHEDULE, INCREMENT);
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    ctx.timedStoreOperation(
        "update_status",
        () -> {
          return transitions.updateJobStatus(id, status, errorMessage);
        },
        updated -> updated > 0 ? "updated" : "miss");
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return ctx.timedStoreOperation(
        "compare_and_swap_status",
        () -> {
          return transitions.compareAndSwapStatus(id, expected, newStatus, error);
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
        () ->
            doMarkTerminalSuccessWithResult(
                id, resultJson, resultType, start, end, durationMs, queueWaitMs),
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return ctx.timedStoreOperation(
        "mark_succeeded_minimal",
        () -> doMarkTerminalSuccessMinimal(id, start, end, durationMs, queueWaitMs),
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
    boolean succeeded =
        markJobSucceeded(jobId, resultJson, resultType, start, end, durationMs, queueWaitMs);
    if (succeeded) {
      try {
        batches.incrementCompletedAtomic(
            batchId, JobCompletionPlan.batchContributionMs(durationMs));
      } catch (RuntimeException e) {
        throw ctx.translateTransientStoreException(
            "increment completed batch after job success", e);
      }
    }
    return succeeded;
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

  static boolean retryIntoPausedBatch(SqlserverStoreContext ctx, UUID id) {
    // Lock the parent before releasing the child, serializing with batch pause/resume sweeps.
    // language=SQL Server
    String sql =
        """
        SELECT status FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK)
        WHERE job_id = (
          SELECT depends_on FROM scheduler_job WHERE job_id = ? AND job_type = 'BATCH_CHILD')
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
        () ->
            markJobFailedTerminalFromStatus(
                id,
                terminalError,
                totalAttempts,
                JobStatus.RUNNING,
                expectedClaimSeq,
                childRunTimeMs),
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
    // language=SQL Server
    String gateSql =
        """
        SELECT picked_by, claim_seq
        FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK)
        WHERE job_id = ? AND status = ?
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
            // Lock the queue row before the job row, the order of cancelRunningJob, the terminal
            // writes, delete and save.
            if (NativeQueries.create(
                    ctx.em(),
                    "SELECT 1 FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK) WHERE job_id = ?")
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
    try {
      // language=SQL Server
      String selectSql =
          """
          SELECT terminal_status
          FROM scheduler_job WITH (UPDLOCK, ROWLOCK)
          WHERE job_id = ?
          """;
      @SuppressWarnings("unchecked")
      List<Object> rows =
          NativeQueries.create(ctx.em(), selectSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .getResultList();
      if (rows.isEmpty()) {
        return false;
      }
      String existingTerminal = (String) rows.get(0);
      if (existingTerminal != null) {
        return false;
      }
      // Recurring masters live in scheduler_recurring_job — cancel-by-id of a recurring master
      // routes through RecurringJobStore.cancelRecurringAndArchive, not through here.
      // language=SQL Server
      String deleteHotSql =
          """
          DELETE FROM scheduler_job_queue
          WHERE job_id = ? AND status IN ('PENDING','RUNNING','PAUSED','WAITING')
          """;
      // language=SQL Server
      String updateColdSql =
          """
          UPDATE c
          SET row_version = row_version + 1, terminal_status = 'CANCELED',
              claim_seq = q.claim_seq,
              canceled_claim_seq = CASE WHEN q.status = 'RUNNING' THEN q.claim_seq ELSE NULL END,
              %s
          WHERE c.job_id = ?
            AND c.terminal_status IS NULL
            AND q.status IN ('PENDING','RUNNING','PAUSED','WAITING')
          """
              .formatted(RUNNING_TERMINAL_TIMING.formatted(RUNNING_DURATION));
      int coldUpdated =
          NativeQueries.create(ctx.em(), updateColdSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .executeUpdate();
      if (coldUpdated == 0) {
        return false;
      }
      return transitions.finishCancel(deleteHotSql, id, keyHeldUntil, claim);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cancel job", e);
    }
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    try {
      return reset.reset(id);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("reset failed job to pending", e);
    }
  }

  @Override
  public int resetFailedToPending(List<UUID> ids) {
    return reset.reset(ids);
  }

  @Override
  public void reserveRetry(String businessKey, UUID id) {
    reservations.insertReservation(
        businessKey, id, SqlserverBusinessKeyReservations.OWNER_TABLE_QUEUE);
  }

  @Override
  public boolean lockOpenRetryBatch(UUID batchId) {
    List<?> parents =
        NativeQueries.create(
                ctx.em(),
                """
                SELECT status FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK)
                WHERE job_id = ?
                """)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (parents.isEmpty() || !List.of("PENDING", "PAUSED").contains(parents.get(0))) {
      return false;
    }
    String sql =
        """
        SELECT completion_processed FROM scheduler_batch WITH (UPDLOCK, ROWLOCK)
        WHERE batch_id = ?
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
                SELECT status FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK) WHERE job_id = ?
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
               UPDATE scheduler_batch SET failed_items = CASE WHEN failed_items > ? THEN failed_items - ? ELSE 0 END,
        child_run_time_ms = CASE WHEN child_run_time_ms > ? THEN child_run_time_ms - ? ELSE 0 END
               WHERE batch_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, count)
        .setParameter(2, count)
        .setParameter(3, durationMs)
        .setParameter(4, durationMs)
        .setParameter(5, UuidByteArrayConverter.toBytes(batchId))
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

    String attemptsExpression = totalAttempts == null ? "q.attempts" : "?";
    // language=SQL Server
    String updateColdSql =
        """
        UPDATE c
        SET row_version = row_version + 1, terminal_status = 'FAILED',
            claim_seq = q.claim_seq,
            terminal_error = ?,
            total_attempts = %s,
            %s
        WHERE c.job_id = ?
          AND c.terminal_status IS NULL AND q.status = ?
        """
                .formatted(
                    attemptsExpression,
                    RUNNING_TERMINAL_TIMING.formatted(
                        childRunTimeMs == null ? RUNNING_DURATION : "?"))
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

    // language=SQL Server
    String sql =
        """
        UPDATE c
        SET row_version = row_version + 1, terminal_status = 'SUCCEEDED',
            claim_seq = q.claim_seq,
            job_result = ?, result_type = ?,
            execution_start_time = ?, execution_end_time = ?,
            execution_duration_ms = ?, queue_wait_ms = ?,
            total_attempts = q.attempts, terminated_at = SYSUTCDATETIME()
        FROM scheduler_job c JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE c.job_id = ?
          AND c.terminal_status IS NULL AND q.status = 'RUNNING'
        """;
    return transitions.succeed(
        sql, id, resultJson, resultType, start, end, durationMs, queueWaitMs);
  }

  private boolean doMarkTerminalSuccessMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {

    // language=SQL Server
    String sql =
        """
        UPDATE c
        SET row_version = row_version + 1, terminal_status = 'SUCCEEDED',
            claim_seq = q.claim_seq,
            execution_start_time = ?, execution_end_time = ?,
            execution_duration_ms = ?, queue_wait_ms = ?,
            total_attempts = q.attempts, terminated_at = SYSUTCDATETIME()
        FROM scheduler_job c JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE c.job_id = ?
          AND c.terminal_status IS NULL AND q.status = 'RUNNING'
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
    // language=SQL Server
    String sql = "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = 'RUNNING'";
    int deleted =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (deleted == 0) {
      throw new IllegalStateException(
          "terminal success updated cold row but failed to remove hot row for job " + id);
    }
    reservations.deleteReservationByOwner(id, OWNER_TABLE_QUEUE);
  }
}
