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

import jakarta.persistence.NoResultException;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.sql.SqlJobLifecycleOperations;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.ClaimFence;

/*
 * Keep terminal transitions dialect-local until a shared helper can preserve each backend's
 * SQL shape explicitly. These methods mirror MySQL conceptually, but SQL Server uses
 * SYSUTCDATETIME() and UPDATE ... FROM semantics. UUID columns are BINARY(16), so ids bind as
 * canonical bytes via UuidByteArrayConverter.toBytes.
 */
final class SqlserverJobTerminalOperations implements SqlJobLifecycleOperations.Terminal {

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
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    ctx.timedStoreOperation(
        "update_status",
        () -> {
          if (SqlserverJobRowMapper.isLiveStatus(status)) {
            // language=SQL Server
            String sql =
                """
                UPDATE scheduler_job_queue
                SET status = ?, last_error = ?, updated_at = SYSUTCDATETIME(), version = version + 1
                WHERE job_id = ?
                """;
            return ctx.em()
                .createNativeQuery(sql)
                .setParameter(1, status.name())
                .setParameter(2, errorMessage)
                .setParameter(3, UuidByteArrayConverter.toBytes(id))
                .executeUpdate();
          }
          if (status == JobStatus.CANCELED) {
            return cancelJob(id) ? 1 : 0;
          }
          if (status == JobStatus.FAILED) {
            return markJobFailedTerminal(id, errorMessage, 0, null) ? 1 : 0;
          }
          if (status == JobStatus.SUCCEEDED) {
            return markJobSucceededMinimal(id, null, null, null, null) ? 1 : 0;
          }
          throw new IllegalArgumentException("Unsupported status target: " + status);
        },
        updated -> updated > 0 ? "updated" : "miss");
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return ctx.timedStoreOperation(
        "compare_and_swap_status",
        () -> {
          if (!SqlserverJobRowMapper.isLiveStatus(expected)) {
            throw new IllegalArgumentException(
                "compareAndSwapStatus expected must be a live status; got " + expected);
          }
          if (SqlserverJobRowMapper.isLiveStatus(newStatus)) {
            // language=SQL Server
            String sql =
                """
                UPDATE scheduler_job_queue
                SET status = ?, last_error = ?, updated_at = SYSUTCDATETIME(), version = version + 1
                WHERE job_id = ? AND status = ?
                """;
            return ctx.em()
                    .createNativeQuery(sql)
                    .setParameter(1, newStatus.name())
                    .setParameter(2, error)
                    .setParameter(3, UuidByteArrayConverter.toBytes(id))
                    .setParameter(4, expected.name())
                    .executeUpdate()
                > 0;
          }
          if (newStatus == JobStatus.CANCELED) {
            return lockExpectedQueueStatusForTerminalCas(id, expected) && cancelJob(id);
          }
          if (newStatus == JobStatus.FAILED) {
            if (expected != JobStatus.RUNNING && expected != JobStatus.WAITING) {
              return false;
            }
            return markJobFailedTerminalFromStatus(id, error, null, expected, null);
          }
          throw new IllegalArgumentException("Unsupported CAS target newStatus: " + newStatus);
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    // language=SQL Server
    String sql =
        """
        UPDATE scheduler_job_queue
        SET attempts = attempts + 1, updated_at = SYSUTCDATETIME(), version = version + 1
        OUTPUT inserted.attempts
        WHERE job_id = ? AND status IN ('RUNNING', 'WAITING')%s%s
        """
            .formatted(
                expectedClaimSeq == null ? "" : " AND claim_seq = ?",
                expectedAttempts == null ? "" : " AND attempts = ?");
    return ctx.timedStoreOperation(
        "increment_retry_attempt",
        () -> {
          try {
            Query query =
                ClaimFence.bind(
                    ctx.em().createNativeQuery(sql), expectedClaimSeq, expectedAttempts, 2);
            Object result =
                query.setParameter(1, UuidByteArrayConverter.toBytes(id)).getSingleResult();
            return ((Number) result).intValue();
          } catch (NoResultException e) {
            return -1;
          }
        },
        attempts -> attempts > 0 ? "updated" : "miss");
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
        batches.incrementCompletedAtomic(batchId);
      } catch (RuntimeException e) {
        throw ctx.translateTransientStoreException(
            "increment completed batch after job success", e);
      }
    }
    return succeeded;
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    return reschedule(id, error, newScheduledTime, attempts, expectedClaimSeq, false, null);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    return reschedule(id, error, scheduledTime, expectedAttempts + 1, null, false, expectedVersion);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return reschedule(id, reason, scheduledTime, expectedAttempts, claimSeq, true, null);
  }

  private boolean reschedule(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq,
      boolean release,
      @Nullable Integer waitingVersion) {
    boolean paused = retryIntoPausedBatch(ctx, id);
    // language=SQL Server
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = '%s', paused_from_status = %s,
            last_error = ?, scheduled_time = ?%s,
            picked_by = NULL, picked_at = NULL, updated_at = SYSUTCDATETIME(), version = version + 1
        WHERE job_id = ? AND %s%s
        """
            .formatted(
                paused ? "PAUSED" : "PENDING",
                paused ? "'PENDING'" : "NULL",
                release ? "" : ", attempts = ?",
                waitingVersion != null
                    ? "status = 'WAITING' AND attempts = ? AND version = ?"
                    : release ? "status = 'RUNNING'" : "status IN ('RUNNING', 'WAITING')",
                release
                    ? " AND claim_seq = ? AND attempts = ?"
                    : expectedClaimSeq == null ? "" : " AND claim_seq = ?");
    return ctx.timedStoreOperation(
            release ? "release_claim" : "schedule_retry",
            () ->
                bindReschedule(sql, release, attempts, expectedClaimSeq, waitingVersion)
                    .setParameter(1, error)
                    .setParameter(2, Timestamp.from(newScheduledTime))
                    .setParameter(release ? 3 : 4, UuidByteArrayConverter.toBytes(id))
                    .executeUpdate(),
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  private Query bindReschedule(
      String sql,
      boolean release,
      int attempts,
      @Nullable Long expectedClaimSeq,
      @Nullable Integer waitingVersion) {
    Query query = ctx.em().createNativeQuery(sql);
    if (waitingVersion != null) {
      return query
          .setParameter(3, attempts)
          .setParameter(5, attempts - 1)
          .setParameter(6, waitingVersion);
    }
    if (release) {
      return query.setParameter(4, expectedClaimSeq).setParameter(5, attempts);
    }
    return ClaimFence.bind(query.setParameter(3, attempts), expectedClaimSeq, 5);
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
          ctx.em()
              .createNativeQuery(sql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .getResultList();
      return !parents.isEmpty() && "PAUSED".equals(parents.get(0));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("read retry batch status", e);
    }
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id, String terminalError, int totalAttempts, @Nullable Long expectedClaimSeq) {

    return ctx.timedStoreOperation(
        "mark_failed_terminal",
        () ->
            markJobFailedTerminalFromStatus(
                id, terminalError, totalAttempts, JobStatus.RUNNING, expectedClaimSeq),
        updated -> updated ? "updated" : "miss");
  }

  private boolean lockExpectedQueueStatusForTerminalCas(UUID id, JobStatus expected) {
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
        ctx.em()
            .createNativeQuery(gateSql)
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
            if (ctx.em()
                .createNativeQuery(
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
          ctx.em()
              .createNativeQuery(selectSql)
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
              canceled_claim_seq = CASE WHEN q.status = 'RUNNING' THEN q.claim_seq ELSE NULL END,
              terminated_at = SYSUTCDATETIME(),
              execution_start_time =
                  CASE WHEN q.status = 'RUNNING'
                       THEN COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME())
                       ELSE c.execution_start_time END,
              execution_end_time =
                  CASE WHEN q.status = 'RUNNING'
                       THEN SYSUTCDATETIME()
                       ELSE c.execution_end_time END,
              execution_duration_ms =
                  CASE WHEN q.status = 'RUNNING'
                       THEN CASE WHEN DATEDIFF_BIG(
                                   MILLISECOND,
                                   COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME()),
                                   SYSUTCDATETIME()) < 0
                            THEN 0
                            ELSE DATEDIFF_BIG(
                                   MILLISECOND,
                                   COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME()),
                                   SYSUTCDATETIME()) END
                       ELSE c.execution_duration_ms END
          FROM scheduler_job c JOIN scheduler_job_queue q ON q.job_id = c.job_id
          WHERE c.job_id = ?
            AND c.terminal_status IS NULL
            AND q.status IN ('PENDING','RUNNING','PAUSED','WAITING')
          """;
      int coldUpdated =
          ctx.em()
              .createNativeQuery(updateColdSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .executeUpdate();
      if (coldUpdated == 0) {
        return false;
      }
      int hotDeleted =
          ctx.em()
              .createNativeQuery(deleteHotSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .executeUpdate();
      if (hotDeleted == 0) {
        throw new IllegalStateException(
            "cancel updated cold row but did not remove hot row for job " + id);
      }

      var batchRows =
          ctx.em()
              .createNativeQuery(
                  "SELECT depends_on FROM scheduler_job WHERE job_id = ? AND job_type ="
                      + " 'BATCH_CHILD'")
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .getResultList();
      if (!batchRows.isEmpty() && batchRows.get(0) != null) {
        batches.incrementFailedAtomic(SqlserverJobRowMapper.uuidOrNull(batchRows.get(0)));
      }
      if (keyHeldUntil == null) {
        reservations.deleteReservationByOwner(id);
      } else {
        reservations.holdReservation(
            id, keyHeldUntil, (String) claim[0], ((Number) claim[1]).longValue());
      }
      return coldUpdated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cancel job", e);
    }
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    try {
      // language=SQL Server
      String selectSql =
          """
          SELECT terminal_status, job_type, priority, business_key, timeout_sec, max_retries,
                 execution_target, claim_seq, depends_on
          FROM scheduler_job WITH (UPDLOCK, ROWLOCK)
          WHERE job_id = ?
          """;
      @SuppressWarnings("unchecked")
      List<Object[]> rows =
          ctx.em()
              .createNativeQuery(selectSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(id))
              .getResultList();
      if (rows.isEmpty()) {
        return false;
      }
      Object[] row = rows.get(0);
      String terminal = (String) row[0];
      if (!"FAILED".equals(terminal)) {
        return false;
      }
      String jobType = (String) row[1];
      if ("BATCH_PARENT".equals(jobType)) {
        return false;
      }
      UUID batchId =
          "BATCH_CHILD".equals(jobType) ? SqlserverJobRowMapper.uuidOrNull(row[8]) : null;
      if ("BATCH_CHILD".equals(jobType) && (batchId == null || !lockOpenRetryBatch(batchId))) {
        return false;
      }
      int priority = ((Number) row[2]).intValue();
      String businessKey = (String) row[3];
      int timeoutSec = ((Number) row[4]).intValue();
      int maxRetries = ((Number) row[5]).intValue();
      String executionTarget = (String) row[6];
      long claimSeq = ((Number) row[7]).longValue();

      // language=SQL Server
      String clearTerminalSql =
          """
          UPDATE scheduler_job
          SET row_version = row_version + 1, terminal_status = NULL, canceled_claim_seq = NULL, completion_token = NULL, terminal_error = NULL,
              job_result = NULL, result_type = NULL,
              execution_start_time = NULL, execution_end_time = NULL,
              execution_duration_ms = NULL, queue_wait_ms = NULL,
              total_attempts = NULL, terminated_at = NULL
          WHERE job_id = ? AND terminal_status = 'FAILED'
          """;
      ctx.em()
          .createNativeQuery(clearTerminalSql)
          .setParameter(1, UuidByteArrayConverter.toBytes(id))
          .executeUpdate();

      // SYSUTCDATETIME() ticks every few milliseconds on Linux and has seven fractional digits, so
      // storing it in DATETIME2(6) can round up past the clock. Back off one microsecond so the
      // reset job is due to a claim in the same tick.
      // language=SQL Server
      String insertHotSql =
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          VALUES (?, 'PENDING', ?, ?, DATEADD(MICROSECOND, -1, SYSUTCDATETIME()), ?, ?, ?, 0, 0,
                  SYSUTCDATETIME(), ?, ?)
          """;
      ctx.em()
          .createNativeQuery(insertHotSql)
          .setParameter(1, UuidByteArrayConverter.toBytes(id))
          .setParameter(2, jobType)
          .setParameter(3, priority)
          .setParameter(4, businessKey)
          .setParameter(5, timeoutSec)
          .setParameter(6, maxRetries)
          .setParameter(7, executionTarget)
          .setParameter(8, claimSeq)
          .executeUpdate();

      if (businessKey != null) {
        try {
          reservations.insertReservation(
              businessKey, id, SqlserverBusinessKeyReservations.OWNER_TABLE_QUEUE);
        } catch (RuntimeException e) {
          if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
            throw new RatchetTransientStoreException(
                "Cannot resurrect job " + id + ": business key already held", e);
          }
          throw e;
        }
      }
      if (batchId != null) {
        pauseRetriedChildren(batchId, List.of(id));
        decrementRetryFailures(batchId, 1);
      }
      return true;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("reset failed job to pending", e);
    }
  }

  @Override
  public int resetFailedToPending(List<UUID> ids) {
    if (ids.isEmpty()) {
      return 0;
    }
    try {
      String placeholders = "?,".repeat(ids.size() - 1) + "?";
      // language=SQL Server
      String clearTerminalSql =
          """
          UPDATE scheduler_job
          SET row_version = row_version + 1, terminal_status = NULL, canceled_claim_seq = NULL, completion_token = NULL, terminal_error = NULL,
              job_result = NULL, result_type = NULL,
              execution_start_time = NULL, execution_end_time = NULL,
              execution_duration_ms = NULL, queue_wait_ms = NULL,
              total_attempts = NULL, terminated_at = NULL
          WHERE terminal_status = 'FAILED' AND job_id IN (%s)
          """
              .formatted(placeholders);
      int cleared = bindIds(clearTerminalSql, ids).executeUpdate();
      requireCompleteBulkSelection(ids, cleared);

      // Lock each parent and batch before inserting hot rows: a batch cascade holding the
      // parent scans hot rows and must not wait on rows this reset has not committed.
      String batchSql =
          """
          SELECT depends_on, COUNT(*) FROM scheduler_job
          WHERE job_type = 'BATCH_CHILD' AND job_id IN (%s)
          GROUP BY depends_on ORDER BY depends_on
          """
              .formatted(placeholders);
      @SuppressWarnings("unchecked")
      List<Object[]> batchRows = bindIds(batchSql, ids).getResultList();
      for (Object[] batchRow : batchRows) {
        UUID batchId = SqlserverJobRowMapper.uuidOrNull(batchRow[0]);
        if (batchId == null || !lockOpenRetryBatch(batchId)) {
          throw new RatchetTransientStoreException(
              "Bulk retry selection changed concurrently: batch finished or missing");
        }
      }

      // Same one-microsecond back-off as the single-job reset above.
      // language=SQL Server
      String insertHotSql =
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          SELECT job_id, 'PENDING', job_type, priority,
                 DATEADD(MICROSECOND, -1, SYSUTCDATETIME()), business_key,
                 timeout_sec, max_retries, 0, 0, SYSUTCDATETIME(), execution_target, claim_seq
          FROM scheduler_job
          WHERE job_id IN (%s)
          """
              .formatted(placeholders);
      int inserted = bindIds(insertHotSql, ids).executeUpdate();
      if (inserted != ids.size()) {
        throw new IllegalStateException(
            "Bulk retry inserted " + inserted + " queue rows for " + ids.size() + " jobs");
      }

      // language=SQL Server
      String reserveSql =
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          SELECT business_key, job_id, 'QUEUE', SYSUTCDATETIME()
          FROM scheduler_job
          WHERE business_key IS NOT NULL AND job_id IN (%s)
          """
              .formatted(placeholders);
      bindIds(reserveSql, ids).executeUpdate();
      for (Object[] batchRow : batchRows) {
        pauseRetriedChildren(SqlserverJobRowMapper.uuidOrNull(batchRow[0]), ids);
        decrementRetryFailures(
            SqlserverJobRowMapper.uuidOrNull(batchRow[0]), ((Number) batchRow[1]).intValue());
      }
      return ids.size();
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Cannot bulk-resurrect jobs: business key already held", e);
      }
      throw ctx.translateTransientStoreException("bulk reset failed jobs to pending", e);
    }
  }

  private boolean lockOpenRetryBatch(UUID batchId) {
    List<?> parents =
        ctx.em()
            .createNativeQuery(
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
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList();
    if (rows.isEmpty()) {
      return false;
    }
    Object processed = rows.get(0);
    return Boolean.FALSE.equals(processed)
        || processed instanceof Number number && number.intValue() == 0;
  }

  private void pauseRetriedChildren(UUID batchId, List<UUID> ids) {
    // The reset already owns these child hot rows and has locked the parent and batch.
    List<?> parents =
        ctx.em()
            .createNativeQuery(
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
    var update = ctx.em().createNativeQuery(updateSql);
    for (int i = 0; i < childIds.size(); i++) {
      update.setParameter(i + 1, childIds.get(i));
    }
    update.executeUpdate();
  }

  private void decrementRetryFailures(UUID batchId, int count) {
    String sql =
        """
        UPDATE scheduler_batch SET failed_items = CASE WHEN failed_items > ? THEN failed_items - ? ELSE 0 END
        WHERE batch_id = ?
        """;
    ctx.em()
        .createNativeQuery(sql)
        .setParameter(1, count)
        .setParameter(2, count)
        .setParameter(3, UuidByteArrayConverter.toBytes(batchId))
        .executeUpdate();
  }

  private Query bindIds(String sql, List<UUID> ids) {
    Query query = ctx.em().createNativeQuery(sql);
    for (int i = 0; i < ids.size(); i++) {
      query.setParameter(i + 1, UuidByteArrayConverter.toBytes(ids.get(i)));
    }
    return query;
  }

  private static void requireCompleteBulkSelection(List<UUID> ids, int cleared) {
    if (cleared != ids.size()) {
      throw new RatchetTransientStoreException(
          "Bulk retry selection changed concurrently: selected "
              + ids.size()
              + " jobs but reset "
              + cleared);
    }
  }

  private boolean markJobFailedTerminalFromStatus(
      UUID id,
      String terminalError,
      Integer totalAttempts,
      JobStatus expectedStatus,
      @Nullable Long expectedClaimSeq) {
    // Match the queue-then-job lock order of cancelRunningJob.
    if (lockExpectedQueueClaim(id, expectedStatus) == null) {
      return false;
    }

    String attemptsExpression = totalAttempts == null ? "q.attempts" : "?";
    // language=SQL Server
    String updateColdSql =
        """
        UPDATE c
        SET row_version = row_version + 1, terminal_status = 'FAILED',
            claim_seq = q.claim_seq,
            terminal_error = ?,
            total_attempts = %s,
            terminated_at = SYSUTCDATETIME(),
            execution_start_time =
                CASE WHEN q.status = 'RUNNING'
                     THEN COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME())
                     ELSE c.execution_start_time END,
            execution_end_time =
                CASE WHEN q.status = 'RUNNING'
                     THEN SYSUTCDATETIME()
                     ELSE c.execution_end_time END,
            execution_duration_ms =
                CASE WHEN q.status = 'RUNNING'
                     THEN CASE WHEN DATEDIFF_BIG(
                                 MILLISECOND,
                                 COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME()),
                                 SYSUTCDATETIME()) < 0
                          THEN 0
                          ELSE DATEDIFF_BIG(
                                 MILLISECOND,
                                 COALESCE(c.execution_start_time, q.picked_at, SYSUTCDATETIME()),
                                 SYSUTCDATETIME()) END
                     ELSE c.execution_duration_ms END
        FROM scheduler_job c JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE c.job_id = ?
          AND c.terminal_status IS NULL AND q.status = ?
        """
                .formatted(attemptsExpression)
            + (expectedClaimSeq == null ? "" : " AND q.claim_seq = ?");
    var query =
        ClaimFence.bind(
                ctx.em().createNativeQuery(updateColdSql),
                expectedClaimSeq,
                totalAttempts == null ? 4 : 5)
            .setParameter(1, terminalError);
    int parameter = 2;
    if (totalAttempts != null) {
      query.setParameter(parameter++, totalAttempts);
    }
    int coldUpdated =
        query
            .setParameter(parameter++, UuidByteArrayConverter.toBytes(id))
            .setParameter(parameter, expectedStatus.name())
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    // language=SQL Server
    String deleteHotSql =
        "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = ?"
            + (expectedClaimSeq == null ? "" : " AND claim_seq = ?");
    int hotDeleted =
        ClaimFence.bind(ctx.em().createNativeQuery(deleteHotSql), expectedClaimSeq, 3)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .setParameter(2, expectedStatus.name())
            .executeUpdate();
    if (hotDeleted == 0) {
      throw new IllegalStateException(
          "terminal failure updated cold row but did not remove hot row for job " + id);
    }
    reservations.deleteReservationByOwner(id);
    return true;
  }

  private boolean doMarkTerminalSuccessWithResult(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    // Match the queue-then-job lock order of cancelRunningJob.
    if (lockExpectedQueueClaim(id, JobStatus.RUNNING) == null) {
      return false;
    }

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
    int coldUpdated =
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, resultJson)
            .setParameter(2, resultType)
            .setParameter(3, start != null ? Timestamp.from(start) : null)
            .setParameter(4, end != null ? Timestamp.from(end) : null)
            .setParameter(5, durationMs)
            .setParameter(6, queueWaitMs)
            .setParameter(7, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    deleteHotRowAndReservationAfterSuccess(id);
    return true;
  }

  private boolean doMarkTerminalSuccessMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    // Match the queue-then-job lock order of cancelRunningJob.
    if (lockExpectedQueueClaim(id, JobStatus.RUNNING) == null) {
      return false;
    }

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
    int coldUpdated =
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, start != null ? Timestamp.from(start) : null)
            .setParameter(2, end != null ? Timestamp.from(end) : null)
            .setParameter(3, durationMs)
            .setParameter(4, queueWaitMs)
            .setParameter(5, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    deleteHotRowAndReservationAfterSuccess(id);
    return true;
  }

  private void deleteHotRowAndReservationAfterSuccess(UUID id) {
    // language=SQL Server
    String sql = "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = 'RUNNING'";
    int deleted =
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
    if (deleted == 0) {
      throw new IllegalStateException(
          "terminal success updated cold row but failed to remove hot row for job " + id);
    }
    reservations.deleteReservationByOwner(id);
  }
}
