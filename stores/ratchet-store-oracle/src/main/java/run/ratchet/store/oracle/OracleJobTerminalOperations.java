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
package run.ratchet.store.oracle;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.sql.SqlJobLifecycleOperations;
import run.ratchet.store.util.ClaimFence;

/*
 * Keep terminal transitions dialect-local until a shared helper can preserve each backend's
 * SQL shape explicitly. These methods mirror PostgreSQL conceptually, but Oracle binds UUIDs as
 * binary values, uses CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), JSON casts, and multi-table deletes differently.
 *
 * Oracle also keeps timing labels on terminal operations because these paths do more than one SQL
 * statement for hot/cold row moves and business-key cleanup. The labels make slow terminal
 * transitions distinguishable from ordinary write latency in store metrics.
 */
final class OracleJobTerminalOperations implements SqlJobLifecycleOperations.Terminal {

  private final OracleStoreContext ctx;
  private final OracleBusinessKeyReservations reservations;
  private final OracleBatchOperations batches;

  OracleJobTerminalOperations(
      OracleStoreContext ctx,
      OracleBusinessKeyReservations reservations,
      OracleBatchOperations batches) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.batches = batches;
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    ctx.timedStoreOperation(
        "update_status",
        () -> {
          try {
            if (OracleJobRowMapper.isLiveStatus(status)) {
              // language=Oracle
              String sql =
                  """
                  UPDATE scheduler_job_queue
                  SET status = ?, last_error = ?, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
                  WHERE job_id = ?
                  """;
              return ctx.em()
                  .createNativeQuery(sql)
                  .setParameter(1, status.name())
                  .setParameter(2, errorMessage)
                  .setParameter(3, UuidRawConverter.toBytes(id))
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
            if (!OracleJobRowMapper.isLiveStatus(expected)) {
              throw new IllegalArgumentException(
                  "compareAndSwapStatus expected must be a live status; got " + expected);
            }
            if (OracleJobRowMapper.isLiveStatus(newStatus)) {
              // language=Oracle
              String casSql =
                  """
                  UPDATE scheduler_job_queue
                  SET status = ?, last_error = ?, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
                  WHERE job_id = ? AND status = ?
                  """;
              return ctx.em()
                      .createNativeQuery(casSql)
                      .setParameter(1, newStatus.name())
                      .setParameter(2, error)
                      .setParameter(3, UuidRawConverter.toBytes(id))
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
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("compare-and-swap status", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    try {
      // language=Oracle
      String updateSql =
          """
          UPDATE scheduler_job_queue
          SET attempts = attempts + 1, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
          WHERE job_id = ? AND status IN ('RUNNING', 'WAITING')%s%s
          """
              .formatted(
                  expectedClaimSeq == null ? "" : " AND claim_seq = ?",
                  expectedAttempts == null ? "" : " AND attempts = ?");
      int updated =
          ctx.timedStoreOperation(
              "increment_retry_attempt",
              () -> {
                try {
                  Query query =
                      ClaimFence.bind(
                          ctx.em().createNativeQuery(updateSql),
                          expectedClaimSeq,
                          expectedAttempts,
                          2);
                  return query.setParameter(1, UuidRawConverter.toBytes(id)).executeUpdate();
                } catch (RuntimeException e) {
                  throw ctx.translateTransientStoreException("increment retry attempt", e);
                }
              },
              count -> count > 0 ? "updated" : "miss");
      if (updated == 0) {
        return -1;
      }
      // Oracle has no LAST_INSERT_ID; read the just-incremented value back within the same
      // REQUIRED transaction, which sees its own uncommitted write.
      // language=Oracle
      String selectSql = "SELECT attempts FROM scheduler_job_queue WHERE job_id = ?";
      Object result =
          ctx.em()
              .createNativeQuery(selectSql)
              .setParameter(1, UuidRawConverter.toBytes(id))
              .getSingleResult();
      return ((Number) result).intValue();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("increment retry attempt", e);
    }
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
        batches.incrementCompletedAtomic(batchId);
      }
      return succeeded;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("mark job succeeded and update batch", e);
    }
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
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = '%s', paused_from_status = %s,
            last_error = ?, scheduled_time = ?%s,
            picked_by = NULL, picked_at = NULL, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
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
            () -> {
              try {
                return bindReschedule(sql, release, attempts, expectedClaimSeq, waitingVersion)
                    .setParameter(1, error)
                    .setParameter(2, Timestamp.from(newScheduledTime))
                    .setParameter(release ? 3 : 4, UuidRawConverter.toBytes(id))
                    .executeUpdate();
              } catch (RuntimeException e) {
                throw ctx.translateTransientStoreException(
                    release ? "release claim" : "schedule job retry", e);
              }
            },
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

  static boolean retryIntoPausedBatch(OracleStoreContext ctx, UUID id) {
    // Lock the parent before releasing the child, serializing with batch pause/resume sweeps.
    // language=Oracle
    String sql =
        """
        SELECT status FROM scheduler_job_queue
        WHERE job_id = (
          SELECT depends_on FROM scheduler_job WHERE job_id = ? AND job_type = 'BATCH_CHILD')
        FOR UPDATE
        """;
    try {
      List<?> parents =
          ctx.em()
              .createNativeQuery(sql)
              .setParameter(1, UuidRawConverter.toBytes(id))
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
        () -> {
          try {
            return markJobFailedTerminalFromStatus(
                id, terminalError, totalAttempts, JobStatus.RUNNING, expectedClaimSeq);
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("mark job failed terminal", e);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  private boolean lockExpectedQueueStatusForTerminalCas(UUID id, JobStatus expected) {
    return lockExpectedQueueClaim(id, expected) != null;
  }

  private Object[] lockExpectedQueueClaim(UUID id, JobStatus expected) {
    // The terminal cancel path deletes any live queue row after updating the cold row. Lock the
    // expected hot row first so this multi-statement path preserves CAS semantics inside the
    // method transaction: either this caller owns the expected status, or it reports a miss.
    // language=Oracle
    String gateSql =
        """
        SELECT picked_by, claim_seq
        FROM scheduler_job_queue
        WHERE job_id = ? AND status = ?
        FOR UPDATE
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        ctx.em()
            .createNativeQuery(gateSql)
            .setParameter(1, UuidRawConverter.toBytes(id))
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
                .createNativeQuery("SELECT 1 FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE")
                .setParameter(1, UuidRawConverter.toBytes(id))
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

  // UTC wall-clock "now", session-time-zone independent (see store dialect notes).
  private static final String NOW_UTC = "CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)";

  /**
   * Elapsed whole milliseconds between two TIMESTAMP expressions. Oracle has no TIMESTAMPDIFF, so
   * the interval is decomposed with EXTRACT; TRUNC reproduces MySQL's integer {@code DIV 1000}.
   */
  private static String msBetween(String fromExpr, String toExpr) {
    String d = "(" + toExpr + " - " + fromExpr + ")";
    return "TRUNC(EXTRACT(DAY FROM "
        + d
        + ") * 86400000 + EXTRACT(HOUR FROM "
        + d
        + ") * 3600000 + EXTRACT(MINUTE FROM "
        + d
        + ") * 60000 + EXTRACT(SECOND FROM "
        + d
        + ") * 1000)";
  }

  /**
   * The execution-timing SET fragment shared by cancel and terminal-failure. Oracle has no
   * UPDATE..JOIN, so the queue-derived timing is computed in a correlated subquery against the
   * single matching {@code scheduler_job_queue} row. Only set when the job is RUNNING; otherwise
   * the cold values are preserved.
   */
  private static String runningTimingTuple() {
    String startExpr = "COALESCE(c.execution_start_time, q.picked_at, " + NOW_UTC + ")";
    return "(c.execution_start_time, c.execution_end_time, c.execution_duration_ms) = ("
        + " SELECT CASE WHEN q.status = 'RUNNING' THEN "
        + startExpr
        + " ELSE c.execution_start_time END,"
        + " CASE WHEN q.status = 'RUNNING' THEN "
        + NOW_UTC
        + " ELSE c.execution_end_time END,"
        + " CASE WHEN q.status = 'RUNNING' THEN GREATEST(0, "
        + msBetween(startExpr, NOW_UTC)
        + ") ELSE c.execution_duration_ms END"
        + " FROM scheduler_job_queue q WHERE q.job_id = c.job_id)";
  }

  private boolean doCancelJob(UUID id) {
    return doCancelJob(id, null, null);
  }

  private boolean doCancelJob(UUID id, @Nullable Instant keyHeldUntil, Object[] claim) {
    // language=Oracle
    String cancelNonRecurringSql =
        """
        UPDATE scheduler_job c
        SET c.row_version = c.row_version + 1, c.terminal_status = 'CANCELED',
            c.canceled_claim_seq = (
                SELECT CASE WHEN q.status = 'RUNNING' THEN q.claim_seq ELSE NULL END
                FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.terminated_at = %s, %s
        WHERE c.job_id = ? AND c.job_type <> 'RECURRING' AND c.terminal_status IS NULL
          AND EXISTS (SELECT 1 FROM scheduler_job_queue q WHERE q.job_id = c.job_id
                      AND q.status IN ('PENDING','RUNNING','PAUSED','WAITING'))
        """
            .formatted(NOW_UTC, runningTimingTuple());
    int nonRecurringUpdated =
        ctx.em()
            .createNativeQuery(cancelNonRecurringSql)
            .setParameter(1, UuidRawConverter.toBytes(id))
            .executeUpdate();
    if (nonRecurringUpdated > 0) {
      // language=Oracle
      String deleteHotSql =
          """
          DELETE FROM scheduler_job_queue
          WHERE job_id = ? AND status IN ('PENDING','RUNNING','PAUSED','WAITING')
          """;
      int hotDeleted =
          ctx.em()
              .createNativeQuery(deleteHotSql)
              .setParameter(1, UuidRawConverter.toBytes(id))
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
              .setParameter(1, UuidRawConverter.toBytes(id))
              .getResultList();
      if (!batchRows.isEmpty() && batchRows.get(0) != null) {
        batches.incrementFailedAtomic(OracleJobRowMapper.uuidOrNull(batchRows.get(0)));
      }
      if (keyHeldUntil == null) {
        reservations.deleteReservationByOwner(id);
      } else {
        reservations.holdReservation(
            id, keyHeldUntil, (String) claim[0], ((Number) claim[1]).longValue());
      }
      return true;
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
      return doResetFailedToPending(id);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("reset failed to pending", e);
    }
  }

  private boolean doResetFailedToPending(UUID id) {
    // language=Oracle
    String selectSql =
        """
        SELECT terminal_status, job_type, priority, business_key, timeout_sec, max_retries,
               execution_target, claim_seq, depends_on
        FROM scheduler_job
        WHERE job_id = ?
        FOR UPDATE
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        ctx.em()
            .createNativeQuery(selectSql)
            .setParameter(1, UuidRawConverter.toBytes(id))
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
    UUID batchId = "BATCH_CHILD".equals(jobType) ? OracleJobRowMapper.uuidOrNull(row[8]) : null;
    if ("BATCH_CHILD".equals(jobType) && (batchId == null || !lockOpenRetryBatch(batchId))) {
      return false;
    }
    int priority = ((Number) row[2]).intValue();
    String businessKey = (String) row[3];
    int timeoutSec = ((Number) row[4]).intValue();
    int maxRetries = ((Number) row[5]).intValue();
    String executionTarget = (String) row[6];
    long claimSeq = ((Number) row[7]).longValue();

    // language=Oracle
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
        .setParameter(1, UuidRawConverter.toBytes(id))
        .executeUpdate();

    // language=Oracle
    String insertHotSql =
        """
        INSERT INTO scheduler_job_queue
          (job_id, status, job_type, priority, scheduled_time, business_key,
           timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
        VALUES (?, 'PENDING', ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), ?, ?, ?, 0, 0, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), ?, ?)
        """;
    ctx.em()
        .createNativeQuery(insertHotSql)
        .setParameter(1, UuidRawConverter.toBytes(id))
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
            businessKey, id, OracleBusinessKeyReservations.OWNER_TABLE_QUEUE);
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
  }

  @Override
  public int resetFailedToPending(List<UUID> ids) {
    if (ids.isEmpty()) {
      return 0;
    }
    try {
      String placeholders = "?,".repeat(ids.size() - 1) + "?";
      // language=Oracle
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
        UUID batchId = OracleJobRowMapper.uuidOrNull(batchRow[0]);
        if (batchId == null || !lockOpenRetryBatch(batchId)) {
          throw new RatchetTransientStoreException(
              "Bulk retry selection changed concurrently: batch finished or missing");
        }
      }

      // language=Oracle
      String insertHotSql =
          """
          INSERT INTO scheduler_job_queue
            (job_id, status, job_type, priority, scheduled_time, business_key,
             timeout_sec, max_retries, attempts, version, updated_at, execution_target, claim_seq)
          SELECT job_id, 'PENDING', job_type, priority,
                 CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), business_key,
                 timeout_sec, max_retries, 0, 0,
                 CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), execution_target, claim_seq
          FROM scheduler_job
          WHERE job_id IN (%s)
          """
              .formatted(placeholders);
      int inserted = bindIds(insertHotSql, ids).executeUpdate();
      if (inserted != ids.size()) {
        throw new IllegalStateException(
            "Bulk retry inserted " + inserted + " queue rows for " + ids.size() + " jobs");
      }

      // language=Oracle
      String reserveSql =
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          SELECT business_key, job_id, 'QUEUE',
                 CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
          FROM scheduler_job
          WHERE business_key IS NOT NULL AND job_id IN (%s)
          """
              .formatted(placeholders);
      bindIds(reserveSql, ids).executeUpdate();
      for (Object[] batchRow : batchRows) {
        pauseRetriedChildren(OracleJobRowMapper.uuidOrNull(batchRow[0]), ids);
        decrementRetryFailures(
            OracleJobRowMapper.uuidOrNull(batchRow[0]), ((Number) batchRow[1]).intValue());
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
                SELECT status FROM scheduler_job_queue
                WHERE job_id = ? FOR UPDATE
                """)
            .setParameter(1, UuidRawConverter.toBytes(batchId))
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
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, UuidRawConverter.toBytes(batchId))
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
                SELECT status FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE
                """)
            .setParameter(1, UuidRawConverter.toBytes(batchId))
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
            .setParameter(ids.size() + 1, UuidRawConverter.toBytes(batchId))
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
        UPDATE scheduler_batch SET failed_items = GREATEST(0, failed_items - ?)
        WHERE batch_id = ?
        """;
    ctx.em()
        .createNativeQuery(sql)
        .setParameter(1, count)
        .setParameter(2, UuidRawConverter.toBytes(batchId))
        .executeUpdate();
  }

  private Query bindIds(String sql, List<UUID> ids) {
    Query query = ctx.em().createNativeQuery(sql);
    for (int i = 0; i < ids.size(); i++) {
      query.setParameter(i + 1, UuidRawConverter.toBytes(ids.get(i)));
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

    // total_attempts: either a caller-supplied count (bind) or the queue row's attempts (subquery).
    String attemptsExpression =
        totalAttempts == null
            ? "(SELECT q.attempts FROM scheduler_job_queue q WHERE q.job_id = c.job_id)"
            : "?";
    // language=Oracle
    String updateColdSql =
        """
        UPDATE scheduler_job c
        SET c.row_version = c.row_version + 1, c.terminal_status = 'FAILED', c.terminal_error = ?,
            c.claim_seq = (SELECT q.claim_seq FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.total_attempts = %s, c.terminated_at = %s, %s
        WHERE c.job_id = ? AND c.terminal_status IS NULL
          AND EXISTS (SELECT 1 FROM scheduler_job_queue q
                      WHERE q.job_id = c.job_id AND q.status = ?%s)
        """
            .formatted(
                attemptsExpression,
                NOW_UTC,
                runningTimingTuple(),
                expectedClaimSeq == null ? "" : " AND q.claim_seq = ?");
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
            .setParameter(parameter++, UuidRawConverter.toBytes(id))
            .setParameter(parameter, expectedStatus.name())
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    // language=Oracle
    String deleteHotSql =
        "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = ?"
            + (expectedClaimSeq == null ? "" : " AND claim_seq = ?");
    int hotDeleted =
        ClaimFence.bind(ctx.em().createNativeQuery(deleteHotSql), expectedClaimSeq, 3)
            .setParameter(1, UuidRawConverter.toBytes(id))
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

    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job c SET c.row_version = c.row_version + 1, c.terminal_status = 'SUCCEEDED',
            c.job_result = ?, c.result_type = ?,
            c.execution_start_time = ?, c.execution_end_time = ?,
            c.execution_duration_ms = ?, c.queue_wait_ms = ?,
            c.claim_seq = (SELECT q.claim_seq FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.total_attempts = (SELECT q.attempts FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.terminated_at = %s
        WHERE c.job_id = ? AND c.terminal_status IS NULL
          AND EXISTS (SELECT 1 FROM scheduler_job_queue q WHERE q.job_id = c.job_id
                      AND q.status = 'RUNNING')
        """
            .formatted(NOW_UTC);
    int coldUpdated =
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, resultJson)
            .setParameter(2, resultType)
            .setParameter(3, start != null ? Timestamp.from(start) : null)
            .setParameter(4, end != null ? Timestamp.from(end) : null)
            .setParameter(5, durationMs)
            .setParameter(6, queueWaitMs)
            .setParameter(7, UuidRawConverter.toBytes(id))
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

    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job c SET c.row_version = c.row_version + 1, c.terminal_status = 'SUCCEEDED',
            c.execution_start_time = ?, c.execution_end_time = ?,
            c.execution_duration_ms = ?, c.queue_wait_ms = ?,
            c.claim_seq = (SELECT q.claim_seq FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.total_attempts = (SELECT q.attempts FROM scheduler_job_queue q WHERE q.job_id = c.job_id),
            c.terminated_at = %s
        WHERE c.job_id = ? AND c.terminal_status IS NULL
          AND EXISTS (SELECT 1 FROM scheduler_job_queue q WHERE q.job_id = c.job_id
                      AND q.status = 'RUNNING')
        """
            .formatted(NOW_UTC);
    int coldUpdated =
        ctx.em()
            .createNativeQuery(sql)
            .setParameter(1, start != null ? Timestamp.from(start) : null)
            .setParameter(2, end != null ? Timestamp.from(end) : null)
            .setParameter(3, durationMs)
            .setParameter(4, queueWaitMs)
            .setParameter(5, UuidRawConverter.toBytes(id))
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    deleteHotRowAndReservationAfterSuccess(id);
    return true;
  }

  private void deleteHotRowAndReservationAfterSuccess(UUID id) {
    // Oracle has no multi-table DELETE; remove the hot row (its count decides success) then the
    // job's business-key reservation, mirroring the cancel / terminal-failure cleanup order.
    // language=Oracle
    String deleteHotSql = "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = 'RUNNING'";
    int deleted =
        ctx.em()
            .createNativeQuery(deleteHotSql)
            .setParameter(1, UuidRawConverter.toBytes(id))
            .executeUpdate();
    if (deleted == 0) {
      throw new IllegalStateException(
          "terminal success updated cold row but failed to remove hot row for job " + id);
    }
    reservations.deleteReservationByOwner(id);
  }
}
