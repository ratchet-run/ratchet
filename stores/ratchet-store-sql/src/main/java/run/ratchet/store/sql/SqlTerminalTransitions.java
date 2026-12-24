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
package run.ratchet.store.sql;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.util.ClaimFence;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.StatusClassifier;

/** Status selection, live queue mutations and retry fences shared by the native terminal stores. */
public final class SqlTerminalTransitions {
  public interface NativeTransitions extends SqlJobLifecycleOperations.Terminal {
    void deleteHotRowAndReservationAfterSuccess(UUID id);

    void deleteReservationByOwner(UUID id);

    void holdReservation(UUID id, Instant heldUntil, String owner, long claimSeq);

    void incrementFailedBatch(UUID batchId);

    boolean lockExpectedQueueStatus(UUID id, JobStatus expected);

    boolean markJobFailedTerminalFromStatus(
        UUID id,
        String error,
        Integer attempts,
        JobStatus expected,
        @Nullable Long claimSeq,
        @Nullable Long childRunTimeMs);

    boolean retryIntoPausedBatch(UUID id);

    default int retryWrite(String operation, IntSupplier write) {
      return write.getAsInt();
    }
  }

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final NativeTransitions nativeTransitions;
  private final String liveStatus;
  private final String reschedule;
  private final SqlAttemptIncrement increment;

  public SqlTerminalTransitions(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      NativeTransitions nativeTransitions,
      String liveStatus,
      String reschedule,
      SqlAttemptIncrement increment) {
    this.ctx = ctx;
    this.codec = codec;
    this.nativeTransitions = nativeTransitions;
    this.liveStatus = liveStatus;
    this.reschedule = reschedule;
    this.increment = increment;
  }

  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return increment.execute(ctx, codec.uuid(id), expectedClaimSeq, expectedAttempts);
  }

  public int updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    if (StatusClassifier.isLiveStatus(status)) {
      return writeLiveStatus(id, status, null, errorMessage);
    }
    if (status == JobStatus.CANCELED) {
      return nativeTransitions.cancelJob(id) ? 1 : 0;
    }
    if (status == JobStatus.FAILED) {
      return nativeTransitions.markJobFailedTerminal(id, errorMessage, 0, null, null) ? 1 : 0;
    }
    if (status == JobStatus.SUCCEEDED) {
      return nativeTransitions.markJobSucceededMinimal(id, null, null, null, null) ? 1 : 0;
    }
    throw new IllegalArgumentException("Unsupported status target: " + status);
  }

  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    if (!StatusClassifier.isLiveStatus(expected)) {
      throw new IllegalArgumentException(
          "compareAndSwapStatus expected must be a live status; got " + expected);
    }
    if (StatusClassifier.isLiveStatus(newStatus)) {
      return writeLiveStatus(id, newStatus, expected, error) > 0;
    }
    if (newStatus == JobStatus.CANCELED) {
      return nativeTransitions.lockExpectedQueueStatus(id, expected)
          && nativeTransitions.cancelJob(id);
    }
    if (newStatus == JobStatus.FAILED) {
      if (expected != JobStatus.RUNNING && expected != JobStatus.WAITING) {
        return false;
      }
      return nativeTransitions.markJobFailedTerminalFromStatus(
          id, error, null, expected, null, null);
    }
    throw new IllegalArgumentException("Unsupported CAS target newStatus: " + newStatus);
  }

  private int writeLiveStatus(
      UUID id, JobStatus status, @Nullable JobStatus expected, @Nullable String error) {
    String sql =
        liveStatus.formatted(
            error == null ? "" : "last_error = ?, ", expected == null ? "" : " AND status = ?");
    Query update = NativeQueries.create(ctx.em(), sql).setParameter(1, status.name());
    int jobIdParameter = 2;
    if (error != null) {
      update.setParameter(2, error);
      jobIdParameter++;
    }
    update.setParameter(jobIdParameter, codec.uuid(id));
    if (expected != null) {
      update.setParameter(jobIdParameter + 1, expected.name());
    }
    return update.executeUpdate();
  }

  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    return ctx.timedStoreOperation(
        "schedule_retry",
        () -> retryOwnedClaim(retry),
        result -> result == ClaimRetryResult.SCHEDULED ? "updated" : "miss");
  }

  private ClaimRetryResult retryOwnedClaim(ClaimRetry retry) {
    try {
      Object childId = codec.uuid(retry.jobId());
      // Discover the parent without locking the child first.
      UUID parentId = retryParent(childId, false);
      JobStatus parent = null;
      if (parentId != null) {
        Object storedParentId = codec.uuid(parentId);
        parent = lockedStatus("scheduler_job_queue", "status", storedParentId);
        if (parent == null)
          parent = lockedStatus("scheduler_job", "terminal_status", storedParentId);
      }
      if (!ownsRetryClaim(childId, retry)) return missedRetry(childId, retry.claimSeq());
      // Save and cancel lock the queue row before the cold row. The locking read sees the
      // latest association even at repeatable read. A changed parent requires a new transaction.
      if (!Objects.equals(parentId, retryParent(childId, true))) {
        throw new RatchetTransientStoreException(
            "Batch parent changed while rescheduling " + retry.jobId());
      }
      if (parentId != null && parent != JobStatus.PENDING && parent != JobStatus.PAUSED) {
        return ClaimRetryResult.parentClosed(parentId, parent);
      }
      boolean paused = parent == JobStatus.PAUSED;
      String sql =
          reschedule.formatted(
              paused ? "PAUSED" : "PENDING",
              paused ? "'PENDING'" : "NULL",
              ", attempts = ?",
              retry.alreadyCharged() ? 1 : 2,
              "status = 'RUNNING' AND claim_seq = ? AND attempts = ?",
              "");
      Query query =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(3, retry.attemptsToStore())
              .setParameter(5, retry.claimSeq())
              .setParameter(6, retry.expectedAttempts());
      return executeReschedule(query, retry.jobId(), 4, retry.error(), retry.scheduledTime()) == 1
          ? ClaimRetryResult.SCHEDULED
          : missedRetry(childId, retry.claimSeq());
    } catch (RuntimeException failure) {
      throw ctx.translateTransientStoreException("retry claimed job", failure);
    }
  }

  private @Nullable UUID retryParent(Object childId, boolean lock) {
    String sql =
        lock
            ? codec.lockSql("scheduler_job", "job_id", "job_type, depends_on")
            : "SELECT job_type, depends_on FROM scheduler_job WHERE job_id = ?";
    List<?> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, childId).getResultList();
    if (rows.isEmpty()) return null;
    Object[] row = (Object[]) rows.get(0);
    return "BATCH_CHILD".equals(row[0]) ? RowValues.uuidOrNull(row[1]) : null;
  }

  private @Nullable JobStatus lockedStatus(String table, String column, Object id) {
    List<?> rows =
        NativeQueries.create(ctx.em(), codec.lockSql(table, "job_id", column))
            .setParameter(1, id)
            .getResultList();
    return rows.isEmpty() || rows.get(0) == null ? null : JobStatus.valueOf((String) rows.get(0));
  }

  private boolean ownsRetryClaim(Object childId, ClaimRetry retry) {
    List<?> rows =
        NativeQueries.create(
                ctx.em(),
                codec.lockSql("scheduler_job_queue", "job_id", "status, claim_seq, attempts"))
            .setParameter(1, childId)
            .getResultList();
    if (rows.isEmpty()) return false;
    Object[] row = (Object[]) rows.get(0);
    return "RUNNING".equals(row[0])
        && ((Number) row[1]).longValue() == retry.claimSeq()
        && ((Number) row[2]).intValue() == retry.expectedAttempts();
  }

  private ClaimRetryResult missedRetry(Object childId, long claimSeq) {
    if (claimSeq <= 0) return ClaimRetryResult.SUPERSEDED;
    List<?> rows =
        NativeQueries.create(
                ctx.em(),
                codec.lockSql("scheduler_job", "job_id", "terminal_status, canceled_claim_seq"))
            .setParameter(1, childId)
            .getResultList();
    if (!rows.isEmpty()) {
      Object[] row = (Object[]) rows.get(0);
      if ("CANCELED".equals(row[0])
          && row[1] instanceof Number sequence
          && sequence.longValue() == claimSeq) return ClaimRetryResult.CANCELED_UNDER_CLAIM;
    }
    return ClaimRetryResult.SUPERSEDED;
  }

  public boolean scheduleJobRetry(
      UUID id, String error, Instant time, int attempts, @Nullable Long claim) {
    String sql =
        retryStatement(
            id,
            ", attempts = ?",
            "status IN ('RUNNING', 'WAITING')",
            claim == null ? "" : " AND claim_seq = ?");
    return retryWrite(
        "schedule_retry",
        "schedule job retry",
        () -> {
          Query query =
              ClaimFence.bind(
                  NativeQueries.create(ctx.em(), sql).setParameter(3, attempts), claim, 5);
          return executeReschedule(query, id, 4, error, time);
        });
  }

  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant time, int expectedAttempts, int expectedVersion) {
    String sql =
        retryStatement(
            id, ", attempts = ?", "status = 'WAITING' AND attempts = ? AND version = ?", "");
    return retryWrite(
        "schedule_retry",
        "schedule job retry",
        () -> {
          Query query =
              NativeQueries.create(ctx.em(), sql)
                  .setParameter(3, expectedAttempts + 1)
                  .setParameter(5, expectedAttempts)
                  .setParameter(6, expectedVersion);
          return executeReschedule(query, id, 4, error, time);
        });
  }

  public boolean releaseClaim(
      UUID id, @Nullable String reason, Instant time, int expectedAttempts, long claim) {
    return releaseClaim(id, reason, time, expectedAttempts, claim, null, null);
  }

  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq, null, missingSince);
  }

  /** Only a live job has a queue row, so the statement needs no status condition. */
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return retryWrite(
        "mark_missing_target",
        "mark missing target",
        () -> {
          int updated =
              NativeQueries.create(
                      ctx.em(),
                      """
                      UPDATE scheduler_job_queue
                      SET target_missing_since = COALESCE(target_missing_since, ?)
                      WHERE job_id = ?
                      """)
                  .setParameter(1, Timestamp.from(missingSince))
                  .setParameter(2, codec.uuid(id))
                  .executeUpdate();
          if (updated > 0) return updated;
          // MySQL can report zero rows for an update that changes nothing (useAffectedRows=true).
          return NativeQueries.create(
                  ctx.em(), codec.lockSql("scheduler_job_queue", "job_id", "job_id"))
              .setParameter(1, codec.uuid(id))
              .getResultList()
              .size();
        });
  }

  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return retryWrite(
        "clear_missing_target",
        "clear missing target",
        () ->
            NativeQueries.create(
                    ctx.em(),
                    "UPDATE scheduler_job_queue SET target_missing_since = NULL WHERE job_id = ?"
                        + " AND status = 'RUNNING' AND claim_seq = ?")
                .setParameter(1, codec.uuid(id))
                .setParameter(2, claimSeq)
                .executeUpdate());
  }

  public boolean releaseClaimAfter(
      UUID id, Instant time, int expectedAttempts, long claim, BooleanSupplier beforeRelease) {
    return releaseClaim(id, null, time, expectedAttempts, claim, beforeRelease, null);
  }

  private boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant time,
      int expectedAttempts,
      long claim,
      @Nullable BooleanSupplier beforeRelease,
      @Nullable Instant missingSince) {
    // retryStatement locks a batch parent first, preserving the parent -> claim -> audit order.
    String statusFence = "status = 'RUNNING'";
    String claimFence = " AND claim_seq = ? AND attempts = ?";
    String assignment =
        missingSince == null ? "" : ", target_missing_since = COALESCE(target_missing_since, ?)";
    String sql = retryStatement(id, assignment, statusFence, claimFence);
    return retryWrite(
        "release_claim",
        "release claim",
        () -> {
          if (beforeRelease != null) {
            boolean canRelease =
                !NativeQueries.create(
                        ctx.em(),
                        codec.lockSqlWhere(
                            "scheduler_job_queue",
                            "job_id = ? AND " + statusFence + claimFence,
                            "job_id"))
                    .setParameter(1, codec.uuid(id))
                    .setParameter(2, claim)
                    .setParameter(3, expectedAttempts)
                    .getResultList()
                    .isEmpty();
            if (!canRelease || !beforeRelease.getAsBoolean()) return 0;
          }
          Query query = NativeQueries.create(ctx.em(), sql);
          int idParameter = 3;
          if (missingSince != null) query.setParameter(idParameter++, Timestamp.from(missingSince));
          query
              .setParameter(idParameter + 1, claim)
              .setParameter(idParameter + 2, expectedAttempts);
          int updated = executeReschedule(query, id, idParameter, reason, time);
          if (beforeRelease != null && updated != 1) {
            throw new IllegalStateException("Locked continuation claim was not released: " + id);
          }
          return updated;
        });
  }

  private String retryStatement(
      UUID id, String attemptsAssignment, String statusFence, String claimFence) {
    boolean paused = nativeTransitions.retryIntoPausedBatch(id);
    return reschedule.formatted(
        paused ? "PAUSED" : "PENDING",
        paused ? "'PENDING'" : "NULL",
        attemptsAssignment,
        1,
        statusFence,
        claimFence);
  }

  private boolean retryWrite(String metric, String operation, IntSupplier write) {
    return ctx.timedStoreOperation(
            metric,
            () -> nativeTransitions.retryWrite(operation, write),
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  private int executeReschedule(
      Query query, UUID id, int idParameter, @Nullable String error, Instant time) {
    return query
        .setParameter(1, error)
        .setParameter(2, Timestamp.from(time))
        .setParameter(idParameter, codec.uuid(id))
        .executeUpdate();
  }

  public boolean fail(
      String updateColdSql,
      UUID id,
      String terminalError,
      Integer totalAttempts,
      JobStatus expectedStatus,
      @Nullable Long expectedClaimSeq,
      @Nullable Long childRunTimeMs) {
    if (!nativeTransitions.lockExpectedQueueStatus(id, expectedStatus)) return false;
    var query =
        ClaimFence.bind(
                NativeQueries.create(ctx.em(), updateColdSql),
                expectedClaimSeq,
                (totalAttempts == null ? 4 : 5) + (childRunTimeMs == null ? 0 : 1))
            .setParameter(1, terminalError);
    int parameter = 2;
    if (totalAttempts != null) {
      query.setParameter(parameter++, totalAttempts);
    }
    if (childRunTimeMs != null) query.setParameter(parameter++, childRunTimeMs);
    int coldUpdated =
        query
            .setParameter(parameter++, codec.uuid(id))
            .setParameter(parameter, expectedStatus.name())
            .executeUpdate();
    if (coldUpdated == 0) {
      return false;
    }
    String deleteHotSql =
        "DELETE FROM scheduler_job_queue WHERE job_id = ? AND status = ?"
            + (expectedClaimSeq == null ? "" : " AND claim_seq = ?");
    int hotDeleted =
        ClaimFence.bind(NativeQueries.create(ctx.em(), deleteHotSql), expectedClaimSeq, 3)
            .setParameter(1, codec.uuid(id))
            .setParameter(2, expectedStatus.name())
            .executeUpdate();
    if (hotDeleted == 0) {
      throw new IllegalStateException(
          "terminal failure updated cold row but did not remove hot row for job " + id);
    }
    nativeTransitions.deleteReservationByOwner(id);
    return true;
  }

  public boolean succeed(
      String sql,
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    if (!nativeTransitions.lockExpectedQueueStatus(id, JobStatus.RUNNING)) return false;
    return finishSuccess(
        id,
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, resultJson)
            .setParameter(2, resultType)
            .setParameter(3, start != null ? Timestamp.from(start) : null)
            .setParameter(4, end != null ? Timestamp.from(end) : null)
            .setParameter(5, durationMs)
            .setParameter(6, queueWaitMs)
            .setParameter(7, codec.uuid(id))
            .executeUpdate());
  }

  public boolean succeedMinimal(
      String sql, UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    if (!nativeTransitions.lockExpectedQueueStatus(id, JobStatus.RUNNING)) return false;
    return finishSuccess(
        id,
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, start != null ? Timestamp.from(start) : null)
            .setParameter(2, end != null ? Timestamp.from(end) : null)
            .setParameter(3, durationMs)
            .setParameter(4, queueWaitMs)
            .setParameter(5, codec.uuid(id))
            .executeUpdate());
  }

  private boolean finishSuccess(UUID id, int coldUpdated) {
    if (coldUpdated == 0) return false;
    nativeTransitions.deleteHotRowAndReservationAfterSuccess(id);
    return true;
  }

  public boolean finishCancel(
      String deleteHotSql, UUID id, @Nullable Instant keyHeldUntil, Object[] claim) {
    // All native cancels hold this queue lock and have already won the cold-row update.
    var runningClaim =
        NativeQueries.create(
                ctx.em(),
                codec.lockSqlWhere(
                    "scheduler_job_queue",
                    "job_id = ? AND status = 'RUNNING'",
                    "picked_by, claim_seq"))
            .setParameter(1, codec.uuid(id))
            .getResultList();
    if (!runningClaim.isEmpty()) {
      var row = (Object[]) runningClaim.get(0);
      SqlExecutionHistory.acceptCancellation(
          ctx, codec, id, ((Number) row[1]).longValue(), (String) row[0]);
    }
    int hotDeleted =
        NativeQueries.create(ctx.em(), deleteHotSql)
            .setParameter(1, codec.uuid(id))
            .executeUpdate();
    if (hotDeleted == 0) {
      throw new IllegalStateException(
          "cancel updated cold row but did not remove hot row for job " + id);
    }

    var batchRows =
        NativeQueries.create(
                ctx.em(),
                "SELECT depends_on FROM scheduler_job WHERE job_id = ? AND job_type ="
                    + " 'BATCH_CHILD'")
            .setParameter(1, codec.uuid(id))
            .getResultList();
    if (!batchRows.isEmpty() && batchRows.get(0) != null) {
      nativeTransitions.incrementFailedBatch(RowValues.uuidOrNull(batchRows.get(0)));
    }
    if (keyHeldUntil == null) {
      nativeTransitions.deleteReservationByOwner(id);
    } else {
      nativeTransitions.holdReservation(
          id, keyHeldUntil, (String) claim[0], ((Number) claim[1]).longValue());
    }
    return true;
  }
}
