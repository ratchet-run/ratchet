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

import jakarta.persistence.EntityManager;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.sql.SqlOperations.Lifecycle;
import run.ratchet.store.util.RowValues;

/** Applies a completion within the calling SQL store's REQUIRED transaction. */
public final class SqlJobCompletion {
  private SqlJobCompletion() {}

  public static void writeDependencyPayload(
      EntityManager em,
      JobCompletionPlan.DependencyTransition dependency,
      SqlDialectCodec dialect) {
    NativeQueries.create(em, dialect.dependencyPayloadUpdateSql())
        .setParameter(1, dependency.payload())
        .setParameter(2, dependency.encryptionKeyId())
        .setParameter(3, dialect.uuid(dependency.jobId()))
        .executeUpdate();
  }

  public static JobCompletionResult commit(
      EntityManager em,
      Lifecycle store,
      BatchStore batches,
      JobCompletionPlan plan,
      SqlDialectCodec dialect) {
    return commit(
        em,
        store,
        batches,
        plan,
        dialect,
        dependency -> {
          if (dependency.payload() != null)
            throw new UnsupportedOperationException("Payload rewrite requires a dialect binding");
        });
  }

  public static JobCompletionResult commit(
      EntityManager em,
      Lifecycle store,
      BatchStore batches,
      JobCompletionPlan plan,
      SqlDialectCodec dialect,
      Consumer<JobCompletionPlan.DependencyTransition> payloadWriter) {
    // Flush managed state before locking and reading native projections. Lock the queue rows in
    // job_id byte order, which is UUID string order and the order delete and tag cancel use, so
    // overlapping lock sets cannot invert. UUID.compareTo is signed and would not match.
    em.flush();
    List<UUID> ids = new ArrayList<>();
    ids.add(plan.jobId());
    plan.dependencies().forEach(d -> ids.add(d.jobId()));
    var locked = new HashMap<UUID, Object[]>();
    ids.stream()
        .distinct()
        .sorted(Comparator.comparing(UUID::toString))
        .forEach(
            id -> {
              List<?> rows =
                  NativeQueries.create(
                          em,
                          dialect.lockSql(
                              "scheduler_job_queue",
                              "job_id",
                              "status, version, scheduled_time, attempts, claim_seq"))
                      .setParameter(1, dialect.uuid(id))
                      .getResultList();
              if (!rows.isEmpty()) locked.put(id, (Object[]) rows.get(0));
            });
    Object[] primary = locked.get(plan.jobId());
    if (primary == null || !plan.expectedStatus().name().equals(primary[0]))
      return JobCompletionResult.notCommitted();
    if (plan.expectedWaitingVersion() != null
        && ((Number) primary[1]).intValue() != plan.expectedWaitingVersion())
      return JobCompletionResult.notCommitted();
    if (plan.expectedClaimSeq() != null
        && ((Number) primary[4]).longValue() != plan.expectedClaimSeq())
      return JobCompletionResult.notCommitted();
    if (plan.expectedAttempts() != null
        && ((Number) primary[3]).intValue() != plan.expectedAttempts())
      return JobCompletionResult.notCommitted();
    if (plan.guardBatchAssociation()) {
      List<?> rows =
          NativeQueries.create(
                  em, dialect.lockSql("scheduler_job", "job_id", "job_type, depends_on"))
              .setParameter(1, dialect.uuid(plan.jobId()))
              .getResultList();
      if (rows.isEmpty()) return JobCompletionResult.notCommitted();
      Object[] child = (Object[]) rows.get(0);
      plan.checkBatchAssociation(
          "BATCH_CHILD".equals(child[0]) ? RowValues.uuidOrNull(child[1]) : null);
    }
    for (var dependency : plan.dependencies()) {
      Object[] row = locked.get(dependency.jobId());
      if (row == null
          || !dependency.expectedStatus().name().equals(row[0])
          || !Objects.equals(
              dependency.expectedVersion(), row[1] == null ? null : ((Number) row[1]).intValue())
          || !Objects.equals(dependency.expectedScheduledTime(), RowValues.instantOrNull(row[2])))
        throw stale("Dependency changed", dependency.jobId());
    }
    if (plan.completedBatch() != null) {
      List<?> rows =
          NativeQueries.create(
                  em,
                  dialect.lockSql(
                      "scheduler_batch",
                      "batch_id",
                      "total_items, completed_items, failed_items, completion_processed,"
                          + " child_run_time_ms"))
              .setParameter(1, dialect.uuid(plan.jobId()))
              .getResultList();
      if (rows.isEmpty()) throw stale("Batch missing", plan.jobId());
      Object[] row = (Object[]) rows.get(0);
      var expected = plan.completedBatch();
      boolean processed =
          Boolean.TRUE.equals(row[3]) || row[3] instanceof Number n && n.intValue() != 0;
      if (((Number) row[0]).intValue() != expected.totalItems()
          || ((Number) row[1]).intValue() != expected.completedItems()
          || ((Number) row[2]).intValue() != expected.failedItems()
          || ((Number) row[4]).longValue() != expected.childRunTimeMs()
          || processed) throw stale("Batch changed", plan.jobId());
    }

    // Synthetic parents have no worker. Their transient RUNNING state stays inside this commit.
    if (plan.expectedStatus() == JobStatus.PENDING && plan.completedBatch() != null) {
      if (!store.tryPickUpJob(plan.jobId(), "batch-completion"))
        throw stale("Batch claim lost", plan.jobId());
    }
    // Failure APIs historically accept RUNNING only. WAITING timeouts use the guarded terminal
    // CAS, after setting the attempts in the same transaction so terminal history remains exact.
    // The row is already locked. Most completions retain its attempt count, so avoid an
    // extra write while preserving plans that deliberately change terminal history.
    if (((Number) primary[3]).intValue() != plan.attempts()) {
      NativeQueries.create(
              em,
              "UPDATE scheduler_job_queue SET attempts = ?, version = version + 1"
                  + " WHERE job_id = ?")
          .setParameter(1, plan.attempts())
          .setParameter(2, dialect.uuid(plan.jobId()))
          .executeUpdate();
    }
    boolean transitioned =
        switch (plan.terminalStatus()) {
          case SUCCEEDED ->
              store.markJobSucceeded(
                  plan.jobId(),
                  plan.resultJson(),
                  plan.resultType(),
                  plan.start(),
                  plan.end(),
                  plan.durationMs(),
                  plan.queueWaitMs());
          case FAILED ->
              plan.expectedStatus() == JobStatus.WAITING
                  ? store.compareAndSwapStatus(
                      plan.jobId(), JobStatus.WAITING, JobStatus.FAILED, plan.errorMessage())
                  : store.markJobFailedTerminal(
                      plan.jobId(),
                      plan.errorMessage(),
                      plan.attempts(),
                      plan.expectedClaimSeq(),
                      plan.batchId() == null ? null : plan.childExecutionDurationMs());
          case CANCELED -> store.cancelJob(plan.jobId());
          default -> throw new IllegalArgumentException("Not a terminal status");
        };
    if (!transitioned) throw stale("Terminal transition lost", plan.jobId());
    if (plan.commitToken() != null) {
      NativeQueries.create(em, "UPDATE scheduler_job SET completion_token = ? WHERE job_id = ?")
          .setParameter(1, dialect.uuid(plan.commitToken()))
          .setParameter(2, dialect.uuid(plan.jobId()))
          .executeUpdate();
      if (plan.guardBatchAssociation()
          && plan.terminalStatus() == JobStatus.FAILED
          && plan.expectedClaimSeq() != null) {
        NativeQueries.create(
                em,
                """
                INSERT INTO scheduler_job_completion_receipt
                  (job_id, completion_token, claim_seq, terminal_status) VALUES (?, ?, ?, ?)
                """)
            .setParameter(1, dialect.uuid(plan.jobId()))
            .setParameter(2, dialect.uuid(plan.commitToken()))
            .setParameter(3, plan.expectedClaimSeq())
            .setParameter(4, plan.terminalStatus().name())
            .executeUpdate();
      }
    }
    for (var dependency : plan.dependencies()) {
      if (dependency.status() == JobStatus.CANCELED) {
        if (!store.cancelJob(dependency.jobId()))
          throw stale("Dependency cancel lost", dependency.jobId());
        if (dependency.errorMessage() != null) {
          NativeQueries.create(em, "UPDATE scheduler_job SET terminal_error = ? WHERE job_id = ?")
              .setParameter(1, dependency.errorMessage())
              .setParameter(2, dialect.uuid(dependency.jobId()))
              .executeUpdate();
        }
      } else {
        if (dependency.payload() != null) payloadWriter.accept(dependency);
        int changed =
            NativeQueries.create(
                    em,
                    "UPDATE scheduler_job_queue SET status = ?, scheduled_time = ?, job_type = ?,"
                        + " version = version + 1, updated_at = "
                        + dialect.currentTimeSql()
                        + " WHERE job_id = ?")
                .setParameter(1, dependency.status().name())
                .setParameter(
                    2,
                    dependency.scheduledTime() == null
                        ? null
                        : Timestamp.from(dependency.scheduledTime()))
                .setParameter(3, dependency.jobType().name())
                .setParameter(4, dialect.uuid(dependency.jobId()))
                .executeUpdate();
        if (changed != 1) throw stale("Dependency update lost", dependency.jobId());
        NativeQueries.create(
                em,
                """
                UPDATE scheduler_job
                SET job_type = ?, row_version = row_version + 1
                WHERE job_id = ?
                """)
            .setParameter(1, dependency.jobType().name())
            .setParameter(2, dialect.uuid(dependency.jobId()))
            .executeUpdate();
      }
    }
    BatchProgress progress = null;
    if (plan.batchId() != null && plan.terminalStatus() == JobStatus.CANCELED) {
      // cancelJob already counted the child as failed; report the counters it left behind.
      var batch =
          batches
              .findBatchById(plan.batchId())
              .orElseThrow(() -> stale("Batch missing", plan.batchId()));
      progress =
          new BatchProgress(
              plan.batchId(),
              batch.getTotalItems(),
              batch.getCompletedItems(),
              batch.getFailedItems(),
              batch.getProgressHook());
    } else if (plan.batchId() != null) {
      progress =
          plan.terminalStatus() == JobStatus.SUCCEEDED
              ? batches.incrementCompletedAtomic(plan.batchId(), plan.childRunTimeMs())
              : batches.incrementFailedAtomic(plan.batchId(), plan.childRunTimeMs());
      if (progress == null) throw stale("Batch missing", plan.batchId());
    }
    if (plan.completedBatch() != null) {
      if (!batches.markBatchCompleteIfReady(plan.jobId()))
        throw stale("Batch completion lost", plan.jobId());
    }
    for (var event : plan.outboxEvents()) SqlEventOutbox.insert(em, event, dialect);
    return JobCompletionResult.joined(progress);
  }

  /**
   * Flushes the persistence context, then locks the job's queue row with completion's exclusive
   * lock until the caller's transaction ends. Returns true only when the row is RUNNING under the
   * claim sequence.
   */
  public static boolean lockLiveClaim(
      EntityManager em, UUID jobId, long claimSeq, SqlDialectCodec dialect) {
    em.flush();
    List<?> rows =
        NativeQueries.create(
                em, dialect.lockSql("scheduler_job_queue", "job_id", "status, claim_seq"))
            .setParameter(1, dialect.uuid(jobId))
            .getResultList();
    if (rows.isEmpty()) {
      return false;
    }
    Object[] row = (Object[]) rows.get(0);
    return "RUNNING".equals(row[0]) && ((Number) row[1]).longValue() == claimSeq;
  }

  /** Resolves a lost commit acknowledgement using the same locks as completion. */
  public static TerminalOutcome terminalOutcome(
      EntityManager em, UUID jobId, long claimSeq, SqlDialectCodec dialect) {
    List<?> hot =
        NativeQueries.create(
                em, dialect.lockSql("scheduler_job_queue", "job_id", "status, claim_seq"))
            .setParameter(1, dialect.uuid(jobId))
            .getResultList();
    List<?> cold =
        NativeQueries.create(
                em,
                dialect.lockSql(
                    "scheduler_job", "job_id", "terminal_status, claim_seq, canceled_claim_seq"))
            .setParameter(1, dialect.uuid(jobId))
            .getResultList();
    if (!hot.isEmpty()) {
      Object[] row = (Object[]) hot.get(0);
      return "RUNNING".equals(row[0]) && ((Number) row[1]).longValue() == claimSeq
          ? TerminalOutcome.ROLLED_BACK
          : TerminalOutcome.SUPERSEDED;
    }
    if (!cold.isEmpty()) {
      Object[] row = (Object[]) cold.get(0);
      if ("SUCCEEDED".equals(row[0]) && ((Number) row[1]).longValue() == claimSeq) {
        return TerminalOutcome.COMMITTED;
      }
      if ("CANCELED".equals(row[0])
          && claimSeq > 0
          && row[2] instanceof Number canceledClaim
          && canceledClaim.longValue() == claimSeq) return TerminalOutcome.CANCELED;
    }
    return TerminalOutcome.SUPERSEDED;
  }

  /** Waits for the original cold-row write before reading its commit token. */
  public static boolean wasCompletionCommitted(
      EntityManager em,
      UUID jobId,
      JobStatus status,
      long claimSeq,
      UUID commitToken,
      SqlDialectCodec dialect) {
    boolean queued =
        !NativeQueries.create(em, dialect.lockSql("scheduler_job_queue", "job_id", "job_id"))
            .setParameter(1, dialect.uuid(jobId))
            .getResultList()
            .isEmpty();
    if (!queued) {
      List<?> rows =
          NativeQueries.create(
                  em,
                  dialect.lockSql(
                      "scheduler_job", "job_id", "terminal_status, claim_seq, completion_token"))
              .setParameter(1, dialect.uuid(jobId))
              .getResultList();
      if (!rows.isEmpty()) {
        Object[] row = (Object[]) rows.get(0);
        if (status.name().equals(row[0])
            && ((Number) row[1]).longValue() == claimSeq
            && commitToken.equals(RowValues.uuidOrNull(row[2]))) return true;
      }
    }
    if (status != JobStatus.FAILED) return false;
    // The queue/cold row locks above settle the original write before the receipt is read.
    return !NativeQueries.create(
            em,
            dialect.lockSqlWhere(
                "scheduler_job_completion_receipt",
                "job_id = ? AND completion_token = ? AND claim_seq = ? AND terminal_status = ?",
                "job_id"))
        .setParameter(1, dialect.uuid(jobId))
        .setParameter(2, dialect.uuid(commitToken))
        .setParameter(3, claimSeq)
        .setParameter(4, status.name())
        .getResultList()
        .isEmpty();
  }

  private static RatchetTransientStoreException stale(String message, UUID id) {
    return new RatchetTransientStoreException(message + ": " + id);
  }
}
