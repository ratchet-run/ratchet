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
package run.ratchet.store.spi;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;

/** Retry and backoff-scheduling operations for jobs. */
@Incubating
public interface JobRetryStore {

  /**
   * The execution whose failure commits with the release of its retry claim.
   *
   * @param existingClaimOnly whether to update the exact existing audit row without inserting one
   */
  record FailedExecution(
      UUID id,
      UUID jobId,
      int attempt,
      String nodeId,
      Instant startedAt,
      Instant endedAt,
      String errorClass,
      String errorMessage,
      boolean existingClaimOnly) {
    public FailedExecution(
        UUID id,
        UUID jobId,
        int attempt,
        String nodeId,
        Instant startedAt,
        Instant endedAt,
        String errorClass,
        String errorMessage) {
      this(id, jobId, attempt, nodeId, startedAt, endedAt, errorClass, errorMessage, false);
    }

    public FailedExecution {
      Objects.requireNonNull(id);
      Objects.requireNonNull(jobId);
      Objects.requireNonNull(startedAt);
      Objects.requireNonNull(endedAt);
    }

    public JobExecutionEntity toEntity() {
      JobExecutionEntity execution = new JobExecutionEntity();
      execution.setId(id);
      execution.setJobId(jobId);
      execution.setAttempt(attempt);
      execution.setNodeId(nodeId);
      execution.setStartedAt(startedAt);
      execution.markFailed(errorClass, errorMessage, endedAt);
      return execution;
    }
  }

  /** A retry of a single RUNNING claim. Only a previously charged claim retains its count. */
  record ClaimRetry(
      UUID jobId,
      long claimSeq,
      int expectedAttempts,
      boolean alreadyCharged,
      @Nullable String error,
      Instant scheduledTime,
      @Nullable FailedExecution failedExecution) {
    public ClaimRetry(
        UUID jobId,
        long claimSeq,
        int expectedAttempts,
        boolean alreadyCharged,
        @Nullable String error,
        Instant scheduledTime) {
      this(jobId, claimSeq, expectedAttempts, alreadyCharged, error, scheduledTime, null);
    }

    public ClaimRetry {
      Objects.requireNonNull(jobId);
      Objects.requireNonNull(scheduledTime);
      if (failedExecution != null && !jobId.equals(failedExecution.jobId()))
        throw new IllegalArgumentException("Execution history belongs to another job");
      if (expectedAttempts < 0
          || (alreadyCharged && expectedAttempts == 0)
          || (!alreadyCharged && expectedAttempts == Integer.MAX_VALUE)) {
        throw new IllegalArgumentException("Invalid attempt count for a claim retry");
      }
    }

    public int attemptsToStore() {
      return alreadyCharged ? expectedAttempts : expectedAttempts + 1;
    }
  }

  enum RetryDisposition {
    SCHEDULED,
    CANCELED_UNDER_CLAIM,
    SUPERSEDED,
    PARENT_CLOSED
  }

  /** Parent status is present only when a closed parent still exists. */
  record ClaimRetryResult(
      RetryDisposition disposition, @Nullable UUID parentId, @Nullable JobStatus parentStatus) {
    public static final ClaimRetryResult SCHEDULED =
        new ClaimRetryResult(RetryDisposition.SCHEDULED, null, null);
    public static final ClaimRetryResult CANCELED_UNDER_CLAIM =
        new ClaimRetryResult(RetryDisposition.CANCELED_UNDER_CLAIM, null, null);
    public static final ClaimRetryResult SUPERSEDED =
        new ClaimRetryResult(RetryDisposition.SUPERSEDED, null, null);

    public static ClaimRetryResult parentClosed(UUID parentId, @Nullable JobStatus status) {
      return new ClaimRetryResult(
          RetryDisposition.PARENT_CLOSED, Objects.requireNonNull(parentId), status);
    }
  }

  /**
   * Charges and releases a RUNNING job owned by this exact claim with the expected attempt count.
   * Use one backing-store transaction. Obtain the batch parent from the stored child and serialize
   * with the parent before mutating the child. A PENDING parent releases to PENDING, a PAUSED
   * parent to PAUSED with paused-from PENDING; a missing or closed parent leaves the child intact.
   * The queue version advances twice for a new charge and once for an already charged attempt.
   * Determine a missed fence in the same transaction, distinguishing a durable cancel under this
   * claim from all other misses. A closed-parent result requires the child to still match its
   * fence. If a failed execution is supplied, an audit-capable store must save it in the scheduling
   * transaction. A missed retry never writes history.
   */
  ClaimRetryResult retryClaim(ClaimRetry retry);

  /**
   * Increments the retry attempt count for a RUNNING or WAITING job.
   *
   * <p>The increment also increments the job version ({@link JobEntity#getVersion()}), so a save of
   * an entity read before it fails its version check.
   *
   * @param id job id whose attempt counter should be incremented; never {@code null}
   * @param expectedClaimSeq claim sequence received by the owner; null for a non-owner mutation
   * @param expectedAttempts when non-null, atomically require the stored attempts to equal this
   *     count; null applies no count check
   * @return the new attempt count, or {@code -1} when no retryable row matched the id, claim
   *     sequence, or expected count; a miss writes nothing and does not identify which condition
   *     missed. A caller that needs to distinguish misses re-reads the row or uses its own
   *     ownership state.
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts);

  /**
   * Schedules the next retry attempt for a RUNNING or WAITING job. Implementations return {@code
   * false} for missing rows and for jobs in every other status, including FAILED terminal rows.
   * Transaction attribute: {@code REQUIRED}.
   *
   * <p>A batch child whose parent is PAUSED is released to PAUSED with a paused-from status of
   * PENDING. Implementations serialize this decision with parent pause/resume transitions so the
   * child cannot become runnable during a batch pause.
   *
   * <p>The retry increments the job version ({@link JobEntity#getVersion()}), so a save of an
   * entity read before it fails its version check.
   *
   * @param id job id to reschedule; never {@code null}
   * @param error last-error message to record alongside the new schedule; may be {@code null}
   * @param newScheduledTime instant at which the job becomes eligible for re-pickup; never {@code
   *     null}
   * @param attempts attempt counter to persist on the row (typically the post-increment value
   *     returned by {@link #incrementRetryAttempt(UUID, Long, Integer)})
   * @param expectedClaimSeq claim sequence received by the owner; null for a non-owner mutation
   * @return {@code true} when the row was RUNNING or WAITING and was rescheduled, {@code false}
   *     otherwise
   */
  boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq);

  /**
   * Atomically charges one retry and reschedules an expired signal wait. Match WAITING, the
   * observed queue version and attempt count in the same write. A miss returns false without
   * changing attempts, scheduling or ownership. Use the same PAUSED-parent routing and queue
   * version advance as {@link #scheduleJobRetry}. Transaction attribute: REQUIRED.
   */
  boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion);

  /**
   * Returns a claimed job to PENDING without charging an attempt, when a worker gives its claim
   * back before running the payload or when a finished run asks to continue later. Applies only to
   * a RUNNING job whose claim sequence and attempt count match. Does not write attempts: a charge
   * committed under the same claim (for example by the timeout watchdog) makes this release miss.
   *
   * <p>Records the reason as the last error, sets the scheduled time, and clears picked-by and
   * picked-at. A batch child whose parent is PAUSED goes to PAUSED with a paused-from status of
   * PENDING, serialized with pause/resume exactly as {@link #scheduleJobRetry}.
   *
   * <p>The release increments the job version ({@link JobEntity#getVersion()}), so a save of an
   * entity read before it fails its version check.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param id job id to release; never {@code null}
   * @param reason last-error message to record; null clears it
   * @param scheduledTime instant at which the job becomes eligible for re-pickup
   * @param expectedAttempts attempt count received with the claim
   * @param claimSeq claim sequence received by the owner
   * @return false for a missing row, any status other than RUNNING (including WAITING), another
   *     claim sequence, or a different attempt count; true when released
   * @throws RatchetTransientStoreException on a transient store failure
   */
  boolean releaseClaim(
      UUID id, @Nullable String reason, Instant scheduledTime, int expectedAttempts, long claimSeq);

  /**
   * Releases the claim of a job whose class, method, callback or workflow condition the caller's
   * node does not have. Follows every rule of {@link #releaseClaim}. The same write stores {@code
   * missingSince} on the job, unless this method or {@link #markMissingTarget} already stored a
   * time.
   *
   * <p>The store keeps that time through claims, retries, other releases, saves and recovery. Only
   * {@link #clearMissingTarget} and the manual resets of a FAILED job remove it.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param id job id to release
   * @param reason last-error message to record
   * @param scheduledTime instant at which the job becomes eligible for re-pickup
   * @param expectedAttempts attempt count received with the claim
   * @param claimSeq claim sequence received by the owner
   * @param missingSince current time from {@link NodeStore#getDatabaseTime()}, the one clock that
   *     all nodes share
   * @return true when released, false when the claim did not match
   * @throws RatchetTransientStoreException on a transient store failure
   */
  boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince);

  /**
   * Records missing code for a job no worker has claimed, such as a batch parent whose workflow
   * condition names code this node lacks. One conditional write preserves the first time stored by
   * this method or {@link #releaseClaimForMissingTarget}. Nothing else changes, including the
   * version and update time.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param id job id
   * @param missingSince current time from {@link NodeStore#getDatabaseTime()}
   * @return true if the job is live and a time is now stored, false for unknown or terminal jobs
   * @throws RatchetTransientStoreException on a transient store failure
   */
  boolean markMissingTarget(UUID id, Instant missingSince);

  /**
   * Removes the time stored by {@link #releaseClaimForMissingTarget} or {@link #markMissingTarget}
   * from a RUNNING job whose claim sequence matches. Changes nothing else, including the job
   * version and the update time, because the worker calls it just before it runs the job's body.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param id job id
   * @param claimSeq claim sequence received by the owner
   * @return true when a row matched, false otherwise
   * @throws RatchetTransientStoreException on a transient store failure
   */
  boolean clearMissingTarget(UUID id, long claimSeq);

  /**
   * Atomically resets a FAILED job to PENDING in one operation to avoid TOCTOU gaps. The reset
   * clears the retry metadata left by the failed run: the attempt counter returns to {@code 0}, the
   * last-error message is cleared, and the job is rescheduled to now so it becomes eligible for
   * immediate re-pickup. It also clears the time stored by {@link #releaseClaimForMissingTarget} or
   * {@link #markMissingTarget}. Transaction attribute: {@code REQUIRED}.
   *
   * @param id job id to reset; never {@code null}
   * @return {@code true} when the row was FAILED and was reset to PENDING, {@code false} otherwise
   */
  boolean resetFailedToPending(UUID id);

  /**
   * Atomically resets a bounded set of FAILED jobs matching {@code filter} to PENDING, clearing the
   * same fields as {@link #resetFailedToPending(UUID)}.
   *
   * <p>The filter is intersected with FAILED and archive inclusion is disabled. Implementations
   * MUST perform one bounded selection and set-based bulk mutation, not one transaction per job.
   * The whole selected batch commits or rolls back together, including business-key reservation
   * writes.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param filter selection criteria; never {@code null}
   * @param limit maximum jobs to reset, from 1 through 1000
   * @return number of jobs reset to PENDING
   * @throws IllegalArgumentException when {@code limit} is outside 1 through 1000
   * @throws NullPointerException when {@code filter} is {@code null}
   * @throws UnsupportedOperationException if the store does not provide bulk recovery
   */
  default int resetFailedToPending(JobFilter filter, int limit) {
    Objects.requireNonNull(filter, "filter");
    if (limit < 1 || limit > 1000) {
      throw new IllegalArgumentException("limit must be between 1 and 1000");
    }
    throw new UnsupportedOperationException("Bulk job retry is not supported by this store");
  }
}
