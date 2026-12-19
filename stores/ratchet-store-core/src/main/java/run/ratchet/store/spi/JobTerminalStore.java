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
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;

/**
 * Terminal status transitions for jobs: success / failure / cancel.
 *
 * <p>Implementations are expected to flip a live job to its terminal form atomically (for the
 * hot/cold MySQL store, this means hot DELETE + cold UPDATE + bkres DELETE in a single
 * transaction).
 *
 * <p>A {@code false} return means the requested transition did not match a row. Store failures
 * propagate as {@link RatchetTransientStoreException}; implementations must not convert them to
 * {@code false}.
 */
@Incubating
public interface JobTerminalStore {

  /**
   * Commits a terminal transition, dependency mutations, and optional batch accounting atomically.
   * A lost primary status, claim-sequence, or non-null expected-attempts guard returns notCommitted
   * without applying any effects. The stored attempt count must equal plan.expectedAttempts() when
   * non-null. A non-null expectedWaitingVersion requires WAITING and the matching live queue
   * version. A wait fence applies without a worker claim. A stale dependency or batch guard throws
   * RatchetTransientStoreException and rolls back the entire operation, so the caller can rebuild
   * its plan. Implementations must use one actual backing-store transaction (including one Mongo
   * ClientSession); composing independently committed calls is invalid. Batch child counters and
   * duration are incremented only by the winning primary transition. completedBatch also sets
   * completion_processed and finalizes batch metrics in this transaction.
   *
   * <p>A store implementing {@link EventOutboxStore} inserts {@code plan.outboxEvents()} in this
   * same transaction only when the primary transition commits. A notCommitted result or a stale
   * guard rollback leaves no outbox row. The engine sends a non-empty list only to stores that
   * implement that capability.
   *
   * <p>A CANCELED transition records the live claim only when the stored status was RUNNING. Other
   * cancels record no claim. Moving out of CANCELED clears that value. Whole-row saves preserve an
   * existing cancel attribution. CANCELED completion plans and dependencies follow the same rule.
   */
  JobCompletionResult commitCompletion(JobCompletionPlan plan);

  /**
   * Resolves the original terminal write using its token, status and claim sequence. Supporting
   * stores must wait for or fence any in-flight write before reporting that it did not apply. If
   * the store cannot determine the outcome, it must propagate the failure. Transaction attribute:
   * {@code REQUIRES_NEW}.
   */
  default boolean wasCompletionCommitted(
      UUID jobId, JobStatus status, long claimSeq, UUID commitToken) {
    return false;
  }

  /**
   * Marks a job as succeeded with a stored result.
   *
   * @param id job id to transition; must be a currently-RUNNING job
   * @param resultJson serialized result payload to persist, or {@code null} to omit
   * @param resultType fully-qualified Java type name of the result, or {@code null} when {@code
   *     resultJson} is {@code null}
   * @param start execution start instant captured by the worker; never {@code null}
   * @param end execution end instant captured by the worker; never {@code null}
   * @param durationMs total execution duration in ms (typically {@code end - start}), or {@code
   *     null} when the worker did not record it
   * @param queueWaitMs time from when the job was last due to the start of its run, in ms, or
   *     {@code null} when the due time is not known
   * @return {@code true} when the live row transitioned to SUCCEEDED, {@code false} when no
   *     matching RUNNING row was found
   * @throws RatchetTransientStoreException if the backing store cannot complete the transition
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean markJobSucceeded(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs);

  /**
   * Marks a job as succeeded without a stored result.
   *
   * @param id job id to transition; must be a currently-RUNNING job
   * @param start execution start instant captured by the worker; never {@code null}
   * @param end execution end instant captured by the worker; never {@code null}
   * @param durationMs total execution duration in ms, or {@code null} when not recorded
   * @param queueWaitMs queue-wait latency in ms, or {@code null} when not computed
   * @return {@code true} when the live row transitioned to SUCCEEDED, {@code false} when no
   *     matching RUNNING row was found
   * @throws RatchetTransientStoreException if the backing store cannot complete the transition
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs);

  /**
   * Marks a batch child as succeeded and advances the parent batch counters atomically.
   *
   * <p>The child terminal transition and parent counter update must happen in the same transaction;
   * implementations must not commit the counter in an inner {@code REQUIRES_NEW} transaction.
   *
   * @param jobId batch-child job id to transition; must be a currently-RUNNING child
   * @param resultJson serialized result payload to persist, or {@code null} to omit
   * @param resultType fully-qualified Java type name of the result, or {@code null} when {@code
   *     resultJson} is {@code null}
   * @param start execution start instant captured by the worker; never {@code null}
   * @param end execution end instant captured by the worker; never {@code null}
   * @param durationMs total execution duration in ms, or {@code null} when not recorded
   * @param queueWaitMs queue-wait latency in ms, or {@code null} when not computed
   * @param batchId batch parent id whose counters are advanced in the same transaction; never
   *     {@code null}
   * @return {@code true} when both the child transition and the parent counter update succeeded,
   *     {@code false} when no matching RUNNING child row was found
   * @throws RatchetTransientStoreException if either update cannot complete
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean markJobSucceededAndUpdateBatch(
      UUID jobId,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs,
      UUID batchId);

  /**
   * Atomically transitions a RUNNING job to terminal FAILED state. Captures total attempts and
   * terminal error in a single store call. Replaces the older {@code setStatus(FAILED)+save}
   * pattern that is incompatible with the hot/cold split (hot DELETE + cold UPDATE + bkres DELETE
   * in one tx).
   *
   * <p><b>Caller contract:</b> the target job must be in {@code RUNNING} status when this is
   * invoked. Implementations may match the hot row on {@code status = 'RUNNING'} and return {@code
   * false} (silent no-op) for any other status, including {@code WAITING}. To fail a WAITING job
   * (e.g. on signal timeout), use {@code compareAndSwapStatus} with an expected status of {@code
   * WAITING}, which dispatches to the matching {@code WAITING}-aware path internally.
   *
   * @param id job id to transition; must be a currently-RUNNING job
   * @param terminalError final error message to persist, or {@code null} when none is available
   * @param totalAttempts total attempts the worker recorded across all retries
   * @param expectedClaimSeq claim sequence received by the owner; null for a non-owner mutation
   * @return {@code true} when the live row transitioned to FAILED, {@code false} for any other
   *     status (silent no-op for non-RUNNING rows)
   * @throws RatchetTransientStoreException if the backing store cannot complete the transition
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean markJobFailedTerminal(
      UUID id, String terminalError, int totalAttempts, @Nullable Long expectedClaimSeq);

  /**
   * Cancels a job by id. Dispatches by job_type internally: executable jobs DELETE the live queue
   * row + UPDATE cold to terminal CANCELED; recurring masters clear the recurring shim and set cold
   * terminal CANCELED. Single-table store implementations may treat this as an UPDATE to CANCELED.
   * Returns true iff the job transitioned to CANCELED. A batch child advances its parent’s failed
   * counter in the same transaction; a repeated cancellation does not count it again.
   *
   * <p>The cancel records the RUNNING row's live claim in canceled_claim_seq. A cancel of any other
   * status records null. Reads and later saves preserve this store-owned value.
   *
   * @param id job id to cancel
   * @return {@code true} when the job transitioned to CANCELED, {@code false} when the job did not
   *     exist or was already terminal
   * @throws RatchetTransientStoreException if the backing store cannot complete the transition
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean cancelJob(UUID id);

  /**
   * Cancels a RUNNING job, as {@code compareAndSwapStatus(id, RUNNING, CANCELED, null)} does, and
   * keeps the job's business-key reservation as a hold when {@code keyHeldUntil} is not null.
   *
   * <p>The hold is the job's existing reservation row, updated in the same transaction with the
   * expiry, the {@code picked_by} and the {@code claim_seq} of the cancelled claim, read before the
   * live row is removed. A job with no reservation is cancelled with no hold. With a null {@code
   * keyHeldUntil} the reservation is deleted, as every other cancel does. A held key makes a new
   * reservation for it fail with {@link BusinessKeyReservationConflictException} until {@link
   * #releaseBusinessKeyHold}, {@link JobBulkStore#releaseBusinessKeyHolds} or {@link
   * JobBulkStore#deleteExpiredBusinessKeyHolds} removes it. No other write removes a hold: {@link
   * JobCrudStore#delete} refuses a held job, {@link JobBulkStore#deleteJobsByIds} skips it,
   * archival leaves it alone, and {@link JobBatchStatusStore#cancelJobsByTag} keeps it.
   *
   * <p>The cancel records the RUNNING row's live claim in canceled_claim_seq. A cancel of any other
   * status records null. Reads and later saves preserve this store-owned value.
   *
   * @param id job to cancel
   * @param keyHeldUntil when the hold expires, or null for no hold
   * @return {@code true} when the job was RUNNING and is now CANCELED
   * @throws RatchetTransientStoreException if the backing store cannot complete the transition
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil);

  /**
   * Deletes the business-key hold that {@link #cancelRunningJob} left for this job and claim. A
   * normal (unheld) reservation, a hold of another claim, or no row at all is left alone.
   *
   * @return {@code true} when a hold was deleted
   *     <p>Transaction attribute: {@code REQUIRED}; with no transaction the store commits itself.
   */
  boolean releaseBusinessKeyHold(UUID jobId, long claimSeq);
}
