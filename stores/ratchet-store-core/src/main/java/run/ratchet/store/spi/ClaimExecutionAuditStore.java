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
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.Nullable;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;

/**
 * Optional audit capability for a worker's exact execution of a claim. Stores that record execution
 * history may opt in through {@link JobStore#capability(Class)}. Stores without this capability
 * keep the legacy audit path.
 *
 * <p>An advertising store records acceptance on the execution row, in the same transaction as a
 * winning cancellation of its RUNNING claim. This applies to direct, conditional and completion
 * plan cancellation. Other cancellations leave execution rows alone. Later audit saves preserve the
 * claim identity and cancellation marker. Stale recovery closes marked executions through the same
 * predicate as {@link #finishCanceledExecution}; the generic stale-history sweep leaves those rows
 * to that recovery path. An execution without a stored claim sequence has no exact attribution.
 */
@Incubating
public interface ClaimExecutionAuditStore {

  /**
   * Creates a RUNNING audit row while holding the same claim fence used by cancellation and reset.
   * The job must still be RUNNING under the given claim and owner. The caller keeps the same
   * execution ID when retrying an uncertain response. A retry with the recorded identity returns
   * true while the claim remains live and leaves the existing row intact. A stale claim or an
   * already recorded execution with a different identity returns false without changing history.
   *
   * <p>Transaction attribute: {@code REQUIRED}. Store failures propagate.
   *
   * @param executionId stable ID of this execution
   * @param jobId job being executed
   * @param claimSeq sequence of the current claim
   * @param nodeId node that owns the claim
   * @param attemptNumber attempt number displayed in history
   * @param startedAt when the worker recorded execution start
   * @return whether the exact execution was recorded and its claim was still live
   */
  boolean beginClaimExecution(
      UUID executionId,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int attemptNumber,
      Instant startedAt);

  /**
   * Closes exactly this RUNNING execution as CANCELED if the store already recorded acceptance for
   * its claim. A repeat for the same accepted cancellation returns true and keeps the original end
   * time. Missing rows, legacy rows, a different identity and any other terminal history return
   * false without a write.
   *
   * <p>The worker supplies its observed exit time. Recovery supplies its observation time after the
   * owner has been abandoned. Duration is measured from the stored start and is never negative.
   * Transaction attribute: {@code REQUIRED}. Store failures propagate.
   *
   * @param executionId ID of the execution to close
   * @param jobId job to which the execution belongs
   * @param claimSeq sequence recorded when the execution began
   * @param endedAt when the outcome was observed
   * @return whether the exact accepted cancellation has been recorded in execution history
   */
  boolean finishCanceledExecution(UUID executionId, UUID jobId, long claimSeq, Instant endedAt);

  /**
   * Checks durable evidence that this job advanced beyond the given claim. The evidence may be a
   * live, terminal, or archived job record, or the recorded identity of a newer execution. Missing
   * records and evidence for the same claim return false.
   *
   * <p>Reads committed metadata without loading or decrypting the job payload. Transaction
   * attribute: {@code REQUIRES_NEW}. Store failures propagate.
   */
  default boolean hasClaimAfter(UUID jobId, long claimSeq) {
    return false;
  }

  /**
   * Records failure on the exact existing RUNNING execution of a completed claim. The watchdog can
   * know this identity before the worker receives the audit start reply. A missing, mismatched,
   * canceled, or already finished row is left alone. No row is inserted. Transaction attribute:
   * {@code REQUIRED}. Store failures propagate.
   *
   * @return whether the matching execution was updated
   */
  boolean finishFailedExecution(FailedExecution execution, long claimSeq);

  /**
   * Releases the job named by the execution under the given claim and attempt-count fence, without
   * charging an attempt. Close its exact audit row as FAILED in the same backing-store transaction
   * when the release wins. A missed release writes no execution history. Use the same release
   * semantics as {@link JobRetryStore#releaseClaim(UUID, String, Instant, int, long)}. Transaction
   * attribute: {@code REQUIRED}.
   */
  boolean releaseClaimWithFailedExecution(
      FailedExecution execution,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq);

  /** Successful execution data retained across a continuation release retry. */
  record SucceededExecution(UUID id, UUID jobId, Instant endedAt, long durationMs) {}

  /**
   * Releases the exact claim for a continuation without charging an attempt, and closes its
   * existing RUNNING audit as SUCCEEDED in the same transaction. Only the matching execution of the
   * released claim can change. Do not insert a row or overwrite a terminal or accepted-cancel
   * execution. A missing, mismatched, or ineligible audit prevents the release. A missed release
   * writes no audit history.
   *
   * <p>An empty result means this store does not support atomic continuation history and did not
   * modify the claim. Otherwise the result is whether the fenced release won. Transaction
   * attribute: {@code REQUIRED}.
   */
  default Optional<Boolean> releaseClaimWithSucceededExecution(
      SucceededExecution execution, Instant scheduledTime, int expectedAttempts, long claimSeq) {
    return Optional.empty();
  }

  /**
   * Closes a page of accepted canceled executions owned by a previous runtime using this node ID.
   * Call only during exclusive same-ID startup, after the previous runtime has been abandoned and
   * before the new runtime accepts claims. The caller establishes abandonment even when the new
   * runtime has already registered a fresh heartbeat.
   *
   * <p>Every row must match the exact stored owner and have a claim sequence, accepted cancellation
   * marker and RUNNING audit status. Apply the same close as {@link #finishCanceledExecution}.
   * Legacy rows and previously closed rows stay unchanged.
   *
   * <p>For a positive limit, a zero result means no eligible rows remain. Report unresolved
   * contention as a store failure. Each positive result reports actual transitions, allowing the
   * caller to request pages until it receives zero. Each page runs in a new backing-store
   * transaction and never joins the caller's transaction. Transaction attribute: {@code
   * REQUIRES_NEW}.
   *
   * @param nodeId exact stored owner of the previous runtime's executions
   * @param endedAt when startup recovery observed the abandoned executions
   * @param limit maximum rows to close, with a nonpositive limit doing no work
   * @return number of executions closed in this call
   */
  int closeCanceledExecutionsForNode(String nodeId, Instant endedAt, int limit);
}
