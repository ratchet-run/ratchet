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
package run.ratchet.ri.core.internal;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalDelivery;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobTerminalStore;

/** Settles terminal conditions the worker detects before invoking the job body. */
final class AttemptAdmission {
  private static final Logger log = Logger.getLogger(JobTask.class);
  private final AttemptOutcome owner;
  private final JobTask worker;
  private final JobTerminalStore jobStore;
  private final PostExecutionHandler lifecycle;

  AttemptAdmission(
      AttemptOutcome owner,
      JobTask worker,
      JobTerminalStore jobStore,
      PostExecutionHandler lifecycle) {
    this.owner = owner;
    this.worker = worker;
    this.jobStore = jobStore;
    this.lifecycle = lifecycle;
  }

  boolean skipStaleClaim(
      JobClaimDto claim,
      JobEntity job,
      String nodeId,
      boolean transactional,
      @Nullable Long loadedClaimSeq) {
    if (job.getStatus() == JobStatus.RUNNING
        && (job.getPickedBy() == null || nodeId.equals(job.getPickedBy()))
        && (!transactional || Objects.equals(loadedClaimSeq, claim.claimSeq()))) return false;

    log.infof(
        "Job %s claim no longer owned by this node (status=%s, pickedBy=%s) - skipping execution",
        claim.id(), job.getStatus(), job.getPickedBy());
    worker.releaseHeldBusinessKey(claim.id(), job.getBusinessKey(), claim.claimSeq());
    return true;
  }

  void closedBatch(UUID jobId, JobEntity jobEntity, BatchRetryGuard.ParentState parentState) {
    // Completion fences the worker claim and atomically releases its reservation and
    // counts the child. An older task must not cancel a recovered RUNNING attempt.
    Instant now = worker.effective().instant();
    if (jobStore
        .commitCompletion(
            new JobCompletionPlan(
                jobId,
                JobStatus.RUNNING,
                JobStatus.CANCELED,
                null,
                null,
                null,
                jobEntity.getAttempts(),
                now,
                now,
                0L,
                0L,
                jobEntity.getDependsOn(),
                null,
                List.of(),
                worker.expectedClaimSeq(),
                worker.claimAttempts(),
                List.of(),
                null,
                null))
        .committed()) {
      owner.recordWrite();
    } else {
      worker.warnRejectedOwnerWrite();
    }
    log.infof(
        "Job %s not started: batch %s is closed (parent %s)",
        jobId, jobEntity.getDependsOn(), parentState.description());
  }

  void unboundPayload(JobEntity jobEntity, IllegalStateException unbound) {
    try {
      if (worker.history().hasTrackedExecution()) {
        JobEntity snapshot =
            PostExecutionHandler.completionSnapshot(jobEntity, jobEntity.getStatus());
        worker.settleTrackedTerminal(
            () ->
                lifecycle.moveToDlqAndHandlePermanentFailure(
                    snapshot, unbound, worker.claimAttempts()),
            () -> {
              owner.recordWrite();
              worker
                  .history()
                  .acceptedFailure(
                      unbound.getClass().getName(), worker.sanitizeError(unbound), null);
            },
            this::unboundPayloadRejected);
      } else {
        if (worker.history().execution() != null)
          worker
              .history()
              .terminalFailure(unbound.getClass().getName(), worker.sanitizeError(unbound));
        if (lifecycle.moveToDlqAndHandlePermanentFailure(
            jobEntity, unbound, worker.claimAttempts())) {
          owner.recordWrite();
        } else {
          unboundPayloadRejected(TerminalDelivery.INLINE);
        }
      }
    } catch (Throwable finalizationFailure) {
      log.errorf(
          finalizationFailure,
          "Job %s unbound batch callback finalization rolled back; stale-RUNNING recovery"
              + " will retry it",
          jobEntity.getId());
    }
  }

  private void unboundPayloadRejected(TerminalDelivery delivery) {
    worker.markAttemptSuperseded();
    if (delivery == TerminalDelivery.INLINE) {
      if (worker.jobWasCanceled()) worker.handleCanceledDuringExecution(worker.cancelStart());
    } else {
      worker.finishCancellationAfterTerminalMiss();
    }
  }

  /**
   * Moves a job whose payload failed to decrypt during hydration to a terminal FAILED state without
   * retry. The entity never finished hydrating, so a lightweight claim snapshot is passed to the
   * {@link PostExecutionHandler} composite that owns the terminal transition, ordered failure/DLQ
   * event registration, and batch/workflow bookkeeping in one {@code REQUIRES_NEW} transaction. If
   * that transaction fails, it rolls back as a unit and stale-RUNNING recovery can reclaim the job.
   *
   * <p>onFailure does not run here. AbstractJobRowMapper and Mongo DocumentMapper decrypt the job
   * payload, parameters, and both callback payloads as one unit: findById fails as a whole, and no
   * store read returns the callback payload alone. The claim snapshot has no callback payload. A
   * poisoned signal payload fails later in deserializeSignalPayload, after the entity loaded, and
   * goes through normal failure handling or handleFailureSafely, which runs onFailure.
   */
  void undecryptableClaim(UUID jobId, Throwable ex) {
    log.errorf(
        ex,
        "Job %s carries undecryptable payload ciphertext (poison) — moving to FAILED/DLQ without"
            + " retry",
        jobId);
    JobEntity poisonedJob = worker.poisonedJobSnapshot(jobId);
    try {
      if (lifecycle.moveToDlqAndHandlePermanentFailure(poisonedJob, ex, worker.claimAttempts())) {
        owner.recordWrite();
      } else {
        worker.markAttemptSuperseded();
        log.infof("Job %s already left RUNNING while poison handling was in progress", jobId);
      }
    } catch (Throwable t) {
      log.errorf(
          t,
          "Job %s poison finalization rolled back — stale-RUNNING recovery will retry it",
          jobId);
    }
  }
}
