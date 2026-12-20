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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;

/** The execution recorded for one attempt. It never grants authority to finish a claim. */
final class AttemptHistory {
  private static final Logger log = Logger.getLogger(JobTask.class);

  record Services(
      JobStore store,
      ExecutionObserver observer,
      @Nullable AttemptWrites writes,
      @Nullable ClaimExecutionAuditStore audit) {}

  /** The watchdog uses the same identity as every try of the worker's start write. */
  record Claim(
      UUID id,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int number,
      Instant startedAt,
      Clock clock) {

    Claim(UUID jobId, long claimSeq, String nodeId, int number, Clock clock) {
      this(UuidV7Factory.create(), jobId, claimSeq, nodeId, number, clock.instant(), clock);
    }

    boolean writeTo(ClaimExecutionAuditStore store) {
      return store.beginClaimExecution(id, jobId, claimSeq, nodeId, number, startedAt);
    }

    FailedExecution timeout(String errorClass, String error) {
      return new FailedExecution(
          id, jobId, number, nodeId, startedAt, clock.instant(), errorClass, error, true);
    }
  }

  private enum Reply {
    UNTRACKED,
    PENDING,
    CONFIRMED,
    UNKNOWN,
    REJECTED,
    CANCELED
  }

  private record Start(
      @Nullable Services services,
      @Nullable Claim claim,
      @Nullable JobExecutionEntity row,
      Reply reply) {
    boolean confirmed() {
      return reply == Reply.CONFIRMED;
    }

    Start withReply(Reply result) {
      return new Start(services, claim, row, result);
    }

    @Nullable JobExecutionEntity execution() {
      return reply == Reply.PENDING || reply == Reply.REJECTED ? null : row;
    }

    Instant endTime() {
      return claim == null ? Instant.now() : claim.clock().instant();
    }

    boolean existingOnly() {
      return reply == Reply.UNKNOWN || reply == Reply.CANCELED;
    }
  }

  private final @Nullable Attempt attempt;

  AttemptHistory(@Nullable Attempt attempt) {
    this.attempt = attempt;
  }

  // Only the worker publishes. The watchdog can finish the reserved row even before the worker
  // receives its reply. Publishing the result keeps that same row, including any accepted failure.
  private volatile Start start = new Start(null, null, null, Reply.UNTRACKED);
  // Serialize deferred saves with cancellation and acknowledgements. Neither reservation nor
  // the start write takes this lock, and acknowledgement never needs the attempt monitor.
  private final ReentrantLock finishLock = new ReentrantLock();

  // A replay can miss because the first write committed. Only a positive reply proves failure,
  // but an ambiguous result also bars a late generic success save for that execution.
  private @Nullable UUID uncertainFailureId;

  boolean finishLockHeldByCurrentThread() {
    return finishLock.isHeldByCurrentThread();
  }

  void beginUntracked(Services services, UUID jobId, int number, String nodeId) {
    var execution = services.observer.startExecution(jobId, number, nodeId);
    start = new Start(services, null, execution, Reply.UNTRACKED);
  }

  /** A null result means the worker lost the reservation without attempting the store write. */
  private @Nullable Start begin(
      Services services, Claim claim, Function<Supplier<Boolean>, Boolean> retry) {
    if (attempt == null) throw new IllegalStateException("Claim audit requires an attempt");
    JobExecutionEntity execution =
        JobExecutionEntity.start(claim.jobId(), claim.number(), claim.nodeId());
    execution.setId(claim.id());
    execution.setStartedAt(claim.startedAt());
    var pending = new Start(services, claim, execution, Reply.PENDING);
    synchronized (attempt) {
      if (attempt.isSuperseded() || start.claim() != null) return null;
      start = pending;
    }
    boolean recorded;
    try {
      recorded = retry.apply(() -> claim.writeTo(services.audit));
    } catch (RuntimeException | Error failure) {
      // A lost reply permits an update of this exact RUNNING row, never an insert.
      start = pending.withReply(Reply.UNKNOWN);
      throw failure;
    }
    start = pending.withReply(recorded ? Reply.CONFIRMED : Reply.REJECTED);
    return start;
  }

  private void confirmCancellation() {
    if (start.reply() != Reply.REJECTED) throw new IllegalStateException("No rejected start");
    start = start.withReply(Reply.CANCELED);
  }

  @Nullable JobExecutionEntity execution() {
    return start.execution();
  }

  boolean tracked() {
    return start.claim() != null;
  }

  @Nullable FailedExecution timeout(String errorClass, String error) {
    var claim = start.claim();
    return claim == null ? null : claim.timeout(errorClass, error);
  }

  void finishTimeout(String errorClass, String error) {
    var published = start;
    var claim = published.claim();
    if (claim == null) return;
    var failure = claim.timeout(errorClass, error);
    finishClaimFailure(failure, "timed-out", () -> true);
  }

  @Nullable FailedExecution failure(@Nullable String errorClass, String error, @Nullable Instant endedAt) {
    finishLock.lock();
    try {
      var published = start;
      var execution = published.execution();
      if (execution == null
          || execution.getId() == null
          || execution.getStatus() != ExecutionStatus.RUNNING) return null;
      if (endedAt == null) endedAt = published.endTime();
      return new FailedExecution(
          execution.getId(),
          execution.getJobId(),
          execution.getAttempt(),
          execution.getNodeId(),
          execution.getStartedAt(),
          endedAt,
          errorClass,
          error,
          published.existingOnly());
    } finally {
      finishLock.unlock();
    }
  }

  void acknowledge(FailedExecution history) {
    finishLock.lock();
    try {
      var execution = start.row();
      if (execution != null
          && history.id().equals(execution.getId())
          && execution.getStatus() == ExecutionStatus.RUNNING)
        execution.markFailed(history.errorClass(), history.errorMessage(), history.endedAt());
    } finally {
      finishLock.unlock();
    }
  }

  boolean beginTracked(
      Services services,
      Claim claim,
      Function<Supplier<Boolean>, Boolean> retry,
      Consumer<Instant> canceledAt) {
    var start = begin(services, claim, retry);
    if (start == null) return false;
    if (start.confirmed()) return true;
    UUID jobId = claim.jobId();
    long claimSeq = claim.claimSeq();
    boolean canceled;
    try {
      canceled = retry.apply(() -> services.store.wasCanceledUnderClaim(jobId, claimSeq));
    } catch (RuntimeException unavailable) {
      // A rejected start may belong to another worker of this claim. Resolve only cancellation.
      if (services.writes != null && AttemptCompletions.isTransientStoreFailure(unavailable)) {
        services.writes.deferGuardedOutcome(
            "fenced start cancellation for job " + jobId,
            () ->
                retryClaimHistory(
                    jobId,
                    () -> {
                      if (!services.store.wasCanceledUnderClaim(jobId, claimSeq)) return;
                      try {
                        finishClaimCancellation(start.row(), claim.clock().instant());
                      } finally {
                        attempt.finishCancelFoundByTimeout();
                      }
                    }));
      } else {
        log.warnf(unavailable, "Job %s fenced start cancellation left to recovery", jobId);
      }
      return false;
    }
    if (canceled) {
      confirmCancellation();
      canceledAt.accept(claim.startedAt());
    }
    return false;
  }

  private void finishClaimFailure(
      FailedExecution failure, String reason, BooleanSupplier eligible) {
    var published = start;
    var services = published.services();
    long claimSeq = published.claim().claimSeq();
    Runnable settle =
        () -> {
          finishLock.lock();
          try {
            // Recheck discard authority after waiting for any concurrent save. A failed probe
            // must retry without making the execution look like it had an uncertain write.
            if (!eligible.getAsBoolean()) return;
            boolean updated;
            try {
              updated = services.audit.finishFailedExecution(failure, claimSeq);
            } catch (RuntimeException uncertain) {
              uncertainFailureId = failure.id();
              throw uncertain;
            }
            if (updated) acknowledge(failure);
          } finally {
            finishLock.unlock();
          }
        };
    try {
      settle.run();
    } catch (RuntimeException storeFailure) {
      if (services.writes != null && AttemptCompletions.isTransientStoreFailure(storeFailure)) {
        log.warnf(storeFailure, "Job %s %s execution will be retried", failure.jobId(), reason);
        services.writes.deferGuardedOutcome(
            reason + " execution history for job " + failure.jobId(),
            () -> retryClaimHistory(failure.jobId(), settle));
      } else {
        log.warnf(storeFailure, "Job %s %s execution left to recovery", failure.jobId(), reason);
      }
    }
  }

  void cancel(JobEntity job, Instant startedAt, Instant endTime) {
    long executionMs = Duration.between(startedAt, endTime).toMillis();

    finishLock.lock();
    try {
      job.setExecutionStartTime(startedAt);
      job.setExecutionEndTime(endTime);
      job.setExecutionDurationMs(executionMs);

      var currentExecution = execution();
      if (currentExecution != null && currentExecution.getStatus() != ExecutionStatus.CANCELED) {
        if (!tracked()) {
          currentExecution.markCanceled();
          saveFinishedExecution(currentExecution);
        } else {
          finishClaimCancellation(currentExecution, endTime);
        }
      }
    } finally {
      finishLock.unlock();
    }
  }

  private void finishClaimCancellation(JobExecutionEntity execution, Instant endedAt) {
    var services = start.services();
    var audit = services.audit;
    UUID executionId = execution.getId();
    UUID jobId = execution.getJobId();
    long claimSeq = start.claim().claimSeq();
    Runnable finish =
        () -> {
          finishLock.lock();
          try {
            if (audit.finishCanceledExecution(executionId, jobId, claimSeq, endedAt)
                && start.row() == execution
                && executionId.equals(execution.getId())
                && execution.getStatus() == ExecutionStatus.RUNNING)
              execution.markCanceled(endedAt);
          } finally {
            finishLock.unlock();
          }
        };
    try {
      finish.run();
    } catch (RuntimeException failure) {
      if (services.writes != null && AttemptCompletions.isTransientStoreFailure(failure)) {
        log.warnf(
            failure, "Job %s canceled execution could not be closed; scheduling retry", jobId);
        services.writes.deferGuardedOutcome(
            "canceled execution history for job " + jobId, () -> retryClaimHistory(jobId, finish));
      } else {
        log.warnf(failure, "Job %s canceled execution left to recovery", jobId);
      }
    }
  }

  private void retryClaimHistory(UUID jobId, Runnable finish) {
    try (var permit = attempt.enterFreshFinalization()) {
      // Recovery handles unfinished history once finalization has closed.
      if (permit == null) return;
      try {
        finish.run();
      } catch (RuntimeException failure) {
        if (AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
        log.warnf(failure, "Job %s claim-bound execution history left to recovery", jobId);
      }
    }
  }

  private void saveFinishedExecution(JobExecutionEntity currentExecution) {
    var services = start.services();
    var jobId = currentExecution.getJobId();
    Runnable save = () -> services.observer.saveExecution(currentExecution);
    try {
      save.run();
    } catch (RuntimeException | Error failure) {
      log.warnf(failure, "Job %s could not save its execution history; retrying", jobId);
      try {
        save.run();
      } catch (RuntimeException | Error retryFailure) {
        if (services.writes != null && AttemptCompletions.isTransientStoreFailure(retryFailure)) {
          retryHistory(currentExecution);
          return;
        }
        log.errorf(
            retryFailure,
            "Job %s could not save its execution history; the row keeps the earlier status",
            jobId);
      }
    }
  }

  boolean hasTrackedExecution() {
    var published = start;
    return published.claim() != null && published.execution() != null;
  }

  void deferredFailure(@Nullable String errorClass, String error) {
    deferredFailure(errorClass, error, null);
  }

  void terminalFailure(String errorClass, String error) {
    var services = start.services();
    finishLock.lock();
    try {
      var execution = execution();
      if (execution == null || execution.getStatus() != ExecutionStatus.RUNNING) return;
      execution.markFailed(errorClass, error);
      services.observer.saveExecution(execution);
    } finally {
      finishLock.unlock();
    }
  }

  /**
   * Retry an unsaved cooperative failure before processing the timeout. Once saved, only the
   * transition can be retried. The transition runs outside the history lock.
   */
  Runnable cooperativeTimeoutFinisher(boolean saved, Runnable process) {
    var published = start;
    return new Runnable() {
      private boolean pending = !saved && published.execution() != null;

      @Override
      public void run() {
        finishLock.lock();
        try {
          if (pending) {
            published.services().observer.saveExecution(published.execution());
            pending = false;
          }
        } finally {
          finishLock.unlock();
        }
        process.run();
      }
    };
  }

  void succeed() {
    finishLock.lock();
    try {
      var execution = execution();
      // Atomic release already acknowledged success. A late completion cannot replace cancellation.
      if (execution == null || execution.getStatus() != ExecutionStatus.RUNNING) return;
      if (uncertainFailureId != null && uncertainFailureId.equals(execution.getId())) return;
      execution.markSucceeded();
      saveFinishedExecution(execution);
    } finally {
      finishLock.unlock();
    }
  }

  record NoChargeRelease(AttemptRelease.Request request, @Nullable Runnable accepted) {}

  NoChargeRelease noChargeRelease(
      UUID jobId,
      String reason,
      Instant scheduled,
      int attempts,
      long claimSeq,
      String errorClass,
      Supplier<String> error) {
    var services = start.services();
    if (!hasTrackedExecution()) {
      try {
        acceptedFailure(errorClass, error.get(), null);
      } catch (Throwable failure) {
        // The claim must be given back even when its history row cannot be saved.
        log.warnf(failure, "Job %s could not save its history before its release", jobId);
      }
    }
    var failed = hasTrackedExecution() ? failure(errorClass, error.get(), null) : null;
    var request =
        new AttemptRelease.Request(
            jobId,
            reason,
            scheduled,
            attempts,
            claimSeq,
            failed == null
                ? null
                : () ->
                    services.audit.releaseClaimWithFailedExecution(
                        failed, reason, scheduled, attempts, claimSeq));
    return new NoChargeRelease(request, failed == null ? null : () -> acknowledge(failed));
  }

  void deferredFailure(
      @Nullable String errorClass, String errorMessage, @Nullable Instant endedAt) {
    if (!hasTrackedExecution()) acceptedFailure(errorClass, errorMessage, endedAt);
  }

  void acceptedFailure(
      @Nullable String errorClass, String errorMessage, @Nullable Instant endedAt) {
    var published = start;
    var services = published.services();
    JobExecutionEntity execution = published.execution();
    if (execution == null) return;
    if (published.existingOnly()) {
      var failure = failure(errorClass, errorMessage, endedAt);
      if (failure != null) {
        finishClaimFailure(failure, "failed", () -> true);
      }
      return;
    }
    finishLock.lock();
    try {
      if (execution.getStatus() != ExecutionStatus.RUNNING) return;
      execution.markFailed(
          errorClass, errorMessage, endedAt == null ? published.endTime() : endedAt);
      try {
        services.observer.saveExecution(execution);
      } catch (RuntimeException failure) {
        log.warnf(
            failure, "Job %s could not save deferred execution failure", execution.getJobId());
        if (AttemptCompletions.isTransientStoreFailure(failure) && services.writes != null)
          retryHistory(execution);
      }
    } finally {
      finishLock.unlock();
    }
  }

  private void retryHistory(JobExecutionEntity execution) {
    var services = start.services();
    services.writes.retryOutcome(
        "execution history save for job " + execution.getJobId(),
        () -> {
          finishLock.lock();
          try {
            if (execution.getStatus() != ExecutionStatus.RUNNING) {
              try {
                AttemptWrites.errorsAsExceptions(() -> services.observer.saveExecution(execution));
              } catch (RuntimeException saveFailure) {
                if (AttemptCompletions.isTransientStoreFailure(saveFailure)) throw saveFailure;
                log.warnf(
                    saveFailure,
                    "Job %s could not save deferred execution history; stopping retry",
                    execution.getJobId());
              }
            }
          } finally {
            finishLock.unlock();
          }
        });
  }

  @Nullable BooleanSupplier continuationReleaseWrite(Instant scheduled, int attempts) {
    var services = start.services();
    JobExecutionEntity execution = execution();
    if (!tracked() || execution == null) return null;
    var audit = services.audit;
    var claim = start.claim();
    long claimSeq = claim.claimSeq();
    Instant endedAt = claim.clock().instant();
    var succeeded =
        new SucceededExecution(
            execution.getId(),
            execution.getJobId(),
            endedAt,
            Math.max(0, endedAt.toEpochMilli() - execution.getStartedAt().toEpochMilli()));
    return () -> {
      var released =
          audit.releaseClaimWithSucceededExecution(succeeded, scheduled, attempts, claimSeq);
      if (released.isEmpty()) {
        return services.store.releaseClaim(succeeded.jobId(), null, scheduled, attempts, claimSeq);
      }
      if (released.get()) {
        finishLock.lock();
        try {
          if (execution.getStatus() == ExecutionStatus.RUNNING) execution.markSucceeded(endedAt);
        } finally {
          finishLock.unlock();
        }
      }
      return released.get();
    };
  }

  void discard() {
    if (hasTrackedExecution()) {
      finishDiscardedClaimExecution();
    } else {
      deferredFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
    }
  }

  private void finishDiscardedClaimExecution() {
    var services = start.services();
    if (attempt == null || attempt.isRevoked()) return;
    try (var permit = attempt.enterFreshFinalization()) {
      if (permit == null) return;
      var discarded = failure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, null);
      if (discarded == null) return;
      long claimSeq = start.claim().claimSeq();
      finishClaimFailure(
          discarded,
          "discarded",
          () -> {
            // An absent live row can mean the original claim already accepted a terminal result.
            // Require a newer durable sequence before recording a discard.
            var liveClaim = services.store.currentClaim(discarded.jobId()).orElse(null);
            boolean newer = liveClaim != null && liveClaim.claimSeq() > claimSeq;
            if (!newer && !attempt.isRevoked()) {
              newer = services.audit.hasClaimAfter(discarded.jobId(), claimSeq);
            }
            return newer && !attempt.isRevoked();
          });
    }
  }
}
