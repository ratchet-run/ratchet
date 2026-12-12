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

import java.io.Serial;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.KeyRule;
import run.ratchet.api.Nullable;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.exception.JobTimeoutException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.internal.Attempt.FailureSource;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalDelivery;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalSettlement;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.dto.JobCompletionPlan.BatchAssociationChanged;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobRetryStore.RetryDisposition;
import run.ratchet.store.spi.JobStore;

/** Settles ordinary worker failures for one claim and carries accepted writes past worker exit. */
final class AttemptFailure {
  private static final Logger log = Logger.getLogger(JobTask.class);

  /** Worker-bound operations on checkpoints, execution history and the current span. */
  interface Effects {
    boolean workerInterrupted();

    void waitForGuardedRecovery() throws InterruptedException;

    void flushState();

    @Nullable JobExecutionEntity execution();

    void saveTerminalHistory(String errorClass, String error);

    boolean hasTrackedHistory();

    void saveAcceptedHistory(String errorClass, String error, @Nullable Instant endedAt);

    default void saveDeferredHistory(@Nullable String errorClass, String error) {
      saveDeferredHistory(errorClass, error, null);
    }

    void saveDeferredHistory(@Nullable String errorClass, String error, @Nullable Instant endedAt);

    void finishDiscardedHistory();

    @Nullable FailedExecution failedHistory(String errorClass, String error);

    void acknowledgeFailedHistory(FailedExecution history);

    void recordCancellation();

    void spanFailure(String errorClass, String error, int number);
  }

  record Services(
      JobStore store,
      PostExecutionHandler lifecycle,
      PreExecutionValidator validator,
      RetryPolicy policy,
      AttemptWrites writes,
      ExecutionObserver observer,
      LifecycleCallbackInvoker callbacks,
      HeldKeyReleases holds,
      Clock clock,
      NodeIdentityProvider nodes,
      ErrorSanitizer sanitizer,
      @Nullable JobTimeoutHandler timeoutHandler) {}

  private final AttemptOutcome outcome;
  private final @Nullable Attempt attempt;
  private final JobEntity job;
  private final int claimAttempts;
  private final @Nullable Long claimSeq;
  private final @Nullable String businessKey;
  private final Services services;
  private final Effects effects;
  // Once the worker chooses a closed-parent terminal, only this retry can finish that claim.
  private volatile WorkerRetry closedParentRetry;
  // The failure-handling backstop must propagate VM termination from the delay policy.
  private volatile @Nullable Error fatalRetryDelay;

  AttemptFailure(
      AttemptOutcome outcome,
      @Nullable Attempt attempt,
      JobEntity job,
      int claimAttempts,
      @Nullable Long claimSeq,
      @Nullable String businessKey,
      Services services,
      Effects effects) {
    this.outcome = outcome;
    this.attempt = attempt;
    this.job = job;
    this.claimAttempts = claimAttempts;
    this.claimSeq = claimSeq;
    this.businessKey = businessKey;
    this.services = services;
    this.effects = effects;
  }

  void bodyThrew(Throwable ex) {
    FailureSource source =
        attempt == null
            ? FailureSource.WORKER
            : attempt.classifyFailure(services.timeoutHandler != null, ex, this::jobWasCanceled);
    if (source == FailureSource.USER_CANCEL) {
      canceled();
      return;
    }
    // Watchdog ownership is claimed before the interrupt marker is published. Tracked history
    // can finish only after the worker confirms a newer durable claim.
    if (source == FailureSource.SUPERSEDED) {
      if (effects.hasTrackedHistory()) {
        effects.finishDiscardedHistory();
        return;
      }
      log.infof("Job %s attempt superseded — deferring failure to its owner", job.getId());
      saveDeferredExecutionFailure(
          isWatchdogOwnedInterrupt(ex)
              ? JobTimeoutHandler.hardTimeoutException(attempt.timeoutSeconds())
              : ex);
      return;
    }
    boolean cooperativeStop = source == FailureSource.COOPERATIVE_TIMEOUT;
    if (!cooperativeStop) {
      log.errorf(
          ex, "Job %s failed with %s: %s", job.getId(), ex.getClass().getName(), ex.getMessage());
    }

    // The hard-timeout watchdog interrupted this worker and already owns the retry/finalize for the
    // timeout (including the attempt increment). Defer to it so a single timeout does not burn two
    // attempts. A non-watchdog interrupt is not marked and falls through to count as normal.
    if (isWatchdogOwnedInterrupt(ex)) {
      log.infof(
          "Job %s interrupted by hard-timeout watchdog — deferring retry to the watchdog",
          job.getId());
      logIfTimeout(job.getId(), ex);
      saveDeferredExecutionFailure(
          attempt == null ? ex : JobTimeoutHandler.hardTimeoutException(attempt.timeoutSeconds()));
      return;
    }

    String sanitized = sanitizeError(services.sanitizer, ex);

    if (cooperativeStop) {
      cooperativeStop(ex, sanitized);
      return;
    }
    if (attempt != null && !attempt.holdTimeoutForWorker()) {
      log.infof(
          "Job %s timeout claimed by the watchdog first — deferring failure to the watchdog",
          job.getId());
      saveDeferredExecutionFailure(ex);
      return;
    }
    handleHeldFailure(ex, sanitized);
    leaveUnconfirmedCancelToWatchdog();
  }

  private void cooperativeStop(Throwable ex, String sanitized) {
    // The job stopped itself after a cancellation request. Whoever claims the attempt first (this
    // worker or the hard-timeout watchdog) runs the transition. On worker failure, hand it back
    // to the watchdog, or retry here if the watchdog already passed while the worker owned it.
    // Both paths retain the baseline so a committed increment is not repeated on a re-run.
    if (attempt.claimTimeoutForWorker()) {
      effects.flushState();
      if (jobWasCanceled()) {
        canceled();
        return;
      }
      log.infof("Job %s stopped cooperatively after cancellation was requested", job.getId());
      boolean executionSaved = false;
      try {
        if (!effects.hasTrackedHistory()) {
          effects.saveTerminalHistory(ex.getClass().getName(), sanitized);
        }
        executionSaved = true;
        services.timeoutHandler.processCooperativeTimeout(attempt);
      } catch (RuntimeException failure) {
        log.warnf(
            failure,
            "Job %s cooperative timeout handling failed; handing the timeout back to the"
                + " watchdog",
            job.getId());
        if (attempt.handBackTimeoutToWatchdog()) {
          return;
        }
        Runnable finish =
            attempt.cooperativeTimeoutFinisher(
                services.timeoutHandler,
                services.observer,
                executionSaved ? null : effects.execution());
        if (services.writes != null) {
          services.writes.retryOutcome("cooperative timeout for job " + job.getId(), finish);
        } else {
          try {
            finish.run();
          } catch (RuntimeException retryFailure) {
            log.errorf(
                retryFailure,
                "Job %s cooperative timeout handling failed without a retry scheduler",
                job.getId());
          }
        }
      }
      // A cancel that committed after the check above made the timeout transition miss.
      Miss miss = attempt.outcome().retryMiss();
      if (attempt.isSuperseded() && (miss == Miss.CANCELED || (miss == null && jobWasCanceled()))) {
        canceled();
      }
    } else {
      log.infof(
          "Job %s stopped after the hard-timeout watchdog claimed it — deferring to the watchdog",
          job.getId());
      saveDeferredExecutionFailure(ex);
    }
  }

  void bodyThrewSafely(Throwable failure) {
    if (failure instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
    if (closedParentRetry != null) {
      closedParentRetry.reportUnresolved(failure);
      return;
    }
    try {
      bodyThrew(failure);
    } catch (Throwable handlingError) {
      if (handlingError instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
      if (closedParentRetry != null) {
        closedParentRetry.reportUnresolved(handlingError);
        return;
      }
      finishAfterError(failure, handlingError);
    }
  }

  private void finishAfterError(Throwable t, Throwable failureHandlingError) {
    if (attempt != null && attempt.isSuperseded()) {
      saveDeferredExecutionFailure(t);
      leaveUnconfirmedCancelToWatchdog();
      return;
    }
    log.errorf(
        failureHandlingError,
        "Job %s failure handling itself failed, forcing FAILED status",
        job.getId());
    String safeError;
    try {
      safeError = services.sanitizer.sanitize(t);
    } catch (Throwable sanitizerError) {
      safeError = t.getClass().getName();
    }
    if (attempt != null && !attempt.holdTimeoutForWorker()) {
      log.infof(
          "Job %s timeout owned by the watchdog — deferring forced failure to the watchdog",
          job.getId());
      saveDeferredExecutionFailure(t);
      return;
    }
    boolean failed = false;
    try {
      if (effects.hasTrackedHistory()) {
        String error = safeError;
        outcome.settleTrackedTerminal(
            "forced FAILED write for job " + job.getId(),
            services.writes,
            () -> writeForcedFailure(error),
            delivery -> {
              acknowledgeForcedFailure(job);
              recordForcedFailure(t, error);
            },
            this::rejectTrackedFailure);
      } else {
        failed = forceFailure(safeError);
      }
    } catch (Throwable lastResort) {
      saveDeferredExecutionFailure(t);
      outcome.deferFailure();
      log.warnf("Job %s forced FAILED write is retried until it lands", job.getId());
      if (services.writes != null) {
        services.writes.retryOutcome(
            "forced FAILED write for job " + job.getId(), forcedFailureFinisher(safeError, t));
      } else {
        log.errorf(
            "Job %s has no outcome retry helper; leaving forced failure to orphan recovery",
            job.getId());
      }
    }
    if (failed) recordForcedFailure(t, safeError);
    leaveUnconfirmedCancelToWatchdog();
  }

  private void recordForcedFailure(Throwable failure, String error) {
    effects.saveAcceptedHistory(failure.getClass().getName(), error, null);
    invokeOnFailureAfterLastResort(failure);
  }

  private Runnable forcedFailureFinisher(String safeError, Throwable failure) {
    // Retries may outlive the worker, so use a copy and captured collaborators.
    JobEntity copy = PostExecutionHandler.completionSnapshot(job, job.getStatus());
    copy.setOnFailurePayload(job.getOnFailurePayload());
    copy.setParams(job.getParams());
    copy.setCallerPrincipal(job.getCallerPrincipal());
    Runnable afterCommitted =
        effects.hasTrackedHistory()
            ? () -> effects.saveAcceptedHistory(failure.getClass().getName(), safeError, null)
            : null;
    return forcedFailureFinisher(copy, safeError, failure, null, null, afterCommitted);
  }

  private Runnable forcedFailureFinisher(
      JobEntity copy,
      String safeError,
      Throwable failure,
      @Nullable Predicate<JobEntity> guardedWrite,
      @Nullable Runnable retryMiss,
      @Nullable Runnable afterCommitted) {
    ForcedFailureState state = new ForcedFailureState();
    Runnable finishMiss =
        () -> {
          try {
            if (retryMiss != null) {
              retryMiss.run();
              return;
            }
            if (attempt != null
                && AttemptOutcome.classifyMiss(services.store, copy.getId(), attempt.claimSeq())
                    == Miss.CANCELED) {
              attempt.finishCancelFoundByTimeout();
            }
          } catch (RuntimeException cancelError) {
            if (!AttemptCompletions.isTransientStoreFailure(cancelError)) {
              log.errorf(
                  cancelError,
                  "Job %s could not classify a missed failure transition; retrying",
                  copy.getId());
            }
            throw cancelError;
          }
        };
    return () -> {
      if (state.finished) return;
      if (state.missed) {
        try (var permit = outcome.enterFreshFinalization()) {
          if (permit != null) finishMiss.run();
        }
        return;
      }
      copy.setLastError(safeError);
      boolean committed;
      if (state.proof != null) {
        committed = state.proof.confirm();
        state.proof = null;
        if (!committed && attempt != null && attempt.isRevoked()) return;
      } else {
        committed = false;
      }
      if (!committed) {
        try (var permit = outcome.enterFreshFinalization()) {
          if (permit == null) return;
          committed =
              guardedWrite != null
                  ? guardedWrite.test(copy)
                  : services.lifecycle.completeFailure(
                      copy, JobStatus.RUNNING, false, claimAttempts);
        } catch (AttemptOutcome.UnconfirmedCompletion unknown) {
          if (effects.hasTrackedHistory() && guardedWrite == null) state.proof = unknown;
          throw unknown;
        }
      }
      if (committed) {
        state.finished = true;
        acknowledgeForcedFailure(copy);
        if (afterCommitted != null) {
          try {
            afterCommitted.run();
          } catch (Throwable notificationFailure) {
            log.errorf(
                notificationFailure,
                "Job %s forced FAILED write committed but notification failed",
                copy.getId());
          }
        }
        if (services.callbacks != null) {
          try {
            services.callbacks.invokeOnFailureInJobContext(copy, failure);
          } catch (Throwable callbackError) {
            log.errorf(
                callbackError,
                "Job %s onFailure callback failed after last-resort failure handling",
                copy.getId());
          }
        }
      } else {
        state.missed = true;
        try {
          if (attempt != null) attempt.markSuperseded();
        } catch (Throwable supersedeError) {
          log.errorf(supersedeError, "Job %s could not mark its attempt superseded", copy.getId());
        }
        finishMiss.run();
      }
    };
  }

  private static final class ForcedFailureState {
    private boolean finished;
    private boolean missed;
    private @Nullable AttemptOutcome.UnconfirmedCompletion proof;
  }

  private boolean writeForcedFailure(String safeError) {
    job.setLastError(safeError);
    return services.lifecycle.completeFailure(job, JobStatus.RUNNING, false, claimAttempts);
  }

  private void acknowledgeForcedFailure(JobEntity completed) {
    outcome.recordWrite();
    completed.setStatus(JobStatus.FAILED);
  }

  private boolean forceFailure(String safeError) {
    if (writeForcedFailure(safeError)) {
      acknowledgeForcedFailure(job);
      return true;
    } else {
      markAttemptSuperseded();
      // A cancel that was already handled is not counted again.
      if (!outcome.cancelHandled() && jobWasCanceled()) canceled();
      if (!outcome.cancelHandled()) {
        effects.saveDeferredHistory(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      }
    }
    return false;
  }

  private void invokeOnFailureAfterLastResort(Throwable t) {
    if (services.callbacks == null) {
      return;
    }
    try {
      if (JobContext.currentOrNull() != null) {
        services.callbacks.invokeOnFailure(job, t);
      } else {
        services.callbacks.invokeOnFailureInJobContext(job, t);
      }
    } catch (Throwable callbackError) {
      log.errorf(
          callbackError,
          "Job %s onFailure callback failed after last-resort failure handling",
          job.getId());
    }
  }

  /**
   * After a held failure that wrote no outcome and confirmed no cancel, for example a missed write
   * whose cancel read failed, hands the timeout back so the watchdog checks for that cancel at the
   * deadline. Its writes are fenced on this claim, so it cannot decide the attempt again. If the
   * watchdog already passed, it will not check, so the worker reads the status once more itself.
   */
  private void leaveUnconfirmedCancelToWatchdog() {
    if (attempt == null || !attempt.needsCancelRecheckAfterFailure()) return;
    // The read runs with the interrupt cleared, as the watchdog's own cancel check does.
    boolean interrupted = Thread.interrupted();
    try {
      if (AttemptOutcome.classifyMiss(services.store, attempt.jobId(), attempt.claimSeq())
          == Miss.CANCELED) {
        canceled();
      }
    } catch (RuntimeException e) {
      log.warnf(
          e, "Job %s could not check for a cancel that beat its failure write", attempt.jobId());
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  /** Retains an accepted retry across transient parent, delay and store failures. */
  private void handleHeldFailure(Throwable ex, String sanitized) {
    effects.flushState();

    // Non-retryable: skip retry count increment
    if (services.validator.shouldNotRetry(ex)) {
      // The stored count is not incremented, but observers get the 1-based attempt that failed.
      int failedAttempt = job.getAttempts() + 1;
      logIfTimeout(job.getId(), ex);
      handleNonRetryableFailure(ex, job.getAttempts(), sanitized, failedAttempt);
      return;
    }

    // The terminal write or the retry write applies this charge under the original count fence.
    int failedAttempt = Math.addExact(claimAttempts, 1);
    job.setAttempts(failedAttempt);
    logIfTimeout(job.getId(), ex);
    if (!AttemptRetryRule.allows(services.policy, job.getMaxRetries(), failedAttempt, ex)) {
      if (transitionToDlq(ex, failedAttempt, sanitized, failedAttempt, null)) {
        log.errorf(ex, "Job %s moved to DLQ after %s attempts", job.getId(), failedAttempt);
      }
      return;
    }

    WorkerRetry retry = new WorkerRetry(ex, sanitized, failedAttempt);
    ClaimRetryResult result;
    try {
      result = retry.write();
    } catch (RuntimeException failure) {
      retry.defer(failure);
      return;
    }
    switch (result.disposition()) {
      case CANCELED_UNDER_CLAIM -> {
        outcome.recordRetryMiss(Miss.CANCELED);
        markAttemptSuperseded();
        canceled();
      }
      case SUPERSEDED -> {
        outcome.recordRetryMiss(Miss.SUPERSEDED);
        warnRejectedOwnerWrite();
      }
      case PARENT_CLOSED -> {
        retry.useClosedParent(result);
        job.setJobType(JobExecutionType.BATCH_CHILD);
        job.setDependsOn(result.parentId());
        boolean committed;
        try {
          committed = completeWorkerFailure(ex, failedAttempt, sanitized, retry);
        } catch (RuntimeException failure) {
          retry.prepareTerminal(true);
          retry.replanIfAssociationChanged(failure);
          retry.finishOrDefer();
          return;
        }
        if (committed) {
          log.errorf(ex, "Job %s moved to DLQ after %s attempts", job.getId(), failedAttempt);
        }
        if (!outcome.cancelHandled()) recordWorkerFailure(ex, failedAttempt, sanitized);
      }
      case SCHEDULED -> {
        retry.markScheduled(job);
        services.observer.publishEvent(retry.event(job));
        if (retry.backoff > 0) services.observer.scheduleDelayedJobReadyCallback(retry.backoff);
        log.warnf(
            "Job %s retrying in %s ms (attempt %s/%s) due to: %s: %s",
            job.getId(),
            retry.backoff,
            failedAttempt,
            job.getMaxRetries(),
            ex.getClass().getName(),
            ex.getMessage());
        recordWorkerFailure(ex, failedAttempt, sanitized);
      }
    }
  }

  private void recordWorkerFailure(Throwable failure, int attemptNumber, String sanitized) {
    services.observer.recordJobFailure(job, failure, attemptNumber);
    effects.spanFailure(failure.getClass().getName(), sanitized, attemptNumber);
  }

  private static void logClosedRetryParent(JobEntity job, @Nullable JobStatus parentStatus) {
    log.infof(
        "Job %s not retried: batch %s is closed (parent %s)",
        job.getId(),
        job.getDependsOn(),
        new BatchRetryGuard.ParentState(true, parentStatus).description());
  }

  /** Retains the retry decision across a lost acknowledgement, including after the body exits. */
  private final class WorkerRetry {
    private final Throwable failure;
    private final String error;
    private final int attemptNumber;
    private final long claimSeq = AttemptFailure.this.claimSeq;
    private final int baseline = claimAttempts;
    private final Thread worker = Thread.currentThread();
    private final JobEntity snapshot =
        PostExecutionHandler.completionSnapshot(job, job.getStatus());
    private Instant timestamp;
    private long backoff;
    private Instant scheduledTime;
    private FailedExecution history;
    private Runnable terminal;
    private volatile boolean confirmedFailure;
    // Only the originating worker transfers a fatal guarded write to the drain.
    private @Nullable Error guardedWriteError;
    private boolean fatalRecoveryOffered;
    private PostExecutionHandler.GuardedFailureProof pendingProof;
    private volatile boolean guardedCommitConfirmed;

    WorkerRetry(Throwable failure, String error, int attemptNumber) {
      this.failure = failure;
      this.error = error;
      this.attemptNumber = attemptNumber;
      snapshot.setOnFailurePayload(job.getOnFailurePayload());
      snapshot.setParams(job.getParams());
      snapshot.setCallerPrincipal(job.getCallerPrincipal());
      snapshot.setMaxRetries(job.getMaxRetries());
      snapshot.setBackoffPolicy(job.getBackoffPolicy());
      snapshot.setBackoffParamMs(job.getBackoffParamMs());
    }

    ClaimRetryResult write() {
      if (scheduledTime == null) {
        // Preserve the policy's ordering: an already closed batch never asks for a delay.
        BatchRetryGuard.ParentState parent = BatchRetryGuard.check(services.store, snapshot);
        if (parent.closed()) {
          return ClaimRetryResult.parentClosed(snapshot.getDependsOn(), parent.status());
        }
        try {
          backoff =
              AttemptRetryRule.delayMillis(
                  services.policy,
                  snapshot.getBackoffPolicy(),
                  snapshot.getBackoffParamMs(),
                  attemptNumber);
        } catch (VirtualMachineError | ThreadDeath fatal) {
          fatalRetryDelay = fatal;
          throw fatal;
        } catch (RuntimeException | Error invalid) {
          throw delayFailure(invalid);
        }
        captureTimestamp();
        try {
          scheduledTime = timestamp.plusMillis(backoff);
        } catch (DateTimeException | ArithmeticException invalid) {
          throw delayFailure(invalid);
        }
      }
      prepareHistory();
      FailedExecution atomicHistory = services.store instanceof JobAuditStore ? history : null;
      ClaimRetry request =
          new ClaimRetry(
              snapshot.getId(), claimSeq, baseline, false, error, scheduledTime, atomicHistory);
      ClaimRetryResult result = services.lifecycle.retryClaim(services.store, request);
      if (result.disposition() == RetryDisposition.SCHEDULED && atomicHistory != null) {
        effects.acknowledgeFailedHistory(atomicHistory);
      } else if (result.disposition() == RetryDisposition.SCHEDULED) {
        saveAcceptedHistory();
      } else if (result.disposition() == RetryDisposition.SUPERSEDED) {
        saveFailedHistory();
      }
      return result;
    }

    private void prepareHistory() {
      if (history == null) history = effects.failedHistory(failure.getClass().getName(), error);
    }

    private void saveFailedHistory() {
      effects.saveDeferredHistory(
          failure.getClass().getName(), error, history == null ? null : history.endedAt());
    }

    private void saveAcceptedHistory() {
      effects.saveAcceptedHistory(
          failure.getClass().getName(), error, history == null ? null : history.endedAt());
    }

    void defer(RuntimeException writeFailure) {
      if (!AttemptCompletions.isTransientStoreFailure(writeFailure) || services.writes == null)
        throw writeFailure;
      finishOrDefer();
    }

    private void finishOrDefer() {
      captureTimestamp();
      outcome.deferRetry();
      prepareHistory();
      if (services.writes != null) {
        String what = "failure transition for job " + job.getId();
        var result =
            services.writes.retryOutcome(
                what, this::finishDeferred, () -> closedParentRetry == this);
        if (result == ReleaseRetries.Result.LIVE_REFUSED && closedParentRetry == this)
          recoverRefusedGuardedWrite(what, null);
      } else {
        // With no drain, try the guarded write once and replan once if it rejects the association.
        try {
          finishDeferred();
        } catch (RuntimeException failure) {
          if (!replanIfAssociationChanged(failure)) throw failure;
          finishDeferred();
        }
      }
      if (confirmedFailure) effects.spanFailure(failure.getClass().getName(), error, attemptNumber);
    }

    private boolean completeGuardedFailure(JobEntity target) {
      if (guardedCommitConfirmed) return true;
      var proof = new PostExecutionHandler.GuardedFailureProof();
      try {
        return proof.capture(
            target,
            () ->
                services.lifecycle.completeFailure(
                    target, JobStatus.RUNNING, false, baseline, true));
      } catch (AttemptOutcome.UnconfirmedCompletion unknown) {
        if (proof.hasCandidate()) pendingProof = proof;
        throw unknown;
      } catch (Error fatal) {
        pendingProof = proof;
        if (Thread.currentThread() != worker
            && proof.hasCandidate()
            && !(fatal instanceof VirtualMachineError)
            && !(fatal instanceof ThreadDeath)) {
          // The release executor already owns this write. Retain its reservation for confirmation.
          throw new RatchetTransientStoreException(
              "Guarded failure acknowledgement is unknown for " + snapshot.getId(), fatal);
        }
        if (Thread.currentThread() == worker && !fatalRecoveryOffered) guardedWriteError = fatal;
        throw fatal;
      }
    }

    private void reportUnresolved(Throwable failure) {
      if (failure instanceof Error fatal) {
        if (guardedWriteError == fatal && !fatalRecoveryOffered) handOffFatalWrite(fatal);
        throw fatal;
      }
      log.errorf(failure, "Job %s could not finish its guarded retry transition", snapshot.getId());
    }

    private void handOffFatalWrite(Error fatal) {
      // The original inline reservation has unwound. A new delayed entry owns the guarded write;
      // an Error from that entry must not create a chain of replacement reservations.
      fatalRecoveryOffered = true;
      guardedWriteError = null;
      try {
        captureTimestamp();
        prepareHistory();
      } catch (Throwable preparationFailure) {
        if (preparationFailure != fatal) fatal.addSuppressed(preparationFailure);
      }
      try {
        if (terminal == null) prepareTerminal(true);
        outcome.deferRetry();
        if (services.writes == null) {
          if (pendingProof != null && pendingProof.confirm()) {
            guardedCommitConfirmed = true;
            pendingProof = null;
            runTerminal();
          } else {
            log.errorf(
                "Job %s has no scheduler for its guarded failure recovery", snapshot.getId());
          }
          return;
        }
        String what = "guarded failure transition for job " + snapshot.getId();
        if (services.writes.deferGuardedOutcome(what, this::finishDeferred)
            == ReleaseRetries.Result.LIVE_REFUSED) recoverRefusedGuardedWrite(what, fatal);
      } catch (Throwable handoffFailure) {
        if (handoffFailure != fatal) fatal.addSuppressed(handoffFailure);
      }
    }

    private void recoverRefusedGuardedWrite(String what, @Nullable Error original) {
      do {
        // No executor accepted the reservation. This worker still owns the fenced recovery.
        if (original instanceof VirtualMachineError || original instanceof ThreadDeath) {
          log.errorf(original, "Could not schedule %s during VM or thread termination", what);
          return;
        }
        if (effects.workerInterrupted()) {
          log.warnf("Interrupted while retaining %s after scheduler refusal", what);
          return;
        }
        try {
          effects.waitForGuardedRecovery();
        } catch (InterruptedException interrupted) {
          if (original != null) original.addSuppressed(interrupted);
          return;
        }
        if (effects.workerInterrupted()) return;
        try {
          finishDeferred();
          return;
        } catch (VirtualMachineError | ThreadDeath fatal) {
          throw fatal;
        } catch (RuntimeException | Error unresolved) {
          if (original == null && unresolved instanceof Error fatal) throw fatal;
          // No new owner yet. Try the drain again before another worker-side attempt.
          log.warnf(unresolved, "Could not finish %s after scheduler refusal", what);
        }
      } while (services.writes.deferGuardedOutcome(what, this::finishDeferred)
          == ReleaseRetries.Result.LIVE_REFUSED);
    }

    private RuntimeException delayFailure(Throwable invalid) {
      if (closedParentRetry == this && !AttemptCompletions.isTransientStoreFailure(invalid))
        return new InvalidGuardedDelay(invalid);
      if (invalid instanceof RuntimeException runtime) return runtime;
      return new IllegalStateException("Retry delay policy failed", invalid);
    }

    private void useClosedParent(ClaimRetryResult result) {
      closedParentRetry = this;
      snapshot.setJobType(JobExecutionType.BATCH_CHILD);
      snapshot.setDependsOn(result.parentId());
      logClosedRetryParent(snapshot, result.parentStatus());
    }

    private boolean replanIfAssociationChanged(RuntimeException failure) {
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        if (cause instanceof BatchAssociationChanged changed) {
          snapshot.setDependsOn(changed.actualBatchId());
          terminal = null;
          return true;
        }
      }
      return false;
    }

    private void captureTimestamp() {
      if (timestamp == null) timestamp = effective().instant();
    }

    void markScheduled(JobEntity target) {
      outcome.recordWrite();
      target.setStatus(JobStatus.PENDING);
      target.setAttempts(attemptNumber);
      target.setScheduledTime(scheduledTime);
      target.setLastError(error);
    }

    JobRetryingEvent event(JobEntity target) {
      return new JobRetryingEvent(
          target.getId(),
          target.getBusinessKey(),
          target.getRecurringMasterId(),
          target.getPublicJobType(),
          target.getPriority(),
          target.getPickedBy(),
          timestamp,
          error,
          attemptNumber,
          scheduledTime);
    }

    void finishDeferred() {
      if (pendingProof != null) {
        // A revoked worker can still owe notifications for its own earlier durable commit.
        guardedCommitConfirmed = pendingProof.confirm();
        pendingProof = null;
      }
      if (!guardedCommitConfirmed && attempt != null && attempt.isRevoked()) {
        log.infof("Job %s failure transition dropped after attempt revocation", snapshot.getId());
        return;
      }
      if (guardedCommitConfirmed) {
        finishOwnedRetry();
      } else {
        try (var permit = outcome.enterFreshFinalization()) {
          if (permit != null) finishOwnedRetry();
        }
      }
    }

    private void finishOwnedRetry() {
      if (terminal != null) {
        runTerminal();
        return;
      }
      ClaimRetryResult result;
      try {
        result = write();
      } catch (InvalidGuardedDelay invalid) {
        log.errorf(
            invalid.getCause(),
            "Job %s retry delay failed, forcing FAILED status under its batch guard",
            snapshot.getId());
        prepareTerminal(true);
        runTerminal();
        return;
      } catch (Throwable writeFailure) {
        if (writeFailure instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
        // A changed association invalidates the old closure. A failed read or retry write
        // cannot establish whether this new parent permits another attempt.
        if (closedParentRetry == this) throw writeFailure;
        if (writeFailure instanceof RuntimeException runtime
            && AttemptCompletions.isTransientStoreFailure(runtime)) throw runtime;
        log.errorf(
            writeFailure,
            "Job %s retry transition failed, forcing FAILED status",
            snapshot.getId());
        prepareTerminal(false);
        runTerminal();
        return;
      }
      switch (result.disposition()) {
        case CANCELED_UNDER_CLAIM -> {
          outcome.recordRetryMiss(Miss.CANCELED);
          finishDeferredCancel();
        }
        case SUPERSEDED -> {
          outcome.recordRetryMiss(Miss.SUPERSEDED);
          warnRejectedOwnerWrite();
          if (Thread.currentThread() != worker && businessKey != null) {
            services.holds.release(snapshot.getId(), claimSeq);
          }
          recordDeferredFailure();
        }
        case PARENT_CLOSED -> {
          useClosedParent(result);
          prepareTerminal(true);
          runTerminal();
        }
        case SCHEDULED -> {
          markScheduled(snapshot);
          try {
            services.observer.publishEvent(event(snapshot));
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but event publication failed",
                snapshot.getId());
          }
          try {
            long remaining =
                Math.max(0, Duration.between(effective().instant(), scheduledTime).toMillis());
            services.observer.scheduleDelayedJobReadyCallback(remaining);
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but wake-up scheduling failed",
                snapshot.getId());
          }
          recordDeferredFailure();
          try {
            log.infof(
                "Job %s retrying at %s (attempt %s/%s) due to: %s: %s",
                snapshot.getId(),
                scheduledTime,
                attemptNumber,
                snapshot.getMaxRetries(),
                failure.getClass().getName(),
                failure.getMessage());
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but retry logging failed",
                snapshot.getId());
          }
        }
      }
    }

    private void finishDeferredCancel() {
      if (attempt != null) {
        attempt.finishCancelFoundByTimeout();
        attempt.markSuperseded();
      } else {
        try {
          canceled();
        } finally {
          if (Thread.currentThread() != worker && services.holds != null && businessKey != null)
            services.holds.release(snapshot.getId(), claimSeq);
        }
      }
    }

    private void runTerminal() {
      try {
        terminal.run();
      } catch (RuntimeException failure) {
        replanIfAssociationChanged(failure);
        throw failure;
      }
    }

    private void prepareTerminal(boolean guardBatchAssociation) {
      terminal =
          forcedFailureFinisher(
              snapshot,
              error,
              failure,
              guardBatchAssociation ? this::completeGuardedFailure : null,
              () -> {
                if (AttemptOutcome.classifyMiss(services.store, snapshot.getId(), claimSeq)
                    == Miss.CANCELED) {
                  finishDeferredCancel();
                } else saveFailedHistory();
              },
              () -> {
                saveAcceptedHistory();
                recordDeferredFailure();
              });
    }

    private void recordDeferredFailure() {
      confirmedFailure = true;
      try {
        services.observer.recordJobFailure(snapshot, failure, attemptNumber);
      } catch (Throwable notificationFailure) {
        log.warnf(
            notificationFailure, "Job %s retry landed but failure metric failed", snapshot.getId());
      }
    }
  }

  /** A local delay failure after a guarded completion reported a changed batch association. */
  private static final class InvalidGuardedDelay extends RuntimeException {
    @Serial private static final long serialVersionUID = 1L;

    InvalidGuardedDelay(Throwable cause) {
      super(cause);
    }
  }

  boolean handleNonRetryableFailure(Throwable ex, int attempt, String sanitized) {
    return handleNonRetryableFailure(ex, attempt, sanitized, null);
  }

  boolean handleNonRetryableFailure(
      Throwable ex, int attempt, String sanitized, @Nullable Integer observedAttempt) {
    return handleNonRetryableFailure(ex, attempt, sanitized, observedAttempt, null);
  }

  void handleContinuationLimit(
      Throwable failure, String sanitized, Consumer<TerminalDelivery> onAccepted) {
    if (attempt != null && !attempt.holdTimeoutForWorker()) return;
    handleNonRetryableFailure(
        failure, job.getAttempts(), sanitized, job.getAttempts() + 1, onAccepted);
    leaveUnconfirmedCancelToWatchdog();
  }

  private boolean handleNonRetryableFailure(
      Throwable ex,
      int attempt,
      String sanitized,
      @Nullable Integer observedAttempt,
      @Nullable Consumer<TerminalDelivery> onAccepted) {
    log.warnf(
        "Job %s failed with non-retryable exception: %s - moving directly to DLQ",
        job.getId(), ex.getClass().getName());
    return transitionToDlq(ex, attempt, sanitized, observedAttempt, onAccepted);
  }

  private boolean transitionToDlq(
      Throwable ex,
      int attempt,
      String sanitized,
      @Nullable Integer observedAttempt,
      @Nullable Consumer<TerminalDelivery> onAccepted) {
    if (!effects.hasTrackedHistory()) {
      effects.saveTerminalHistory(ex.getClass().getName(), sanitized);
      boolean committed = completeWorkerFailure(ex, attempt, sanitized);
      if (observedAttempt != null && !outcome.cancelHandled()) {
        recordWorkerFailure(ex, observedAttempt, sanitized);
      }
      if (committed && onAccepted != null) onAccepted.accept(TerminalDelivery.INLINE);
      return committed;
    }
    job.setAttempts(attempt);
    job.setLastError(sanitized);
    JobEntity snapshot = PostExecutionHandler.completionSnapshot(job, JobStatus.RUNNING);
    TerminalSettlement settlement =
        outcome.settleTrackedTerminal(
            "terminal failure for job " + job.getId(),
            services.writes,
            () ->
                services.lifecycle.completeFailure(
                    snapshot, JobStatus.RUNNING, false, claimAttempts),
            delivery -> {
              outcome.recordWrite();
              job.setStatus(JobStatus.FAILED);
              effects.saveAcceptedHistory(ex.getClass().getName(), sanitized, null);
              invokeOnFailureAfterLastResort(ex);
              if (observedAttempt != null) {
                try {
                  services.observer.recordJobFailure(job, ex, observedAttempt);
                } catch (Throwable notificationFailure) {
                  log.warnf(
                      notificationFailure,
                      "Job %s failed but its metric could not be recorded",
                      job.getId());
                }
              }
              if (onAccepted != null) onAccepted.accept(delivery);
            },
            this::rejectTrackedFailure);
    // The worker's tracing scope can be closed before a deferred write settles.
    if (settlement == TerminalSettlement.COMMITTED && observedAttempt != null) {
      effects.spanFailure(ex.getClass().getName(), sanitized, observedAttempt);
    }
    return settlement == TerminalSettlement.COMMITTED;
  }

  private void rejectTrackedFailure(TerminalDelivery delivery) {
    markAttemptSuperseded();
    if (delivery == TerminalDelivery.INLINE) {
      if (jobWasCanceled()) canceled();
      return;
    }
    boolean interrupted = Thread.interrupted();
    try {
      if (AttemptOutcome.classifyMiss(services.store, job.getId(), claimSeq) == Miss.CANCELED) {
        if (delivery == TerminalDelivery.DEFERRED && attempt != null) {
          attempt.finishCancelFoundByTimeout();
        } else {
          canceled();
        }
      }
    } catch (RuntimeException failure) {
      if (AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
      log.debugf(failure, "Could not read cancellation status for job %s", job.getId());
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private boolean completeWorkerFailure(Throwable ex, int attempt, String sanitized) {
    return completeWorkerFailure(ex, attempt, sanitized, null);
  }

  private boolean completeWorkerFailure(
      Throwable ex, int attempt, String sanitized, @Nullable WorkerRetry retry) {
    job.setAttempts(attempt);
    job.setLastError(sanitized);
    boolean committed =
        retry == null
            ? services.lifecycle.completeFailure(job, JobStatus.RUNNING, false, claimAttempts)
            : retry.completeGuardedFailure(job);
    if (committed) {
      outcome.recordWrite();
      job.setStatus(JobStatus.FAILED);
      if (retry != null) retry.saveAcceptedHistory();
      services.callbacks.invokeOnFailure(job, ex);
      return true;
    }
    markAttemptSuperseded();
    if (jobWasCanceled()) canceled();
    else if (retry != null) retry.saveFailedHistory();
    return false;
  }

  /** The caller holds the execution lock from marking the row FAILED through this first save. */
  static void saveFailedHistory(
      UUID jobId,
      JobExecutionEntity execution,
      ExecutionObserver observer,
      @Nullable AttemptWrites writes,
      ReentrantLock finishLock) {
    try {
      observer.saveExecution(execution);
    } catch (RuntimeException failure) {
      log.warnf(failure, "Job %s could not save deferred execution failure", jobId);
      if (AttemptCompletions.isTransientStoreFailure(failure) && writes != null) {
        writes.retryHistory(jobId, execution, observer, finishLock);
      }
    }
  }

  private void saveDeferredExecutionFailure(Throwable failure) {
    effects.saveDeferredHistory(
        failure.getClass().getName(), sanitizeError(services.sanitizer, failure));
  }

  private void markAttemptSuperseded() {
    if (attempt != null) attempt.markSuperseded();
  }

  private void canceled() {
    if (outcome.claimWorkerCancel()) effects.recordCancellation();
  }

  private void warnRejectedOwnerWrite() {
    markAttemptSuperseded();
    log.warnf(
        "Rejected owner write for job %s, stale claimSeq %s, node %s",
        job.getId(),
        claimSeq,
        KeyRule.NODE_ID.normalizeOptionalForLookup(services.nodes.getNodeId()));
  }

  private boolean jobWasCanceled() {
    if (Thread.currentThread().isInterrupted()) return false;
    try {
      return AttemptOutcome.classifyMiss(services.store, job.getId(), claimSeq) == Miss.CANCELED;
    } catch (RuntimeException failure) {
      log.debugf(failure, "Could not read cancellation status for job %s", job.getId());
      return false;
    }
  }

  private Clock effective() {
    if (services.clock == null) {
      throw new IllegalStateException("JobTask clock was not initialized");
    }
    return services.clock;
  }

  static String sanitizeError(ErrorSanitizer sanitizer, Throwable failure) {
    try {
      String sanitized = sanitizer.sanitize(failure);
      return sanitized != null ? sanitized : failure.getClass().getName();
    } catch (Throwable sanitizerError) {
      return failure.getClass().getName();
    }
  }

  /**
   * True when this failure is the worker noticing the hard-timeout watchdog's interrupt and the
   * watchdog has claimed the job's timeout retry/finalize. Both conditions are required: the
   * interrupt narrows it to a cancel-driven failure, and the watchdog marker confirms this node's
   * own watchdog (not, say, a shutdown interrupt) owns the attempt. The marker is set before the
   * worker is interrupted, so it is already visible here.
   */
  private boolean isWatchdogOwnedInterrupt(Throwable ex) {
    if (services.timeoutHandler == null) {
      return false;
    }
    return isInterruption(ex) && services.timeoutHandler.isWatchdogCancelled(job.getId());
  }

  static boolean isInterruption(Throwable ex) {
    return ex instanceof InterruptedException || ex.getCause() instanceof InterruptedException;
  }

  // Matches JobTimeoutException, TimeoutException, and InterruptedException at top level and
  // one cause deep — all three are produced by JobTimeoutHandler cancel paths.
  private static void logIfTimeout(UUID id, Throwable ex) {
    boolean wasTimeout =
        ex instanceof JobTimeoutException
            || ex instanceof TimeoutException
            || isInterruption(ex)
            || ex.getCause() instanceof JobTimeoutException
            || ex.getCause() instanceof TimeoutException;
    if (wasTimeout) {
      log.errorf(ex, "Job %s was cancelled due to timeout", id);
    }
  }
}
