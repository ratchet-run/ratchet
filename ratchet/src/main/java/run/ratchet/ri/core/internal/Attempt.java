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

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.AttemptToken;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.CancellationRequestedException;
import run.ratchet.api.internal.CancellationIdentities;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;

/**
 * State shared by the worker and watchdog for one execution attempt. Retries get a fresh flag. A
 * user cancel or replacement can also request a stop. Requests never interrupt the worker. Its
 * cancellation identity identifies the attempt in memory; its claim sequence fences persisted owner
 * writes. The attempt monitor guards timeout ownership, cancel completion and claim state. Store
 * calls and completion callbacks run outside that monitor.
 */
final class Attempt {
  private static final Logger log = Logger.getLogger(Attempt.class);
  private static final Logger timeoutLog = Logger.getLogger(JobTimeoutHandler.class);
  private volatile @Nullable Runnable stateFlush;

  void attachStateFlush(Runnable hook) {
    stateFlush = hook;
  }

  void flushStateQuietly() {
    Runnable hook = stateFlush;
    if (hook == null) return;
    try {
      hook.run();
    } catch (Throwable failure) {
      log.warnf(failure, "State flush failed for job %s", jobId);
    }
  }

  /** Who finishes a cancel that the hard-timeout watchdog found. */
  private enum CancelFinish {
    NO_WORKER,
    WORKER_RUNNING,
    LEFT_TO_WORKER,
    WORKER_ENDED,
    FINISHED
  }

  private CancelFinish cancelFinish = CancelFinish.NO_WORKER;
  private volatile @Nullable Runnable cancelRecord;
  private volatile @Nullable Runnable holdRelease;

  /**
   * Registers how the worker records this attempt's cancellation and releases its claim's
   * business-key hold, for a cancel that the watchdog finds.
   */
  void attachCancelFinish(Runnable record, Runnable release) {
    cancelRecord = record;
    holdRelease = release;
  }

  /** Records that the worker started running this attempt. */
  synchronized void workerStarted() {
    if (cancelFinish == CancelFinish.NO_WORKER) cancelFinish = CancelFinish.WORKER_RUNNING;
  }

  /**
   * Claims the cancel for the worker's own cancel handling. Returns false when the cancel was
   * already finished, so it is not recorded twice.
   */
  synchronized boolean claimCancelFinish() {
    if (cancelFinish == CancelFinish.FINISHED) return false;
    cancelFinish = CancelFinish.FINISHED;
    return true;
  }

  /** Returns true while a cancel the watchdog found waits for the running worker to finish it. */
  synchronized boolean isCancelLeftToWorker() {
    return cancelFinish == CancelFinish.LEFT_TO_WORKER;
  }

  void workerEnded(Runnable finishPendingCancel) {
    if (workerEnded()) finishPendingCancel.run();
  }

  /**
   * Records that the worker has ended. Returns true when the watchdog found the job canceled while
   * the worker ran, so the worker must now finish the cancel.
   */
  synchronized boolean workerEnded() {
    switch (cancelFinish) {
      case NO_WORKER, WORKER_RUNNING -> cancelFinish = CancelFinish.WORKER_ENDED;
      case LEFT_TO_WORKER -> {
        cancelFinish = CancelFinish.FINISHED;
        return true;
      }
      default -> {}
    }
    return false;
  }

  /**
   * Finishes a cancel that the hard-timeout watchdog found after the worker read the job RUNNING. A
   * running worker finishes it when it ends. For an ended worker this records the cancellation and
   * releases the hold. With no worker yet, it releases the hold only once execution is cancelled,
   * because no body can start after that. Never throws.
   */
  void finishCancelFoundByTimeout() {
    CancelFinish previous;
    synchronized (this) {
      previous = cancelFinish;
      switch (previous) {
        case NO_WORKER -> {}
        case WORKER_RUNNING -> {
          cancelFinish = CancelFinish.LEFT_TO_WORKER;
          return;
        }
        case WORKER_ENDED -> cancelFinish = CancelFinish.FINISHED;
        default -> {
          return;
        }
      }
    }
    if (previous == CancelFinish.NO_WORKER) {
      if (isExecutionCancelled()) runQuietly(holdRelease, "release the business-key hold");
    } else {
      runQuietly(cancelRecord, "record the cancellation");
      runQuietly(holdRelease, "release the business-key hold");
    }
  }

  private void runQuietly(@Nullable Runnable action, String what) {
    if (action == null) return;
    try {
      action.run();
    } catch (Throwable failure) {
      log.warnf(failure, "Could not %s for job %s", what, jobId);
    }
  }

  // Future.cancel may call done synchronously. Hold only the body gate across that call.
  private final Object interruptLock = new Object();
  private boolean bodyRunning;
  private boolean executionCancelled;

  void stopForShutdown(Future<?> future) {
    revoke();
    cancelExecution(future);
  }

  /** Cancels execution permanently, interrupting the worker only while the job body runs. */
  boolean cancelExecution(Future<?> future) {
    synchronized (interruptLock) {
      executionCancelled = true;
      return future.cancel(bodyRunning);
    }
  }

  /** Marks body entry under the cancellation lock and the node's shutdown admission gate. */
  boolean markBodyStarted() {
    synchronized (interruptLock) {
      if (executionCancelled) return false;
      var admission = finalizationAdmission;
      if (admission == null) {
        bodyRunning = true;
      } else {
        admission.startBody(() -> bodyRunning = true);
      }
      return true;
    }
  }

  /** Records that the current body invocation has finished. */
  void markBodyFinished() {
    synchronized (interruptLock) {
      bodyRunning = false;
    }
  }

  private boolean isExecutionCancelled() {
    synchronized (interruptLock) {
      return executionCancelled;
    }
  }

  private final Object cancellationIdentity = new Object();
  private final UUID jobId;
  private final Instant deadline;
  private final Instant executionStartTime;
  private final long timeoutSeconds;
  private final int baselineAttempts;

  private final AttemptOutcome outcome = new AttemptOutcome(this);

  AttemptOutcome outcome() {
    return outcome;
  }

  record TimeoutHistory(
      BiFunction<String, String, FailedExecution> snapshot,
      Consumer<FailedExecution> acknowledge,
      BiConsumer<String, String> terminal) {}

  private volatile @Nullable FinalizationAdmission finalizationAdmission;
  private volatile boolean claimAuditEnabled;

  void bindFinalizationAdmission(FinalizationAdmission admission) {
    finalizationAdmission = admission;
  }

  void enableClaimAudit() {
    claimAuditEnabled = true;
  }

  boolean usesBodyAdmission() {
    return finalizationAdmission != null;
  }

  boolean usesFinalizationAdmission() {
    return claimAuditEnabled && finalizationAdmission != null;
  }

  @Nullable FinalizationAdmission.Permit enterFreshFinalization() {
    var admission = finalizationAdmission;
    return claimAuditEnabled && admission != null
        ? admission.enter()
        : FinalizationAdmission.UNRESTRICTED;
  }

  private volatile @Nullable TimeoutHistory timeoutHistory;

  /**
   * Publishes the claim's audit identity before its start write, unless the worker lost ownership.
   */
  synchronized boolean reserveTimeoutHistory(TimeoutHistory history) {
    if (authority != ClaimAuthority.CURRENT) return false;
    attachTimeoutHistory(history);
    return true;
  }

  void attachTimeoutHistory(TimeoutHistory history) {
    timeoutHistory = history;
  }

  boolean hasTrackedTimeoutHistory() {
    return timeoutHistory != null;
  }

  @Nullable FailedExecution timeoutHistory(String errorClass, String error) {
    var history = timeoutHistory;
    return history == null ? null : history.snapshot().apply(errorClass, error);
  }

  void acknowledgeTimeoutRetry(FailedExecution failed) {
    var history = timeoutHistory;
    if (history != null) history.acknowledge().accept(failed);
  }

  void recordAcceptedTimeout(String errorClass, String error) {
    var history = timeoutHistory;
    if (history != null) history.terminal().accept(errorClass, error);
  }

  Runnable cooperativeTimeoutFinisher(
      JobTimeoutHandler handler,
      ExecutionObserver observer,
      @Nullable JobExecutionEntity unsavedExecution) {
    return new Runnable() {
      private JobExecutionEntity pendingHistory = unsavedExecution;

      @Override
      public void run() {
        if (pendingHistory != null) {
          observer.saveExecution(pendingHistory);
          pendingHistory = null;
        }
        handler.processCooperativeTimeout(Attempt.this);
      }
    };
  }

  /**
   * The claim this attempt runs under; watchdog and cooperative stops fence their writes with it.
   */
  private final long claimSeq;

  private final @Nullable String nodeId;

  private enum ClaimAuthority {
    CURRENT,
    SUPERSEDED,
    REVOKED
  }

  private enum StopRequest {
    NONE,
    TIMEOUT,
    USER_CANCEL
  }

  private ClaimAuthority authority = ClaimAuthority.CURRENT;
  private StopRequest stopRequest = StopRequest.NONE;

  Attempt(
      UUID jobId,
      Instant deadline,
      long timeoutSeconds,
      Instant executionStartTime,
      int baselineAttempts,
      long claimSeq,
      @Nullable String nodeId) {
    this.jobId = Objects.requireNonNull(jobId);
    this.deadline = Objects.requireNonNull(deadline);
    this.timeoutSeconds = timeoutSeconds;
    this.baselineAttempts = baselineAttempts;
    this.claimSeq = claimSeq;
    this.nodeId = nodeId;
    this.executionStartTime = Objects.requireNonNull(executionStartTime);
  }

  /**
   * Opaque identity of this attempt, recorded by CancellationRequestedException so an exception
   * kept from an earlier attempt is not taken as this attempt's cooperative stop.
   */
  Object cancellationIdentity() {
    return cancellationIdentity;
  }

  /** Returns the persisted token when this attempt has a claim sequence. */
  Optional<AttemptToken> token() {
    return claimSeq > 0 ? Optional.of(new AttemptToken(jobId, claimSeq)) : Optional.empty();
  }

  /**
   * Once set, this attempt is never current again. Called when an owner write is rejected or a
   * claim-fenced write returns SUPERSEDED.
   */
  synchronized void markSuperseded() {
    if (authority == ClaimAuthority.CURRENT) authority = ClaimAuthority.SUPERSEDED;
  }

  synchronized boolean isSuperseded() {
    return authority != ClaimAuthority.CURRENT;
  }

  /**
   * Shutdown or the hard-timeout watchdog took this attempt from its worker; a bounced fenced write
   * only supersedes it.
   */
  synchronized void revoke() {
    authority = ClaimAuthority.REVOKED;
  }

  synchronized boolean isRevoked() {
    return authority == ClaimAuthority.REVOKED;
  }

  /** Reads whether this attempt still owns the live RUNNING claim. Store errors propagate. */
  boolean isCurrent(JobClaimStore store) {
    if (claimSeq <= 0 || isSuperseded()) {
      return false;
    }
    Optional<ClaimState> claim = store.currentClaim(jobId);
    if (claim.isEmpty() || claim.get().claimSeq() != claimSeq) {
      markSuperseded();
      return false;
    }
    if (claim.get().status() != JobStatus.RUNNING) {
      return false;
    }
    return !isSuperseded();
  }

  UUID jobId() {
    return jobId;
  }

  Instant deadline() {
    return deadline;
  }

  long timeoutSeconds() {
    return timeoutSeconds;
  }

  /** Attempt count persisted when this execution attempt started. */
  int baselineAttempts() {
    return baselineAttempts;
  }

  long claimSeq() {
    return claimSeq;
  }

  @Nullable String nodeId() {
    return nodeId;
  }

  Instant executionStartTime() {
    return executionStartTime;
  }

  synchronized void requestUserCancel() {
    stopRequest = StopRequest.USER_CANCEL;
  }

  synchronized boolean isUserCancelRequested() {
    return stopRequest == StopRequest.USER_CANCEL;
  }

  synchronized void requestCancellation() {
    if (stopRequest == StopRequest.NONE) stopRequest = StopRequest.TIMEOUT;
  }

  synchronized boolean isCancellationRequested() {
    return stopRequest != StopRequest.NONE;
  }

  enum FailureSource {
    USER_CANCEL,
    SUPERSEDED,
    COOPERATIVE_TIMEOUT,
    WORKER
  }

  FailureSource classifyFailure(
      boolean hasWatchdog, Throwable failure, BooleanSupplier cancelConfirmed) {
    boolean checkCancel;
    synchronized (this) {
      checkCancel = stopRequest == StopRequest.USER_CANCEL || authority != ClaimAuthority.CURRENT;
    }
    if (checkCancel && cancelConfirmed.getAsBoolean()) return FailureSource.USER_CANCEL;
    synchronized (this) {
      // The claim may have been revoked while the worker was reading the durable cancel marker.
      if (authority != ClaimAuthority.CURRENT) return FailureSource.SUPERSEDED;
      if (!hasWatchdog || stopRequest == StopRequest.NONE) return FailureSource.WORKER;
    }
    return hasRequestedCancellationCause(failure)
        ? FailureSource.COOPERATIVE_TIMEOUT
        : FailureSource.WORKER;
  }

  /**
   * Classifies by the state and attempt each exception recorded when it was created. One created
   * before the request, or kept from an earlier attempt and rethrown in this one, is an ordinary
   * failure.
   */
  private boolean hasRequestedCancellationCause(Throwable ex) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int depth = 0; ex != null && depth < 256 && seen.add(ex); depth++, ex = ex.getCause()) {
      if (ex instanceof CancellationRequestedException cancellation
          && CancellationIdentities.isCooperativeStop(cancellation, cancellationIdentity)) {
        return true;
      }
    }
    return false;
  }

  /** Claims the timeout transition for the cooperative worker. */
  boolean claimTimeoutForWorker() {
    return outcome.claimTimeoutForWorker();
  }

  /**
   * Holds the timeout for the worker before it decides the outcome: claims it if unclaimed and
   * keeps it if the worker already owns it. Returns false once the watchdog has claimed it or it
   * was handed back.
   */
  boolean holdTimeoutForWorker() {
    return outcome.holdTimeoutForWorker();
  }

  void hardDeadlineReached(
      Future<?> future,
      Attempts registry,
      @Nullable AttemptWrites writes,
      AttemptTimeout.Services services,
      JobTimeoutHandler effects) {
    try (var permit = enterFreshFinalization()) {
      if (permit == null || (future.isDone() && !isTimeoutHandedBack())) return;
      if (!claimTimeoutForWatchdog()) {
        timeoutLog.debugf(
            "Job %s already stopped cooperatively; the worker owns the timeout", jobId);
        return;
      }

      requestCancellation();
      Duration elapsed = effects.reportHardTimeout(this);
      // The worker can observe its interrupt as soon as the future is canceled.
      registry.markWatchdogCancelled(jobId);
      cancelExecution(future);
      finishWatchdogTimeout(
          registry, () -> outcome.timeout(this).settle(services, effects, elapsed, false), writes);
    }
  }

  private void finishWatchdogTimeout(
      Attempts registry, Runnable transition, @Nullable AttemptWrites writes) {
    String what = "hard-timeout transition for job " + jobId;
    Runnable finish =
        () -> {
          try (var permit = enterFreshFinalization()) {
            if (permit != null) flushStateQuietly();
          }
          try {
            if (writes != null) {
              writes.retryOutcome(what, transition);
            } else {
              transition.run();
            }
          } catch (Exception e) {
            timeoutLog.errorf(e, "Timeout post-processing error for job %s", jobId);
          } finally {
            registry.clearWatchdogCancelled(jobId);
          }
        };
    if (writes == null) {
      finish.run();
    } else if (!writes.executeTimeout(what, finish)) {
      registry.clearWatchdogCancelled(jobId);
      timeoutLog.infof(
          "This node is stopping; hard-timeout transition for job %s left to shutdown reset or"
              + " orphan recovery",
          jobId);
    }
  }

  /** Claims the timeout for the watchdog, or records that it passed a worker-owned timeout. */
  boolean claimTimeoutForWatchdog() {
    return outcome.claimTimeoutForWatchdog();
  }

  /**
   * Hands the timeout back, returning false if the watchdog already passed or ownership changed.
   */
  boolean handBackTimeoutToWatchdog() {
    return outcome.handBackTimeoutToWatchdog();
  }

  /**
   * Hands back an unresolved failure, or asks the worker to check the durable cancel marker if the
   * watchdog has already passed its timeout.
   */
  boolean needsCancelRecheckAfterFailure() {
    return outcome.needsCancelRecheckAfterFailure();
  }

  /** Reports whether a failed cooperative transition is waiting for the watchdog. */
  boolean isTimeoutHandedBack() {
    return outcome.isTimeoutHandedBack();
  }
}
