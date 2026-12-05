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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Future;
import org.jboss.logging.Logger;
import run.ratchet.api.AttemptToken;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobClaimStore;

/**
 * State shared by the worker and watchdog for one execution attempt. Retries get a fresh flag. A
 * user cancel or replacement can also request a stop. Requests never interrupt the worker. Its
 * cancellation identity identifies the attempt in memory; its claim sequence fences persisted owner
 * writes. The attempt monitor guards timeout ownership, cancel completion and claim state. Store
 * calls and completion callbacks run outside that monitor.
 */
final class Attempt {
  private static final Logger log = Logger.getLogger(Attempt.class);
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

  /** Cancels execution permanently, interrupting the worker only while the job body runs. */
  boolean cancelExecution(Future<?> future) {
    synchronized (interruptLock) {
      executionCancelled = true;
      return future.cancel(bodyRunning);
    }
  }

  /** Starts a body invocation, including a transactional retry, unless execution was cancelled. */
  boolean markBodyStarted() {
    synchronized (interruptLock) {
      if (executionCancelled) return false;
      bodyRunning = true;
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

  private final AttemptOutcome outcome = new AttemptOutcome();

  AttemptOutcome outcome() {
    return outcome;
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
  private boolean superseded;
  private boolean userCancelRequested;
  private boolean revoked;
  private boolean cancellationRequested;

  private enum TimeoutOwner {
    UNCLAIMED,
    WORKER,
    WATCHDOG,
    HANDED_BACK,
    WORKER_WATCHDOG_PASSED
  }

  private TimeoutOwner timeoutOwner = TimeoutOwner.UNCLAIMED;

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
    superseded = true;
  }

  synchronized boolean isSuperseded() {
    return superseded;
  }

  /**
   * Shutdown or the hard-timeout watchdog took this attempt from its worker; a bounced fenced write
   * only supersedes it.
   */
  synchronized void revoke() {
    revoked = true;
    superseded = true;
  }

  synchronized boolean isRevoked() {
    return revoked;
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
    userCancelRequested = true;
    cancellationRequested = true;
  }

  synchronized boolean isUserCancelRequested() {
    return userCancelRequested;
  }

  synchronized void requestCancellation() {
    cancellationRequested = true;
  }

  synchronized boolean isCancellationRequested() {
    return cancellationRequested;
  }

  /** Claims the timeout transition for the cooperative worker. */
  synchronized boolean claimTimeoutForWorker() {
    if (timeoutOwner != TimeoutOwner.UNCLAIMED) return false;
    timeoutOwner = TimeoutOwner.WORKER;
    return true;
  }

  /**
   * Holds the timeout for the worker before it decides the outcome: claims it if unclaimed and
   * keeps it if the worker already owns it. Returns false once the watchdog has claimed it or it
   * was handed back.
   */
  synchronized boolean holdTimeoutForWorker() {
    if (timeoutOwner == TimeoutOwner.UNCLAIMED) timeoutOwner = TimeoutOwner.WORKER;
    return timeoutOwner == TimeoutOwner.WORKER
        || timeoutOwner == TimeoutOwner.WORKER_WATCHDOG_PASSED;
  }

  /** Claims the timeout for the watchdog, or records that it passed a worker-owned timeout. */
  synchronized boolean claimTimeoutForWatchdog() {
    switch (timeoutOwner) {
      case UNCLAIMED, HANDED_BACK -> {
        timeoutOwner = TimeoutOwner.WATCHDOG;
        revoke();
        return true;
      }
      case WORKER -> timeoutOwner = TimeoutOwner.WORKER_WATCHDOG_PASSED;
      default -> {}
    }
    return false;
  }

  /**
   * Hands the timeout back, returning false if the watchdog already passed or ownership changed.
   */
  synchronized boolean handBackTimeoutToWatchdog() {
    if (timeoutOwner != TimeoutOwner.WORKER) return false;
    timeoutOwner = TimeoutOwner.HANDED_BACK;
    return true;
  }

  /** Reports whether a failed cooperative transition is waiting for the watchdog. */
  synchronized boolean isTimeoutHandedBack() {
    return timeoutOwner == TimeoutOwner.HANDED_BACK;
  }
}
