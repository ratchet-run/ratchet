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

import static run.ratchet.ri.core.internal.AttemptCompletions.SUCCESS_LOG;

import java.io.Serial;
import java.time.Clock;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.CancellationRequestedException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.internal.CancellationIdentities;
import run.ratchet.ri.core.internal.AttemptCompletions.Outcome;
import run.ratchet.ri.core.internal.AttemptCompletions.Success;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;

/** Decisions and completion evidence for one claim, including writes that outlive its worker. */
final class AttemptOutcome {
  private static final int MAX_ATTEMPTS = 5;
  private static final Logger timeoutLog = Logger.getLogger(JobTimeoutHandler.class);

  private volatile boolean cancelHandled;
  private volatile boolean outcomeWritten;
  private volatile boolean forcedWritePending;
  private volatile boolean retryTransitionPending;

  void recordCancel() {
    cancelHandled = true;
  }

  boolean cancelHandled() {
    return cancelHandled;
  }

  void recordWrite() {
    outcomeWritten = true;
  }

  boolean outcomeWritten() {
    return outcomeWritten;
  }

  void deferFailure() {
    forcedWritePending = true;
  }

  void deferRetry() {
    retryTransitionPending = true;
  }

  boolean retryPending() {
    return retryTransitionPending;
  }

  boolean canHandBackTimeout() {
    return !forcedWritePending && !retryTransitionPending && !outcomeWritten && !cancelHandled;
  }

  // The worker retains the write's identity and its deferred notifications through full and minimal
  // retries.
  private UnconfirmedCompletion uncertain;
  private Outcome originalOutcome;

  private Outcome write(Outcome onSuccess, BooleanSupplier write) {
    if (uncertain != null) {
      boolean committed = uncertain.confirm();
      uncertain = null;
      if (committed) return originalOutcome;
    }
    try {
      return write.getAsBoolean() ? onSuccess : Outcome.TERMINAL_SKIPPED;
    } catch (UnconfirmedCompletion failure) {
      originalOutcome = onSuccess;
      uncertain = failure;
      throw failure;
    }
  }

  /** Retains the exact write and its deferred steps while the worker retries its success. */
  static final class UnconfirmedCompletion extends RatchetTransientStoreException {
    @Serial private static final long serialVersionUID = 1L;
    private final transient BooleanSupplier confirm;

    UnconfirmedCompletion(String message, RuntimeException cause, BooleanSupplier confirm) {
      super(message, cause);
      this.confirm = confirm;
    }

    boolean confirm() {
      return confirm.getAsBoolean();
    }
  }

  Outcome completeSuccess(AttemptCompletions writes, Success success) {
    JobEntity job = success.job();
    for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        return write(Outcome.COMPLETED_FULL, () -> writes.writeFull(success));
      } catch (RuntimeException e) {
        if (!AttemptCompletions.isTransientStoreFailure(e)) throw e;
        writes.observer.recordSuccessFinalizationRetry(job);
        if (attempt == MAX_ATTEMPTS) {
          SUCCESS_LOG.warnf(
              "Job %s exhausted success finalization retries after transient store conflicts: %s",
              job.getId(), e.getMessage());
          break;
        }

        SUCCESS_LOG.warnf(
            "Job %s transient success finalization failure on attempt %s/%s: %s",
            job.getId(), attempt, MAX_ATTEMPTS, e.getMessage());
        if (!writes.sleepBeforeRetry(job, attempt)) {
          return Outcome.INTERRUPTED;
        }
      }
    }

    return completeMinimal(writes, success, true);
  }

  Outcome completeMinimal(AttemptCompletions writes, Success success, boolean reportStuck) {
    JobEntity job = success.job();
    try {
      Outcome outcome = write(Outcome.COMPLETED_MINIMAL, () -> writes.writeMinimal(success));
      if (outcome == Outcome.COMPLETED_MINIMAL) {
        writes.observer.recordSuccessFinalizationMinimal(job);
        SUCCESS_LOG.warnf(
            "Job %s persisted minimal success after transient store finalization conflicts",
            job.getId());
      }
      return outcome;
    } catch (RuntimeException e) {
      if (!AttemptCompletions.isTransientStoreFailure(e)) throw e;
      if (reportStuck) {
        writes.observer.recordSuccessFinalizationStuck(job);
        SUCCESS_LOG.errorf(
            e,
            "Job %s succeeded but success finalization is stuck after transient store conflicts",
            job.getId());
      }
      return Outcome.STUCK;
    }
  }

  enum FailureSource {
    USER_CANCEL,
    SUPERSEDED,
    COOPERATIVE_TIMEOUT,
    WORKER
  }

  static FailureSource classifyFailure(
      @Nullable Attempt attempt,
      boolean hasWatchdog,
      Throwable failure,
      BooleanSupplier cancelConfirmed) {
    if (attempt == null) return FailureSource.WORKER;
    if ((attempt.isUserCancelRequested() || attempt.isSuperseded())
        && cancelConfirmed.getAsBoolean()) {
      return FailureSource.USER_CANCEL;
    }
    if (attempt.isSuperseded()) return FailureSource.SUPERSEDED;
    if (hasWatchdog
        && attempt.isCancellationRequested()
        && hasRequestedCancellationCause(failure, attempt.cancellationIdentity())) {
      return FailureSource.COOPERATIVE_TIMEOUT;
    }
    return FailureSource.WORKER;
  }

  /**
   * Classifies by the state and attempt each exception recorded when it was created. One created
   * before the request, or kept from an earlier attempt and rethrown in this one, is an ordinary
   * failure.
   */
  private static boolean hasRequestedCancellationCause(Throwable ex, Object cancellationIdentity) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int depth = 0; ex != null && depth < 256 && seen.add(ex); depth++, ex = ex.getCause()) {
      if (ex instanceof CancellationRequestedException cancellation
          && CancellationIdentities.isCooperativeStop(cancellation, cancellationIdentity)) {
        return true;
      }
    }
    return false;
  }

  enum Miss {
    CANCELED,
    SUPERSEDED,
    /** Recheck cancellation after the timeout transaction ends. */
    WRITE_MISSED,
    /** A previous try already charged this RUNNING claim. */
    ALREADY_CHARGED,
    /** The claim is still RUNNING with the original attempt count. */
    CHARGE_NOT_VISIBLE
  }

  /**
   * Interpret a fenced miss using the cancellation evidence for its claim. Read failures propagate.
   */
  static Miss classifyMiss(JobCrudStore store, UUID jobId, long claimSeq) {
    return store.wasCanceledUnderClaim(jobId, claimSeq) ? Miss.CANCELED : Miss.SUPERSEDED;
  }

  /** Returns null while the observed row still belongs to the timeout owner. */
  static @Nullable Miss timeoutReadMiss(
      JobCrudStore store,
      UUID jobId,
      JobEntity job,
      long expectedClaimSeq,
      @Nullable String nodeId,
      @Nullable Attempt attempt) {
    if (job.getStatus() != JobStatus.RUNNING) {
      // The attempt lost its claim, for example to a cancel. A cooperative worker then checks
      // for the cancel.
      if (attempt != null) {
        attempt.markSuperseded();
      }
      if (job.getStatus() == JobStatus.CANCELED
          && classifyMiss(store, jobId, expectedClaimSeq) == Miss.CANCELED) {
        return Miss.CANCELED;
      }
      return Miss.SUPERSEDED;
    }
    if (!Objects.equals(job.getClaimSeq(), expectedClaimSeq)) {
      warnRejectedOwnerWrite(jobId, expectedClaimSeq, nodeId, attempt);
      return Miss.SUPERSEDED;
    }
    return null;
  }

  /**
   * Finishes a cancel that beat this hard timeout. It runs after the timeout transaction, so the
   * re-read after a missed write sees a cancel that committed in the meantime. The interrupt is
   * cleared for the store calls, since some drivers close the connection of an interrupted thread.
   * A failed cancel lookup must reach the outcome retry drain.
   */
  static void finishTimeoutMiss(
      JobCrudStore store, @Nullable Attempt attempt, @Nullable Miss miss) {
    if (attempt == null || (miss != Miss.CANCELED && miss != Miss.WRITE_MISSED)) return;
    boolean interrupted = Thread.interrupted();
    try {
      // A CANCELED miss was already attributed to this claim by the transition's own read.
      if (miss == Miss.CANCELED
          || classifyMiss(store, attempt.jobId(), attempt.claimSeq()) == Miss.CANCELED) {
        attempt.finishCancelFoundByTimeout();
      }
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  static void warnRejectedOwnerWrite(
      UUID jobId, long claimSeq, String nodeId, @Nullable Attempt attempt) {
    if (attempt != null) {
      attempt.markSuperseded();
    }
    timeoutLog.warnf(
        "Rejected owner write for job %s, stale claimSeq %s, node %s", jobId, claimSeq, nodeId);
  }

  static Miss classifyChargeMiss(JobStore store, UUID jobId, long claimSeq, int baseline) {
    Optional<ClaimState> current = store.currentClaim(jobId);
    if (current.isPresent()
        && current.get().status() == JobStatus.RUNNING
        && current.get().claimSeq() == claimSeq) {
      int count = current.get().attempts();
      if (count == baseline + 1) return Miss.ALREADY_CHARGED;
      if (count == baseline) return Miss.CHARGE_NOT_VISIBLE;
    }
    return classifyMiss(store, jobId, claimSeq);
  }

  // Accessed by the sole owner of the timeout transition, including its deferred writes.
  private TimeoutRetry timeoutRetry;

  TimeoutRetry timeoutRetry() {
    if (timeoutRetry == null) timeoutRetry = new TimeoutRetry();
    return timeoutRetry;
  }

  /** The timeout owner keeps its policy decision and deadline across transition retries. */
  static final class TimeoutRetry {
    private Boolean allowed;
    private Instant scheduled;

    @Nullable Instant retryAt(
        JobEntity job,
        int chargedAttempt,
        TimeoutException failure,
        RetryPolicy policy,
        Predicate<Throwable> shouldNotRetry,
        BooleanSupplier parentReady,
        Clock clock) {
      if (allowed == null) {
        try {
          allowed =
              !shouldNotRetry.test(failure)
                  && AttemptRetryRule.allows(policy, job.getMaxRetries(), chargedAttempt, failure);
        } catch (RuntimeException | Error policyFailure) {
          decline(job.getId(), policyFailure);
        }
      }
      if (!allowed || chargedAttempt > job.getMaxRetries() || !parentReady.getAsBoolean())
        return null;
      if (scheduled == null) {
        long delay;
        try {
          delay =
              AttemptRetryRule.delayMillis(
                  policy, job.getBackoffPolicy(), job.getBackoffParamMs(), chargedAttempt);
        } catch (RuntimeException | Error policyFailure) {
          decline(job.getId(), policyFailure);
          return null;
        }
        try {
          scheduled = clock.instant().plusMillis(delay);
        } catch (RuntimeException clockFailure) {
          decline(job.getId(), clockFailure);
        }
      }
      return scheduled;
    }

    private void decline(UUID jobId, Throwable failure) {
      if (failure instanceof VirtualMachineError fatal) throw fatal;
      if (failure instanceof ThreadDeath terminated) throw terminated;
      timeoutLog.warnf(
          failure, "Retry policy failed for timed-out job %s; finalizing the timeout", jobId);
      allowed = false;
    }
  }
}
