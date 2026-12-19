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
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.internal.AttemptCompletions.Outcome;
import run.ratchet.ri.core.internal.AttemptCompletions.Success;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.JobTerminalStore;

/** Decisions and completion evidence for one claim, including writes that outlive its worker. */
final class AttemptOutcome {
  private static final int MAX_ATTEMPTS = 5;
  private static final Logger log = Logger.getLogger(JobTask.class);
  private static final Logger timeoutLog = Logger.getLogger(JobTimeoutHandler.class);

  private final @Nullable Attempt attempt;
  private final Object claimMonitor;

  private enum Evidence {
    CANCEL_HANDLED,
    WRITE_ACKNOWLEDGED,
    FORCED_WRITE_DEFERRED,
    RETRY_DEFERRED
  }

  // A deferred write can be acknowledged later. New evidence never clears earlier evidence.
  private final EnumSet<Evidence> evidence = EnumSet.noneOf(Evidence.class);
  private @Nullable Miss retryMiss;

  private enum TimeoutOwner {
    UNCLAIMED,
    WORKER,
    WATCHDOG,
    HANDED_BACK,
    WORKER_WATCHDOG_PASSED
  }

  private TimeoutOwner timeoutOwner = TimeoutOwner.UNCLAIMED;

  // Only the worker binds these effects. An owed write retains the binding when it leaves that
  // thread.
  private AttemptFailure workerFailure;

  AttemptOutcome() {
    this(null);
  }

  AttemptOutcome(@Nullable Attempt attempt) {
    this.attempt = attempt;
    claimMonitor = attempt == null ? new Object() : attempt;
  }

  AttemptFailure workerFailure(Function<AttemptOutcome, AttemptFailure> bind) {
    if (workerFailure == null) workerFailure = bind.apply(this);
    return workerFailure;
  }

  AttemptSuccess workerSuccess(
      JobTask worker,
      JobEntity job,
      @Nullable Attempt attempt,
      JobStore store,
      AttemptCompletions writes) {
    return new AttemptSuccess(this, worker, job, attempt, store, writes);
  }

  AttemptContinuation continuation(
      JobTask worker,
      Attempt attempt,
      JobEntity job,
      JobStore store,
      PayloadSerializer serializer,
      int maxContinuations) {
    return new AttemptContinuation(this, worker, attempt, job, store, serializer, maxContinuations);
  }

  AttemptRelease release(
      JobTask worker,
      @Nullable Attempt attempt,
      JobRetryStore store,
      @Nullable AttemptWrites writes,
      AttemptRelease.Request request) {
    return new AttemptRelease(this, worker, attempt, store, writes, request);
  }

  AttemptAdmission admission(
      JobTask worker, JobTerminalStore store, PostExecutionHandler lifecycle) {
    return new AttemptAdmission(this, worker, store, lifecycle);
  }

  AttemptCancellation cancellation(JobTask worker, @Nullable Attempt attempt, JobCrudStore store) {
    return new AttemptCancellation(this, worker, attempt, store);
  }

  boolean claimWorkerCancel() {
    synchronized (claimMonitor) {
      evidence.add(Evidence.CANCEL_HANDLED);
      return attempt == null || attempt.claimCancelFinish();
    }
  }

  void recordRetryMiss(Miss miss) {
    synchronized (claimMonitor) {
      retryMiss = miss;
    }
  }

  @Nullable Miss retryMiss() {
    synchronized (claimMonitor) {
      return retryMiss;
    }
  }

  boolean cancelHandled() {
    synchronized (claimMonitor) {
      return evidence.contains(Evidence.CANCEL_HANDLED);
    }
  }

  void recordWrite() {
    synchronized (claimMonitor) {
      evidence.add(Evidence.WRITE_ACKNOWLEDGED);
    }
  }

  boolean outcomeWritten() {
    synchronized (claimMonitor) {
      return evidence.contains(Evidence.WRITE_ACKNOWLEDGED);
    }
  }

  void deferFailure() {
    synchronized (claimMonitor) {
      evidence.add(Evidence.FORCED_WRITE_DEFERRED);
    }
  }

  void deferRetry() {
    synchronized (claimMonitor) {
      evidence.add(Evidence.RETRY_DEFERRED);
    }
  }

  boolean claimTimeoutForWorker() {
    synchronized (claimMonitor) {
      if (timeoutOwner != TimeoutOwner.UNCLAIMED) return false;
      timeoutOwner = TimeoutOwner.WORKER;
      return true;
    }
  }

  boolean holdTimeoutForWorker() {
    synchronized (claimMonitor) {
      if (timeoutOwner == TimeoutOwner.UNCLAIMED) timeoutOwner = TimeoutOwner.WORKER;
      return timeoutOwner == TimeoutOwner.WORKER
          || timeoutOwner == TimeoutOwner.WORKER_WATCHDOG_PASSED;
    }
  }

  boolean claimTimeoutForWatchdog() {
    if (attempt == null) return false;
    synchronized (claimMonitor) {
      switch (timeoutOwner) {
        case UNCLAIMED, HANDED_BACK -> {
          timeoutOwner = TimeoutOwner.WATCHDOG;
          attempt.revoke();
          return true;
        }
        case WORKER -> timeoutOwner = TimeoutOwner.WORKER_WATCHDOG_PASSED;
        default -> {}
      }
      return false;
    }
  }

  boolean isWatchdogTimeoutOwner() {
    synchronized (claimMonitor) {
      return timeoutOwner == TimeoutOwner.WATCHDOG;
    }
  }

  boolean handBackTimeoutToWatchdog() {
    synchronized (claimMonitor) {
      if (timeoutOwner != TimeoutOwner.WORKER) return false;
      timeoutOwner = TimeoutOwner.HANDED_BACK;
      return true;
    }
  }

  boolean needsCancelRecheckAfterFailure() {
    synchronized (claimMonitor) {
      if (retryMiss != null || !evidence.isEmpty()) return false;
      return switch (timeoutOwner) {
        case UNCLAIMED, WORKER -> {
          timeoutOwner = TimeoutOwner.HANDED_BACK;
          yield false;
        }
        case WORKER_WATCHDOG_PASSED -> true;
        case WATCHDOG, HANDED_BACK -> false;
      };
    }
  }

  boolean isTimeoutHandedBack() {
    synchronized (claimMonitor) {
      return timeoutOwner == TimeoutOwner.HANDED_BACK;
    }
  }

  // The worker retains the write's identity and its deferred notifications through all retries.
  private UnconfirmedCompletion uncertain;
  private Outcome originalOutcome;
  private boolean resultRefused;

  boolean successUnconfirmed() {
    return uncertain != null;
  }

  private Outcome write(AttemptCompletions writes, Success success) {
    if (uncertain != null) {
      boolean committed = uncertain.confirm();
      uncertain = null;
      if (committed) return originalOutcome;
    }
    // The database refused the value itself, so the result gives way to a marker for one write.
    // Any other failure says nothing about the result and goes back to the full write.
    boolean minimal = resultRefused;
    resultRefused = false;
    Outcome onSuccess = minimal ? Outcome.COMPLETED_MINIMAL : Outcome.COMPLETED_FULL;
    try {
      boolean committed =
          AttemptWrites.errorsAsExceptions(
              () -> minimal ? writes.writeMinimal(success) : writes.writeFull(success));
      return committed ? onSuccess : Outcome.TERMINAL_SKIPPED;
    } catch (UnconfirmedCompletion failure) {
      originalOutcome = onSuccess;
      uncertain = failure;
      throw failure;
    } catch (RuntimeException failure) {
      resultRefused =
          !minimal && success.resultJson() != null && AttemptCompletions.refusesValue(failure);
      throw failure;
    }
  }

  enum TerminalSettlement {
    COMMITTED,
    MISSED,
    PENDING,
    REFUSED
  }

  enum TerminalDelivery {
    INLINE,
    RECOVERING_INLINE,
    DEFERRED
  }

  TerminalSettlement settleTrackedTerminal(
      String what,
      @Nullable AttemptWrites writes,
      BooleanSupplier write,
      Runnable accepted,
      Runnable rejected) {
    return settleTrackedTerminal(
        what, writes, write, delivery -> accepted.run(), delivery -> rejected.run());
  }

  /**
   * Settles a tracked terminal write or hands its original receipt to the retry drain. A receipt
   * can prove earlier ownership even after revocation. Revocation only prevents a fresh write.
   */
  TerminalSettlement settleTrackedTerminal(
      String what,
      @Nullable AttemptWrites writes,
      BooleanSupplier write,
      Consumer<TerminalDelivery> accepted,
      Consumer<TerminalDelivery> rejected) {
    return settleTerminal(what, writes, write, accepted, rejected, false);
  }

  /**
   * Settles a terminal write whose caller has no other way to end the job. Any failure of the
   * write, not only a lost reply, goes to the retry drain. Only the write is repeated.
   *
   * <p>The worker holds the timeout, so the watchdog cannot take over while the write is owed. If
   * the watchdog took over earlier, the write still goes out: the watchdog cannot end a job whose
   * row it cannot decrypt. The store accepts only one outcome for the claim.
   */
  TerminalSettlement settleUntilLanded(
      String what,
      @Nullable AttemptWrites writes,
      BooleanSupplier write,
      Consumer<TerminalDelivery> accepted,
      Consumer<TerminalDelivery> rejected) {
    holdTimeoutForWorker();
    TerminalSettlement settlement = settleTerminal(what, writes, write, accepted, rejected, true);
    if (settlement == TerminalSettlement.REFUSED) handBackTimeoutToWatchdog();
    return settlement;
  }

  private TerminalSettlement settleTerminal(
      String what,
      @Nullable AttemptWrites writes,
      BooleanSupplier write,
      Consumer<TerminalDelivery> accepted,
      Consumer<TerminalDelivery> rejected,
      boolean retryAll) {
    boolean committed;
    try {
      committed = write.getAsBoolean();
    } catch (RuntimeException | Error failure) {
      if (writes == null) throw failure;
      UnconfirmedCompletion proof = failure instanceof UnconfirmedCompletion lost ? lost : null;
      if (proof == null) {
        if (!retryAll) throw failure;
        log.warnf(failure, "Could not save %s; retrying it until it lands", what);
      }
      return handOffTerminal(
          what,
          writes,
          new PendingTerminalWrite(proof, write, accepted, rejected, retryAll),
          retryAll);
    }
    if (committed) {
      accepted.accept(TerminalDelivery.INLINE);
      return TerminalSettlement.COMMITTED;
    }
    rejected.accept(TerminalDelivery.INLINE);
    return TerminalSettlement.MISSED;
  }

  private TerminalSettlement handOffTerminal(
      String what, AttemptWrites writes, PendingTerminalWrite pending, boolean retryAll) {
    ReleaseRetries.Result handoff =
        writes.deferGuardedOutcome(what, () -> pending.settle(TerminalDelivery.DEFERRED));
    if (handoff == ReleaseRetries.Result.ACCEPTED) {
      deferFailure();
      return TerminalSettlement.PENDING;
    }
    if (handoff == ReleaseRetries.Result.STOPPING) return TerminalSettlement.REFUSED;

    // No executor took the write. The worker retains the original proof and its timeout ownership.
    if (!holdTimeoutForWorker() && !retryAll) pending.restrictToKnownOutcome();
    boolean interrupted = Thread.interrupted();
    try {
      while (true) {
        try {
          return pending.settle(TerminalDelivery.RECOVERING_INLINE);
        } catch (RuntimeException failure) {
          if (!retryAll && !AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
          handoff =
              writes.deferGuardedOutcome(what, () -> pending.settle(TerminalDelivery.DEFERRED));
          if (handoff == ReleaseRetries.Result.ACCEPTED) {
            deferFailure();
            return TerminalSettlement.PENDING;
          }
          if (handoff == ReleaseRetries.Result.STOPPING) return TerminalSettlement.REFUSED;
          // Shutdown can close admission even while the caller holds an outer permit.
          try (var permit = enterFreshFinalization()) {
            if (permit == null) return TerminalSettlement.REFUSED;
          }
          try {
            Thread.sleep(AttemptWrites.FIRST_RETRY_DELAY.toMillis());
          } catch (InterruptedException pause) {
            interrupted = true;
          }
        }
      }
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private final class PendingTerminalWrite {
    private final BooleanSupplier write;
    private final Consumer<TerminalDelivery> accepted;
    private final Consumer<TerminalDelivery> rejected;
    private final boolean untilLanded;
    private @Nullable UnconfirmedCompletion proof;
    private @Nullable TerminalSettlement decision;
    private boolean mayWrite = true;

    private PendingTerminalWrite(
        @Nullable UnconfirmedCompletion proof,
        BooleanSupplier write,
        Consumer<TerminalDelivery> accepted,
        Consumer<TerminalDelivery> rejected,
        boolean untilLanded) {
      this.proof = proof;
      this.write = write;
      this.accepted = accepted;
      this.rejected = rejected;
      this.untilLanded = untilLanded;
    }

    void restrictToKnownOutcome() {
      mayWrite = false;
    }

    TerminalSettlement settle(TerminalDelivery delivery) {
      return untilLanded
          ? AttemptWrites.errorsAsExceptions(() -> trySettle(delivery))
          : trySettle(delivery);
    }

    private TerminalSettlement trySettle(TerminalDelivery delivery) {
      if (decision == TerminalSettlement.COMMITTED) return TerminalSettlement.COMMITTED;
      if (proof != null) {
        boolean confirmed = proof.confirm();
        proof = null;
        if (confirmed) return accept(delivery);
      }
      if (decision == null
          && (!mayWrite || (!untilLanded && attempt != null && attempt.isRevoked()))) {
        return TerminalSettlement.REFUSED;
      }
      try (var permit = enterFreshFinalization()) {
        if (permit == null) return TerminalSettlement.REFUSED;
        if (decision == null) {
          boolean landed;
          try {
            landed = write.getAsBoolean();
          } catch (UnconfirmedCompletion next) {
            proof = next;
            throw next;
          }
          if (landed) return accept(delivery);
          decision = TerminalSettlement.MISSED;
        }
        // A missed write can still owe a cancel read. Do not repeat the write for that read.
        rejected.accept(delivery);
        return TerminalSettlement.MISSED;
      }
    }

    private TerminalSettlement accept(TerminalDelivery delivery) {
      decision = TerminalSettlement.COMMITTED;
      accepted.accept(delivery);
      return TerminalSettlement.COMMITTED;
    }
  }

  @Nullable FinalizationAdmission.Permit enterFreshFinalization() {
    return attempt == null ? FinalizationAdmission.UNRESTRICTED : attempt.enterFreshFinalization();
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

  /** The store or the key service is away. The same call can work later. */
  static boolean mayPassLater(Throwable failure) {
    if (AttemptCompletions.isTransientStoreFailure(failure)) return true;
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof KeyProviderUnavailableException
          || cause instanceof UnsupportedEnvelopeVersionException) return true;
    }
    return false;
  }

  private Outcome writeSuccess(AttemptCompletions writes, Success success) {
    Outcome outcome = write(writes, success);
    if (outcome == Outcome.COMPLETED_MINIMAL) {
      writes.observer.recordSuccessFinalizationMinimal(success.job());
      SUCCESS_LOG.warnf("Job %s persisted minimal success", success.job().getId());
    }
    return outcome;
  }

  private void reportStuck(AttemptCompletions writes, JobEntity job, RuntimeException failure) {
    writes.observer.recordSuccessFinalizationStuck(job);
    SUCCESS_LOG.errorf(
        failure, "Job %s succeeded but success finalization is stuck: %s", job.getId(), failure);
  }

  /** A write that may have landed still waits for its confirmation. */
  private boolean cannotSaveSuccess(JobEntity job, RuntimeException failure) {
    if (uncertain != null || !AttemptCompletions.cannotDecode(failure)) return false;
    SUCCESS_LOG.errorf(
        "Job %s succeeded, but its success cannot be saved because stored data of the job or of a"
            + " follow-up cannot be decoded; handling it as a failure: %s",
        job.getId(), failure);
    return true;
  }

  Outcome completeSuccess(AttemptCompletions writes, Success success) {
    JobEntity job = success.job();
    for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        return writeSuccess(writes, success);
      } catch (RuntimeException e) {
        if (cannotSaveSuccess(job, e)) throw e;
        if (uncertain == null && this.attempt != null && this.attempt.isRevoked()) {
          return Outcome.STUCK;
        }
        writes.observer.recordSuccessFinalizationRetry(job);
        if (attempt == MAX_ATTEMPTS) {
          reportStuck(writes, job, e);
          break;
        }

        SUCCESS_LOG.warnf(
            "Job %s success finalization failure on attempt %s/%s: %s",
            job.getId(), attempt, MAX_ATTEMPTS, e);
        if (!writes.sleepBeforeRetry(job, attempt)) {
          return Outcome.INTERRUPTED;
        }
      }
    }

    return Outcome.STUCK;
  }

  Outcome retrySuccess(AttemptCompletions writes, Success success, boolean reportStuck) {
    JobEntity job = success.job();
    try {
      return writeSuccess(writes, success);
    } catch (RuntimeException failure) {
      if (cannotSaveSuccess(job, failure)) throw failure;
      if (reportStuck) {
        reportStuck(writes, job, failure);
      } else {
        SUCCESS_LOG.warnf("Job %s success finalization still failing: %s", job.getId(), failure);
      }
      return Outcome.STUCK;
    }
  }

  enum Miss {
    CANCELED,
    SUPERSEDED,
    /** Recheck cancellation after the timeout transaction ends. */
    WRITE_MISSED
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

  // Only the worker or watchdog that won the timeout can bind or replay this decision.
  private AttemptTimeout timeout;

  AttemptTimeout timeout(Attempt attempt) {
    if (timeout == null) timeout = new AttemptTimeout(attempt);
    return timeout;
  }
}
