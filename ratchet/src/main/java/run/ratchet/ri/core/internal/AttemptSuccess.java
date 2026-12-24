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
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.internal.JobContinuation;
import run.ratchet.ri.core.TransactionalCompletion;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
import run.ratchet.ri.core.internal.JobTask.TerminalRetryWait;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.spi.TransactionalCompletionStore;

/** Finalizes a returned worker result and resolves the claim if its commit was not acknowledged. */
final class AttemptSuccess {
  private static final Logger log = Logger.getLogger(JobTask.class);

  private final AttemptOutcome owner;
  private final JobTask worker;
  private final JobEntity job;
  private final @Nullable Attempt attempt;
  private final JobStore jobStore;
  private final AttemptCompletions successFinalizer;

  AttemptSuccess(
      AttemptOutcome owner,
      JobTask worker,
      JobEntity job,
      @Nullable Attempt attempt,
      JobStore jobStore,
      AttemptCompletions successFinalizer) {
    this.owner = owner;
    this.worker = worker;
    this.job = job;
    this.attempt = attempt;
    this.jobStore = jobStore;
    this.successFinalizer = successFinalizer;
  }

  void bodyReturned(Instant start, Object result, @Nullable JobContinuation continuation) {
    if (finishIfCanceled(start)) return;
    worker.flushStateQuietly();
    if (continuation != null && continuation.delay() != null) {
      worker.continuations().requested(start, result != null, continuation.delay());
    } else {
      worker.reportSuccess(this, start, result);
    }
  }

  private boolean finishIfCanceled(Instant start) {
    try {
      if (!AttemptWrites.errorsAsExceptions(worker::wasJobCanceledDuringExecution)) return false;
    } catch (RuntimeException failure) {
      // The fenced success write still protects a concurrent cancellation.
      log.warnf(
          failure,
          "Job %s cancellation check unavailable; deferring to success finalization",
          job.getId());
      return false;
    }
    worker.handleCanceledDuringExecution(start);
    return true;
  }

  void returned(
      Instant start,
      Instant endTime,
      long executionMs,
      @Nullable Long queueMs,
      SerializedJobResult result,
      @Nullable Integer claimAttempts) {
    String resultJson = result.json();
    String resultType = result.type();
    AttemptCompletions.Outcome finalizationState =
        successFinalizer.finalizeSuccess(
            job,
            resultJson,
            resultType,
            start,
            endTime,
            executionMs,
            queueMs,
            claimAttempts,
            owner);
    if (finalizationState == AttemptCompletions.Outcome.INTERRUPTED) {
      worker.recordInterrupt(true);
      finalizationState =
          successFinalizer.retrySuccess(
              job,
              resultJson,
              resultType,
              start,
              endTime,
              executionMs,
              queueMs,
              true,
              claimAttempts,
              owner);
    }
    if (finalizationState == AttemptCompletions.Outcome.STUCK && attempt != null) {
      log.warnf(
          "Job %s success finalization remains stuck. Retrying without rerunning the body",
          job.getId());
      boolean interrupted = Thread.interrupted();
      worker.recordInterrupt(interrupted);
      long delayMs = worker.terminalRetryBaseDelay();
      try {
        while (finalizationState == AttemptCompletions.Outcome.STUCK) {
          TerminalRetryWait wait = worker.waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked()) return;
          finalizationState =
              successFinalizer.retrySuccess(
                  job,
                  resultJson,
                  resultType,
                  start,
                  endTime,
                  executionMs,
                  queueMs,
                  claimAttempts,
                  owner);
          if (finalizationState == AttemptCompletions.Outcome.STUCK) {
            interrupted |= Thread.interrupted();
            if (worker.terminalRetryRevoked()) return;
            // A write can fail before its fence. An unconfirmed write may itself have ended the
            // claim, so only its confirmation may decide.
            if (!owner.successUnconfirmed() && worker.claimEnded()) return;
          }
          delayMs = worker.nextTerminalRetryDelay(delayMs);
        }
      } finally {
        worker.recordInterrupt(interrupted);
      }
    }
    if (finalizationState == AttemptCompletions.Outcome.TERMINAL_SKIPPED) {
      finishRefusedSuccess();
      return;
    }
    if (finalizationState == AttemptCompletions.Outcome.STUCK) {
      return;
    }
    owner.recordWrite();

    worker.publishOrdinarySuccess(
        start,
        endTime,
        executionMs,
        queueMs,
        finalizationState == AttemptCompletions.Outcome.COMPLETED_FULL
            ? result
            : AttemptCompletions.REFUSED_RESULT);
  }

  /**
   * The store refused the write, so only the reason is open. Asks until the store can tell, or
   * until shutdown or the watchdog takes over.
   */
  private void finishRefusedSuccess() {
    worker.recordInterrupt(Thread.interrupted());
    long delayMs = worker.terminalRetryBaseDelay();
    while (!worker.finishLostClaim()) {
      if (attempt == null || worker.waitForTerminalRetry(delayMs).revoked()) {
        worker.handleSupersededSuccess();
        return;
      }
      delayMs = worker.nextTerminalRetryDelay(delayMs);
    }
  }

  TransactionalCompletion completeInCurrentTransaction(
      PostExecutionHandler lifecycle,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      @Nullable Long queueWaitMs) {
    return lifecycle.completeSuccessInCurrentTransaction(
        job, resultJson, resultType, start, end, durationMs, queueWaitMs, worker.claimAttempts());
  }

  enum TransactionState {
    COMMITTED,
    COMMIT_UNKNOWN,
    SHUTDOWN,
    FENCE_REJECTED,
    ROLLED_BACK
  }

  record TransactionResult(
      @Nullable TransactionState state,
      @Nullable Throwable failure,
      @Nullable Instant end,
      @Nullable SerializedJobResult result,
      @Nullable TransactionalCompletion completion) {}

  /** Returns the uncommitted failure to the worker's resilience and failure handlers. */
  @Nullable Throwable transactionFinished(
      Instant start, TransactionResult outcome, @Nullable Throwable failure) {
    if (outcome.state() == TransactionState.COMMITTED) {
      handleTransactionalSuccess(start, outcome);
      return null;
    }
    if (outcome.state() == TransactionState.COMMIT_UNKNOWN) {
      resolveCommitOutcome(start, outcome);
      return null;
    }
    if (outcome.state() == TransactionState.SHUTDOWN) return null;
    if (outcome.state() == TransactionState.FENCE_REJECTED) {
      worker.runFreshFinalization(
          () -> {
            if (AttemptOutcome.classifyMiss(jobStore, job.getId(), worker.expectedClaimSeq())
                == Miss.CANCELED) {
              worker.handleCanceledDuringExecution(start);
            } else {
              worker.handleSupersededSuccess();
            }
          });
      return null;
    }
    if (failure == null) {
      // A custom strategy returned a fallback, but nothing committed, so the attempt still fails.
      failure =
          outcome.failure() != null
              ? outcome.failure()
              : new IllegalStateException(
                  "Job "
                      + job.getId()
                      + " resilience strategy returned without a committed transaction, so the"
                      + " job's work was not saved");
    }
    return failure;
  }

  private void resolveCommitOutcome(Instant start, TransactionResult outcome) {
    if (attempt != null) attempt.holdTimeoutForWorker();
    TransactionalCompletionStore store =
        jobStore.capability(TransactionalCompletionStore.class).orElseThrow();
    boolean interrupted = Thread.interrupted();
    worker.recordInterrupt(interrupted);
    TerminalOutcome terminal = null;
    try {
      for (int readAttempt = 1; readAttempt <= 5; readAttempt++) {
        interrupted |= Thread.interrupted();
        try {
          terminal = readOutcome(store);
          break;
        } catch (RuntimeException readFailure) {
          if (readAttempt == 5 && attempt == null) {
            log.errorf(
                readFailure,
                "Job %s commit outcome could not be resolved; leaving it for orphan recovery"
                    + " or restart",
                job.getId());
            return;
          }
          if (worker.terminalRetryRevoked()) return;
          if (readAttempt == 5) break;
          interrupted |= Thread.interrupted();
          if (!worker.sleepTransactionBackoff(readAttempt)) {
            interrupted = true;
            worker.recordInterrupt(Thread.interrupted());
            if (worker.terminalRetryRevoked()) return;
          }
        }
      }
      if (terminal == null) {
        log.warnf(
            "Job %s commit outcome remains unknown; continuing outcome reads; body will not rerun",
            job.getId());
        long delayMs = worker.terminalRetryBaseDelay();
        while (terminal == null) {
          TerminalRetryWait wait = worker.waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked()) return;
          try {
            terminal = readOutcome(store);
          } catch (RuntimeException readFailure) {
            log.warnf("Job %s commit outcome read failed: %s", job.getId(), readFailure);
            interrupted |= Thread.interrupted();
            if (worker.terminalRetryRevoked()) return;
          }
          delayMs = worker.nextTerminalRetryDelay(delayMs);
        }
      }
    } finally {
      worker.recordInterrupt(interrupted);
    }
    switch (terminal) {
      case COMMITTED -> handleTransactionalSuccess(start, outcome);
      case ROLLED_BACK ->
          worker.runFreshFinalization(() -> worker.handleFailureSafely(outcome.failure()));
      case CANCELED ->
          worker.runFreshFinalization(() -> worker.handleCanceledDuringExecution(start));
      case SUPERSEDED -> worker.runFreshFinalization(worker::handleSupersededSuccess);
    }
  }

  private TerminalOutcome readOutcome(TransactionalCompletionStore store) {
    return AttemptWrites.errorsAsExceptions(
        () -> store.terminalOutcome(job.getId(), worker.expectedClaimSeq()));
  }

  private void handleTransactionalSuccess(Instant start, TransactionResult outcome) {
    owner.recordWrite();
    worker.publishTransactionalSuccess(start, outcome);
  }
}
