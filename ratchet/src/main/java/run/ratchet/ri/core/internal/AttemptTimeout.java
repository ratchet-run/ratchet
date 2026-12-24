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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
import run.ratchet.ri.core.internal.PostExecutionHandler.TerminalTimeoutTransition;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobRetryStore.RetryDisposition;

/** Settles execution timeouts for the owner of a RUNNING claim. */
final class AttemptTimeout {
  private static final Logger log = Logger.getLogger(JobTimeoutHandler.class);

  record Services(
      JobCrudStore jobs,
      JobRetryStore retries,
      PostExecutionHandler lifecycle,
      RetryPolicy policy,
      Predicate<Throwable> shouldNotRetry,
      Clock clock,
      @Nullable ErrorSanitizer sanitizer) {
    Services {
      Objects.requireNonNull(policy);
      Objects.requireNonNull(shouldNotRetry);
    }
  }

  private final UUID jobId;
  private final long timeoutSec;
  private final long expectedClaimSeq;
  private final @Nullable String nodeId;
  private final @Nullable Attempt attempt;
  private final @Nullable TimeoutRetry retainedRetry;
  private @Nullable PendingTerminal pendingTerminal;

  private record PendingTerminal(
      AttemptOutcome.UnconfirmedCompletion proof, JobEntity job, TimeoutException failure) {}

  AttemptTimeout(Attempt attempt) {
    this(attempt.jobId(), attempt.timeoutSeconds(), attempt.claimSeq(), attempt.nodeId(), attempt);
  }

  AttemptTimeout(UUID jobId, long timeoutSec, long expectedClaimSeq, @Nullable String nodeId) {
    this(jobId, timeoutSec, expectedClaimSeq, nodeId, null);
  }

  private AttemptTimeout(
      UUID jobId,
      long timeoutSec,
      long expectedClaimSeq,
      @Nullable String nodeId,
      @Nullable Attempt attempt) {
    this.jobId = jobId;
    this.timeoutSec = timeoutSec;
    this.expectedClaimSeq = expectedClaimSeq;
    this.nodeId = nodeId;
    this.attempt = attempt;
    retainedRetry = attempt == null ? null : new TimeoutRetry();
  }

  void settle(
      Services services,
      JobTimeoutHandler effects,
      Duration elapsedTime,
      boolean workerContextBound) {
    Duration observedElapsedTime = elapsedTime.isNegative() ? Duration.ZERO : elapsedTime;
    TimeoutException timeoutEx = JobTimeoutHandler.hardTimeoutException(timeoutSec);
    AtomicReference<Miss> miss = new AtomicReference<>();
    AtomicReference<String> acceptedRetryError = new AtomicReference<>();
    AtomicReference<FailedExecution> acceptedRetryAudit = new AtomicReference<>();
    AtomicReference<JobEntity> proposedTerminalJob = new AtomicReference<>();
    try {
      PendingTerminal pending = pendingTerminal;
      if (pending != null) {
        boolean confirmed = pending.proof().confirm();
        pendingTerminal = null;
        if (confirmed) {
          // The receipt proves this transition already won. Finish its exact audit row before
          // calling application code, even when shutdown has closed admission to fresh writes.
          attempt.history.finishTimeout(
              pending.failure().getClass().getName(), pending.job().getLastError());
          effects.invokeTerminalTimeoutCallback(
              pending.job(), pending.failure(), workerContextBound);
          return;
        }
        // Watchdog ownership revokes the worker. A new write still needs admission and the claim.
        if (attempt.isRevoked() && !attempt.outcome().isWatchdogTimeoutOwner()) return;
      }
      try (var permit =
          attempt == null ? FinalizationAdmission.UNRESTRICTED : attempt.enterFreshFinalization()) {
        if (permit == null) return;
        boolean committed =
            effects.runTimeoutTransition(
                timeoutEx,
                false,
                workerContextBound,
                prepared -> {
                  miss.set(null);
                  acceptedRetryError.set(null);
                  acceptedRetryAudit.set(null);
                  proposedTerminalJob.set(null);
                  return applyHardTimeoutTransition(
                      services,
                      effects,
                      timeoutEx,
                      observedElapsedTime,
                      miss,
                      acceptedRetryError,
                      acceptedRetryAudit,
                      proposedTerminalJob,
                      prepared);
                });
        JobEntity terminalJob = proposedTerminalJob.get();
        String acceptedError =
            committed && terminalJob != null
                ? terminalJob.getLastError()
                : acceptedRetryError.get();
        if (attempt != null && acceptedRetryAudit.get() != null) {
          attempt.history.acknowledge(acceptedRetryAudit.get());
        } else if (attempt != null && acceptedError != null) {
          attempt.history.finishTimeout(timeoutEx.getClass().getName(), acceptedError);
        }
        if (attempt != null && (miss.get() == Miss.CANCELED || miss.get() == Miss.SUPERSEDED)) {
          attempt.outcome().recordRetryMiss(miss.get());
        }
      }
    } catch (AttemptOutcome.UnconfirmedCompletion unknown) {
      JobEntity terminalJob = proposedTerminalJob.get();
      if (attempt != null && attempt.history.tracked() && terminalJob != null) {
        pendingTerminal = new PendingTerminal(unknown, terminalJob, timeoutEx);
      }
      throw unknown;
    } finally {
      // The cooperative worker checks for the cancel itself once this returns.
      if (!workerContextBound) {
        if (miss.get() == Miss.CANCELED) {
          AttemptOutcome.finishTimeoutMiss(services.jobs, attempt, miss.get());
        } else if (attempt != null && miss.get() == Miss.WRITE_MISSED) {
          try (var permit = attempt.enterFreshFinalization()) {
            if (permit != null)
              AttemptOutcome.finishTimeoutMiss(services.jobs, attempt, miss.get());
          }
        }
      }
    }
  }

  private Optional<TerminalTimeoutTransition> applyHardTimeoutTransition(
      Services services,
      JobTimeoutHandler effects,
      TimeoutException timeoutEx,
      Duration observedElapsedTime,
      AtomicReference<Miss> miss,
      AtomicReference<String> acceptedRetryError,
      AtomicReference<FailedExecution> acceptedRetryAudit,
      AtomicReference<JobEntity> proposedTerminalJob,
      Consumer<JobEntity> prepared) {
    String sanitizedError = sanitizeTimeoutError(services.sanitizer, timeoutEx);
    JobEntity job = services.jobs.findById(jobId).orElse(null);
    if (job == null) {
      log.infof("Job %s no longer exists when timeout handler ran", jobId);
      return Optional.empty();
    }

    Miss readMiss =
        AttemptOutcome.timeoutReadMiss(
            services.jobs, jobId, job, expectedClaimSeq, nodeId, attempt);
    if (readMiss != null) {
      miss.set(readMiss);
      return Optional.empty();
    }
    job.setPickedBy(nodeId);
    int readAttempts = job.getAttempts();
    boolean incrementAlreadyApplied = attempt != null && readAttempts > attempt.baselineAttempts();
    int newAttempts = incrementAlreadyApplied ? readAttempts : readAttempts + 1;
    if (incrementAlreadyApplied) {
      log.infof(
          "Job %s timeout retry increment was already applied (%s attempts)", jobId, newAttempts);
    }
    // The exclusive timeout owner can retry this transaction, sometimes after the worker exited.
    // Keep the policy decision and deadline but recheck the parent on every transaction.
    TimeoutRetry retry = retainedRetry == null ? new TimeoutRetry() : retainedRetry;
    AtomicBoolean parentClosed = new AtomicBoolean();
    Instant retryTime =
        retry.retryAt(
            job,
            newAttempts,
            timeoutEx,
            services.policy,
            services.shouldNotRetry,
            () -> {
              boolean ready = effects.batchAllowsRetry(job);
              parentClosed.set(!ready);
              return ready;
            },
            services.clock);
    if (retryTime != null) {
      FailedExecution history =
          attempt != null && services.retries instanceof JobAuditStore
              ? attempt.history.timeout(timeoutEx.getClass().getName(), sanitizedError)
              : null;
      ClaimRetryResult result =
          services.lifecycle.retryClaimInCurrentTransaction(
              services.retries,
              new ClaimRetry(
                  jobId,
                  expectedClaimSeq,
                  readAttempts,
                  incrementAlreadyApplied,
                  sanitizedError,
                  retryTime,
                  history));
      if (result.disposition() == RetryDisposition.SCHEDULED) {
        acceptedRetryError.set(sanitizedError);
        acceptedRetryAudit.set(history);
        effects.publishHardTimeoutRetryEvents(
            job, sanitizedError, newAttempts, retryTime, timeoutSec, observedElapsedTime);
        log.warnf(
            "Job %s timed out but has retries remaining (%s/%s) — rescheduled for %s",
            jobId, newAttempts, job.getMaxRetries(), retryTime);
        return Optional.empty();
      }
      if (result.disposition() != RetryDisposition.PARENT_CLOSED) {
        AttemptOutcome.warnRejectedOwnerWrite(jobId, expectedClaimSeq, nodeId, attempt);
        miss.set(
            result.disposition() == RetryDisposition.CANCELED_UNDER_CLAIM
                ? Miss.CANCELED
                : Miss.SUPERSEDED);
        return Optional.empty();
      }
      parentClosed.set(true);
      job.setJobType(JobExecutionType.BATCH_CHILD);
      job.setDependsOn(result.parentId());
      log.infof(
          "Job %s not retried: batch %s is closed (parent %s)",
          jobId,
          result.parentId(),
          new BatchRetryGuard.ParentState(true, result.parentStatus()).description());
    }

    // A terminal timeout charges the attempt in the completion write.
    job.setAttempts(newAttempts);
    if (job.getJobType() == JobExecutionType.BATCH_CHILD) {
      job.setExecutionDurationMs(observedElapsedTime.toMillis());
    }
    job.setLastError(sanitizedError);
    TerminalTimeoutTransition outcome =
        effects.terminalHardTimeoutTransition(
            job, sanitizedError, newAttempts, timeoutSec, observedElapsedTime);
    prepared.accept(job);
    proposedTerminalJob.set(job);
    boolean marked =
        parentClosed.get()
            ? services.lifecycle.completeTimeoutFailure(
                job, JobStatus.RUNNING, false, timeoutEx, outcome.eventsBeforeDlq(), true)
            : services.lifecycle.completeTimeoutFailure(
                job, JobStatus.RUNNING, false, timeoutEx, outcome.eventsBeforeDlq());
    if (!marked) {
      if (attempt != null) {
        attempt.markSuperseded();
      }
      miss.set(Miss.WRITE_MISSED);
      return Optional.empty();
    }
    log.infof("Job %s marked as FAILED due to hard timeout", jobId);
    job.setAttempts(newAttempts);
    job.setStatus(JobStatus.FAILED);
    job.setLastError(sanitizedError);
    return Optional.of(outcome);
  }

  private static String sanitizeTimeoutError(
      @Nullable ErrorSanitizer errorSanitizer, TimeoutException timeout) {
    if (errorSanitizer == null) {
      return timeout.getMessage();
    }
    try {
      String sanitized = errorSanitizer.sanitize(timeout);
      return sanitized != null ? sanitized : timeout.getClass().getName();
    } catch (Throwable sanitizerError) {
      log.warnf(
          sanitizerError,
          "Error sanitizer failed while preparing hard-timeout metadata; using exception class"
              + " fallback");
      return timeout.getClass().getName();
    }
  }

  /** The timeout owner keeps its policy decision and deadline across transition retries. */
  private static final class TimeoutRetry {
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
      log.warnf(failure, "Retry policy failed for timed-out job %s; finalizing the timeout", jobId);
      allowed = false;
    }
  }
}
