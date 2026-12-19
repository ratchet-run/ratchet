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
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.store.spi.JobRetryStore;

/** Releases the original worker claim at its scheduled time, including after a delayed handoff. */
final class AttemptRelease {
  private static final Logger log = Logger.getLogger(JobTask.class);
  private static final Runnable NO_CALLBACK = () -> {};

  record Request(
      UUID jobId,
      @Nullable String reason,
      Instant scheduledTime,
      int attempts,
      long claimSeq,
      @Nullable BooleanSupplier writeOverride) {
    Request(
        UUID jobId, @Nullable String reason, Instant scheduledTime, int attempts, long claimSeq) {
      this(jobId, reason, scheduledTime, attempts, claimSeq, null);
    }
  }

  enum ReleaseOutcome {
    /** The write landed on the worker. */
    ACCEPTED,
    /** The fenced write was rejected and the worker ran onRejected. */
    REJECTED,
    /** The drain accepted the handoff or already owns the first request for this claim. */
    HANDED_OFF,
    /** Revocation or interruption stopped further worker writes. */
    NOT_WRITTEN
  }

  private final AttemptOutcome owner;
  private final JobTask worker;
  private final @Nullable Attempt attempt;
  private final JobRetryStore store;
  private final @Nullable AttemptWrites writes;
  private final Request request;

  AttemptRelease(
      AttemptOutcome owner,
      JobTask worker,
      @Nullable Attempt attempt,
      JobRetryStore store,
      @Nullable AttemptWrites writes,
      Request request) {
    this.owner = owner;
    this.worker = worker;
    this.attempt = attempt;
    this.store = store;
    this.writes = writes;
    this.request = request;
  }

  boolean beforeBody() {
    return recordInlineRelease(worker::warnRejectedOwnerWrite);
  }

  void forOpenCircuit(@Nullable Runnable afterAccepted) {
    Runnable rejected =
        logged(
            () -> {
              if (worker.jobWasCanceled()) {
                if (attempt != null) attempt.markSuperseded();
                worker.handleCanceledDuringExecution(worker.cancelStart());
              } else {
                worker.warnRejectedOwnerWrite();
              }
            });
    if (afterAccepted == null) {
      recordInlineRelease(rejected);
      return;
    }
    Runnable confirmed =
        () -> {
          owner.recordWrite();
          logged(afterAccepted).run();
        };
    if (apply(rejected, confirmed, NO_CALLBACK) == ReleaseOutcome.ACCEPTED) confirmed.run();
  }

  /** The release has settled by now, so a callback that throws must not fail the job. */
  private Runnable logged(Runnable callback) {
    return () -> {
      try {
        callback.run();
      } catch (Throwable failure) {
        log.warnf(
            failure,
            "Job %s claim %s release callback failed",
            request.jobId(),
            request.claimSeq());
      }
    };
  }

  private boolean recordInlineRelease(Runnable rejected) {
    if (apply(rejected, NO_CALLBACK, NO_CALLBACK) != ReleaseOutcome.ACCEPTED) return false;
    owner.recordWrite();
    return true;
  }

  ReleaseOutcome apply(Runnable onRejected, Runnable afterAccepted, Runnable afterDropped) {
    boolean accepted;
    worker.recordInterrupt(Thread.interrupted());
    for (int retry = 1; ; retry++) {
      if (retry > 1 && revoked()) return ReleaseOutcome.NOT_WRITTEN;
      try {
        accepted = write();
        break;
      } catch (RuntimeException failure) {
        if (retry < JobTask.TRANSIENT_STORE_TRIES) {
          try {
            worker.sleepForRelease(
                ThreadLocalRandom.current()
                    .nextInt(
                        JobTask.TRANSIENT_BACKOFF_MIN_MS, JobTask.TRANSIENT_BACKOFF_MAX_MS + 1));
            continue;
          } catch (InterruptedException interrupted) {
            worker.recordInterrupt(true);
          }
        }
        if (!AttemptCompletions.isTransientStoreFailure(failure)) {
          log.warnf(
              failure,
              "Job %s claim %s could not be released",
              request.jobId(),
              request.claimSeq());
        }
        return retryOrHandOff(onRejected, afterAccepted, afterDropped);
      }
    }
    return inlineResult(accepted, onRejected);
  }

  private ReleaseOutcome retryOrHandOff(
      Runnable onRejected, Runnable afterAccepted, Runnable afterDropped) {
    Runnable afterRejected =
        worker.releaseHeldKeyOnRejection(request.jobId(), request.claimSeq(), onRejected);
    if (revoked()) return ReleaseOutcome.NOT_WRITTEN;
    if (handOff(afterAccepted, afterRejected, afterDropped)) return ReleaseOutcome.HANDED_OFF;
    while (true) {
      if (worker.interruptedDuringRelease()) {
        log.errorf(
            "Job %s stays RUNNING for shutdown reset or orphan recovery after interruption",
            request.jobId());
        return ReleaseOutcome.NOT_WRITTEN;
      }
      if (revoked()) return ReleaseOutcome.NOT_WRITTEN;
      try {
        worker.sleepForRelease(5000);
      } catch (InterruptedException interrupted) {
        worker.recordInterrupt(true);
        continue;
      }
      if (worker.interruptedDuringRelease()) continue;
      if (revoked()) return ReleaseOutcome.NOT_WRITTEN;
      boolean accepted;
      try {
        accepted = write();
      } catch (RuntimeException retryFailure) {
        if (revoked()) return ReleaseOutcome.NOT_WRITTEN;
        if (handOff(afterAccepted, afterRejected, afterDropped)) return ReleaseOutcome.HANDED_OFF;
        continue;
      }
      return inlineResult(accepted, onRejected);
    }
  }

  private ReleaseOutcome inlineResult(boolean accepted, Runnable rejected) {
    if (accepted) return ReleaseOutcome.ACCEPTED;
    rejected.run();
    return ReleaseOutcome.REJECTED;
  }

  private boolean write() {
    return AttemptWrites.errorsAsExceptions(
        () ->
            request.writeOverride() != null
                ? request.writeOverride().getAsBoolean()
                : store.releaseClaim(
                    request.jobId(),
                    request.reason(),
                    request.scheduledTime(),
                    request.attempts(),
                    request.claimSeq()));
  }

  private boolean handOff(Runnable accepted, Runnable rejected, Runnable dropped) {
    if (writes == null) return false;
    if (request.writeOverride() != null) {
      return writes.handOffClaim(
          request.jobId(),
          request.claimSeq(),
          request.reason(),
          request.scheduledTime(),
          request.attempts(),
          () -> attempt != null && attempt.isRevoked(),
          accepted,
          rejected,
          dropped,
          attempt != null && attempt.usesFinalizationAdmission() ? attempt : null,
          this::write);
    }
    if (attempt == null || !attempt.usesFinalizationAdmission()) {
      return writes.handOffClaim(
          request.jobId(),
          request.claimSeq(),
          request.reason(),
          request.scheduledTime(),
          request.attempts(),
          () -> attempt != null && attempt.isRevoked(),
          accepted,
          rejected,
          dropped);
    }
    return writes.handOffClaim(
        request.jobId(),
        request.claimSeq(),
        request.reason(),
        request.scheduledTime(),
        request.attempts(),
        attempt::isRevoked,
        accepted,
        rejected,
        dropped,
        attempt);
  }

  private boolean revoked() {
    if (attempt == null || !attempt.isRevoked()) return false;
    log.infof("Job %s claim reschedule belongs to the timeout watchdog", request.jobId());
    return true;
  }
}
