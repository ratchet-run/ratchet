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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalDelivery;
import run.ratchet.ri.core.internal.AttemptRelease.ReleaseOutcome;
import run.ratchet.ri.core.internal.JobTask.TerminalRetryWait;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.spi.JobStateStore.VersionedState;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.util.ExtensionValidation;

/**
 * Spends the continuation counter once for this claim, then releases the claim without a charge.
 */
final class AttemptContinuation {
  private static final Logger log = Logger.getLogger(JobTask.class);
  private static final String CONTINUATION_NAMESPACE = "ratchet.continuation";

  private final AttemptOutcome owner;
  private final JobTask worker;
  private final Attempt attempt;
  private final JobEntity job;
  private final JobStore jobStore;
  private final PayloadSerializer payloadSerializer;
  private final int maxContinuations;

  AttemptContinuation(
      AttemptOutcome owner,
      JobTask worker,
      Attempt attempt,
      JobEntity job,
      JobStore jobStore,
      PayloadSerializer payloadSerializer,
      int maxContinuations) {
    this.owner = owner;
    this.worker = worker;
    this.attempt = attempt;
    this.job = job;
    this.jobStore = jobStore;
    this.payloadSerializer = payloadSerializer;
    this.maxContinuations = maxContinuations;
  }

  void requested(Instant start, boolean hasReturnedValue, Duration delay) {
    if (attempt.isSuperseded()) {
      worker.discardExecution();
      return;
    }
    JobStateStore store = jobStore.capability(JobStateStore.class).orElseThrow();
    Long next = spendCounter(start, store);
    if (next == null) return;
    Instant scheduled = worker.effective().instant().plus(delay);
    Runnable landed =
        () -> {
          owner.recordWrite();
          worker.publishContinuation(next, scheduled, delay);
        };
    ReleaseOutcome outcome =
        worker.releaseContinuation(
            scheduled, () -> continuationRejected(start), landed, this::continuationDropped);
    if (outcome == ReleaseOutcome.ACCEPTED) {
      landed.run();
    } else if (outcome == ReleaseOutcome.REJECTED) {
      return;
    } else if (outcome == ReleaseOutcome.NOT_WRITTEN) {
      worker.discardExecution();
      return;
    }
    if (hasReturnedValue) log.debugf("Job %s continuation return value ignored", job.getId());
    worker.endContinuationSpan(start);
  }

  private @Nullable Long spendCounter(Instant start, JobStateStore store) {
    long nextCount;
    int conflicts = 0;
    int transientFailures = 0;
    boolean terminalRetry = false;
    boolean interrupted = Thread.interrupted();
    worker.recordInterrupt(interrupted);
    long delayMs = worker.terminalRetryBaseDelay();
    try {
      while (true) {
        boolean counterStoreCall = false;
        try {
          worker.recordInterrupt(Thread.interrupted());
          counterStoreCall = true;
          var state = store.getState(job.getId(), CONTINUATION_NAMESPACE);
          counterStoreCall = false;
          if ((transientFailures > 0 || terminalRetry) && worker.terminalRetryRevoked()) {
            worker.discardExecution();
            return null;
          }
          Counter counter = readCounter(state);
          long count = counter.count();
          Long claimSeq = counter.claimSeq();
          if (claimSeq != null && claimSeq.equals(worker.expectedClaimSeq())) {
            nextCount = count;
            break;
          }
          if (count >= maxContinuations) {
            reachedLimit(store, state);
            return null;
          }
          String json = continuationJson(count + 1, worker.expectedClaimSeq());
          worker.recordInterrupt(Thread.interrupted());
          counterStoreCall = true;
          StateWriteResult result =
              state.isEmpty()
                  ? store.initState(
                      job.getId(), CONTINUATION_NAMESPACE, json, worker.expectedClaimSeq())
                  : store.updateState(
                      job.getId(),
                      CONTINUATION_NAMESPACE,
                      json,
                      state.get().version(),
                      worker.expectedClaimSeq());
          counterStoreCall = false;
          if (result == StateWriteResult.UPDATED) {
            nextCount = count + 1;
            break;
          }
          if (result == StateWriteResult.SUPERSEDED) {
            attempt.markSuperseded();
            if (worker.jobWasCanceled()) {
              // A cancel committed after the post-body check and superseded the counter write.
              worker.handleCanceledDuringExecution(start);
            } else {
              worker.discardExecution();
            }
            return null;
          }
          if (++conflicts == 3) {
            throw new IllegalStateException(
                "Continuation counter write conflicted on all 3 attempts");
          }
        } catch (RuntimeException failure) {
          if (!counterStoreCall) throw failure;
          if (!AttemptCompletions.isTransientStoreFailure(failure)) {
            if (worker.terminalRetryRevoked()) {
              worker.discardExecution();
              return null;
            }
            throw failure;
          }
          boolean retryInterrupted = Thread.interrupted();
          interrupted |= retryInterrupted;
          if (worker.terminalRetryRevoked()) {
            worker.discardExecution();
            return null;
          }
          if (!terminalRetry
              && !retryInterrupted
              && ++transientFailures < JobTask.TRANSIENT_STORE_TRIES) {
            try {
              worker.waitForCounterRetry();
              if (worker.terminalRetryRevoked()) {
                worker.discardExecution();
                return null;
              }
              continue;
            } catch (InterruptedException sleepInterrupted) {
              interrupted = true;
              worker.recordInterrupt(true);
            }
          }
          if (!terminalRetry) {
            terminalRetry = true;
            log.warnf(
                "Job %s continuation counter write keeps failing; continuing retries; body will not"
                    + " rerun",
                job.getId());
          }
          // Shutdown revokes without interrupting a worker past its body. Notice it after
          // sleep ends, as in the success finalization loop.
          TerminalRetryWait wait = worker.waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked() || worker.terminalRetryRevoked()) {
            worker.discardExecution();
            return null;
          }
          delayMs = worker.nextTerminalRetryDelay(delayMs);
        }
      }
      if ((transientFailures > 0 || terminalRetry) && worker.terminalRetryRevoked()) {
        worker.discardExecution();
        return null;
      }
    } finally {
      worker.recordInterrupt(interrupted);
    }
    return nextCount;
  }

  private record Counter(long count, @Nullable Long claimSeq) {}

  private Counter readCounter(Optional<VersionedState> state) {
    if (state.isEmpty()) return new Counter(0, null);
    try {
      Map<?, ?> decoded = payloadSerializer.deserialize(state.get().json(), Map.class);
      Long claimSeq = continuationClaimSeq(decoded);
      Object value = decoded == null ? null : decoded.get("count");
      if (!(value instanceof Number number)) {
        throw new IllegalArgumentException("Counter is not a number");
      }
      long count = exactLong(number);
      if (count < 0) throw new IllegalArgumentException("Counter is negative");
      return new Counter(count, claimSeq);
    } catch (RuntimeException malformed) {
      log.warnf("Job %s has a malformed continuation counter; treating it as 0", job.getId());
      // A malformed count was not written by this code, so its stamp proves nothing.
      return new Counter(0, null);
    }
  }

  private void reachedLimit(JobStateStore store, Optional<VersionedState> state) {
    IllegalStateException failure =
        new IllegalStateException(
            "Continuation limit "
                + maxContinuations
                + " reached (ratchet.execution.max-continuations)");
    String sanitized = worker.sanitizeError(failure);
    int failedAttempt = job.getAttempts() + 1;
    worker
        .failures()
        .handleNonRetryableFailure(
            failure,
            job.getAttempts(),
            sanitized,
            failedAttempt,
            delivery -> resetCounter(store, state, delivery));
  }

  private void resetCounter(
      JobStateStore store, Optional<VersionedState> state, TerminalDelivery delivery) {
    boolean interrupted = Thread.interrupted();
    try {
      if (!store.updateState(
          job.getId(),
          CONTINUATION_NAMESPACE,
          continuationJson(0),
          state.orElseThrow().version())) {
        log.warnf("Job %s continuation counter reset lost a version race", job.getId());
      }
    } catch (RuntimeException resetFailure) {
      log.warnf(resetFailure, "Job %s could not reset continuation counter", job.getId());
    } finally {
      if (delivery == TerminalDelivery.INLINE) {
        worker.recordInterrupt(interrupted);
      } else if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void continuationRejected(Instant start) {
    if (worker.jobWasCanceled()) {
      attempt.markSuperseded();
      worker.handleCanceledDuringExecution(start);
    } else {
      worker.warnRejectedOwnerWrite();
      worker.discardExecution();
    }
  }

  private void continuationDropped() {
    worker.discardExecution();
    log.warnf(
        "Job %s continuation claim left to the watchdog, shutdown reset or orphan recovery",
        job.getId());
  }

  private String continuationJson(long count) {
    return payloadSerializer.serialize(Map.of("count", count), ExtensionValidation.MAX_STATE_BYTES);
  }

  private Long continuationClaimSeq(Map<?, ?> decoded) {
    try {
      Object value = decoded == null ? null : decoded.get("claimSeq");
      if (!(value instanceof Number number)) return null;
      return exactLong(number);
    } catch (RuntimeException malformed) {
      return null;
    }
  }

  private static long exactLong(Number number) {
    return number instanceof BigInteger integer
        ? integer.longValueExact()
        : number instanceof BigDecimal decimal
            ? decimal.longValueExact()
            : new BigDecimal(number.toString()).longValueExact();
  }

  private String continuationJson(long count, long claimSeq) {
    Map<String, Long> counter = new LinkedHashMap<>();
    counter.put("count", count);
    counter.put("claimSeq", claimSeq);
    return payloadSerializer.serialize(counter, ExtensionValidation.MAX_STATE_BYTES);
  }
}
