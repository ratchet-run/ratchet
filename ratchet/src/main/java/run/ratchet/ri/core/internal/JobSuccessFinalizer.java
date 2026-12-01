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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;

/** Persists successful execution using bounded retries and a result-free fallback. */
@ApplicationScoped
public class JobSuccessFinalizer {

  private static final Logger log = Logger.getLogger(JobSuccessFinalizer.class);
  private static final int MAX_ATTEMPTS = 5;
  private static final long[] BACKOFF_MS = {25L, 50L, 100L, 200L, 400L};
  private static final long JITTER_MAX_MS = 25L;

  private BatchStore batchStore;

  @Inject
  public JobSuccessFinalizer(
      PostExecutionHandler lifecycle, ExecutionObserver observer, Instance<BatchStore> batches) {
    this(lifecycle, observer);
    this.batchStore = batches.isResolvable() ? batches.get() : null;
  }

  public void configureBatchStore(BatchStore batches) {
    this.batchStore = batches;
  }

  private final PostExecutionHandler lifecycle;
  private final ExecutionObserver observer;
  private final Sleeper sleeper;
  private final LongSupplier jitter;

  protected JobSuccessFinalizer() {
    this.lifecycle = null;
    this.observer = null;
    this.sleeper = null;
    this.jitter = null;
  }

  public JobSuccessFinalizer(PostExecutionHandler lifecycle, ExecutionObserver observer) {
    this(
        lifecycle,
        observer,
        Thread::sleep,
        () -> ThreadLocalRandom.current().nextLong(JITTER_MAX_MS + 1L));
  }

  JobSuccessFinalizer(
      PostExecutionHandler lifecycle,
      ExecutionObserver observer,
      Sleeper sleeper,
      LongSupplier jitter) {
    this.lifecycle = lifecycle;
    this.observer = observer;
    this.sleeper = sleeper;
    this.jitter = jitter;
  }

  /** Owned by a single worker across both full and minimal retries. */
  public static final class PendingSuccess {
    private PostExecutionHandler.UnconfirmedCompletion uncertain;
    private Outcome originalOutcome;

    Outcome write(Outcome onSuccess, BooleanSupplier write) {
      if (uncertain != null) {
        boolean committed = uncertain.confirm();
        uncertain = null;
        if (committed) return originalOutcome;
      }
      try {
        return write.getAsBoolean() ? onSuccess : Outcome.TERMINAL_SKIPPED;
      } catch (PostExecutionHandler.UnconfirmedCompletion failure) {
        originalOutcome = onSuccess;
        uncertain = failure;
        throw failure;
      }
    }
  }

  /**
   * Persists full success, falling back to minimal success after transient conflicts are exhausted.
   * An interrupted retry returns INTERRUPTED before further store work; the caller must record the
   * interrupt and perform the minimal write with a clear thread flag.
   */
  public Outcome finalizeSuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      long queueWaitMs,
      @Nullable Integer expectedAttempts,
      PendingSuccess pending) {
    for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        return pending.write(
            Outcome.COMPLETED_FULL,
            () ->
                lifecycle.completeSuccess(
                    job,
                    resultJson,
                    resultType,
                    start,
                    end,
                    durationMs,
                    queueWaitMs,
                    expectedAttempts));
      } catch (RuntimeException e) {
        if (!isTransientStoreFailure(e)) throw e;
        observer.recordSuccessFinalizationRetry(job);
        if (attempt == MAX_ATTEMPTS) {
          log.warnf(
              "Job %s exhausted success finalization retries after transient store conflicts: %s",
              job.getId(), e.getMessage());
          break;
        }

        log.warnf(
            "Job %s transient success finalization failure on attempt %s/%s: %s",
            job.getId(), attempt, MAX_ATTEMPTS, e.getMessage());
        if (!sleepBeforeRetry(job, attempt)) {
          return Outcome.INTERRUPTED;
        }
      }
    }

    return finalizeMinimalSuccess(
        job,
        resultJson,
        resultType,
        start,
        end,
        durationMs,
        queueWaitMs,
        true,
        expectedAttempts,
        pending);
  }

  /** Makes one reducer-preserving minimal success write after full retries are exhausted. */
  public Outcome finalizeMinimalSuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      long queueWaitMs,
      @Nullable Integer expectedAttempts,
      PendingSuccess pending) {
    return finalizeMinimalSuccess(
        job,
        resultJson,
        resultType,
        start,
        end,
        durationMs,
        queueWaitMs,
        false,
        expectedAttempts,
        pending);
  }

  Outcome finalizeMinimalSuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      long queueWaitMs,
      boolean reportStuck,
      @Nullable Integer expectedAttempts,
      PendingSuccess pending) {
    try {
      Outcome outcome =
          pending.write(
              Outcome.COMPLETED_MINIMAL,
              () -> {
                boolean preserveResult =
                    batchStore != null
                        && job.getJobType() == JobExecutionType.BATCH_CHILD
                        && job.getDependsOn() != null
                        && batchStore
                            .findBatchById(job.getDependsOn())
                            .map(batch -> batch.getReducer() != null)
                            .orElse(false);
                return preserveResult
                    ? lifecycle.completeSuccess(
                        job,
                        resultJson,
                        resultType,
                        start,
                        end,
                        durationMs,
                        queueWaitMs,
                        expectedAttempts)
                    : lifecycle.completeSuccessMinimal(
                        job, start, end, durationMs, queueWaitMs, expectedAttempts);
              });
      if (outcome == Outcome.COMPLETED_MINIMAL) {
        observer.recordSuccessFinalizationMinimal(job);
        log.warnf(
            "Job %s persisted minimal success after transient store finalization conflicts",
            job.getId());
      }
      return outcome;
    } catch (RuntimeException e) {
      if (!isTransientStoreFailure(e)) throw e;
      if (reportStuck) {
        observer.recordSuccessFinalizationStuck(job);
        log.errorf(
            e,
            "Job %s succeeded but success finalization is stuck after transient store conflicts",
            job.getId());
      }
      return Outcome.STUCK;
    }
  }

  /** Transaction interceptors can fail before the store translates a JDBC exception. */
  public static boolean isTransientStoreFailure(Throwable failure) {
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof RatchetTransientStoreException
          || cause instanceof SQLTransientException
          || cause instanceof SQLRecoverableException) return true;
      if (cause instanceof SQLException sql) {
        String state = sql.getSQLState();
        if (state != null && (state.startsWith("08") || state.startsWith("40"))) return true;
        // Hikari's closed-connection sentinel has no SQL state. It can replace the original
        // connection exception when Spring rolls back a failed completion transaction.
        if (state == null && "Connection is closed".equals(sql.getMessage())) return true;
      }
    }
    return false;
  }

  private boolean sleepBeforeRetry(JobEntity job, int attempt) {
    long baseDelay = BACKOFF_MS[Math.min(attempt - 1, BACKOFF_MS.length - 1)];
    long delay = baseDelay + jitter.getAsLong();
    try {
      sleeper.sleep(delay);
      return true;
    } catch (InterruptedException e) {
      log.warnf("Job %s finalization retry interrupted", job.getId());
      return false;
    }
  }

  public enum Outcome {
    /** The caller owns interrupt restoration and the minimal-success fallback. */
    INTERRUPTED,
    COMPLETED_FULL,
    COMPLETED_MINIMAL,
    TERMINAL_SKIPPED,
    STUCK
  }

  @FunctionalInterface
  interface Sleeper {
    void sleep(long delayMs) throws InterruptedException;
  }
}
