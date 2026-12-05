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
import java.util.function.LongSupplier;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;

/** Supplies the store writes, retry timing and observations used to complete a worker attempt. */
@ApplicationScoped
public class AttemptCompletions {

  // Operators can filter success-finalization messages by this category.
  static final Logger SUCCESS_LOG =
      Logger.getLogger("run.ratchet.ri.core.internal.JobSuccessFinalizer");
  private static final long[] BACKOFF_MS = {25L, 50L, 100L, 200L, 400L};
  private static final long JITTER_MAX_MS = 25L;

  private BatchStore batchStore;

  @Inject
  public AttemptCompletions(
      PostExecutionHandler lifecycle, ExecutionObserver observer, Instance<BatchStore> batches) {
    this(lifecycle, observer);
    this.batchStore = batches.isResolvable() ? batches.get() : null;
  }

  public void configureBatchStore(BatchStore batches) {
    this.batchStore = batches;
  }

  private final PostExecutionHandler lifecycle;
  final ExecutionObserver observer;
  private final Sleeper sleeper;
  private final LongSupplier jitter;

  protected AttemptCompletions() {
    this.lifecycle = null;
    this.observer = null;
    this.sleeper = null;
    this.jitter = null;
  }

  public AttemptCompletions(PostExecutionHandler lifecycle, ExecutionObserver observer) {
    this(
        lifecycle,
        observer,
        Thread::sleep,
        () -> ThreadLocalRandom.current().nextLong(JITTER_MAX_MS + 1L));
  }

  AttemptCompletions(
      PostExecutionHandler lifecycle,
      ExecutionObserver observer,
      Sleeper sleeper,
      LongSupplier jitter) {
    this.lifecycle = lifecycle;
    this.observer = observer;
    this.sleeper = sleeper;
    this.jitter = jitter;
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
      AttemptOutcome pending) {
    return pending.completeSuccess(
        this,
        new Success(
            job, resultJson, resultType, start, end, durationMs, queueWaitMs, expectedAttempts));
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
      AttemptOutcome pending) {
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
      AttemptOutcome pending) {
    return pending.completeMinimal(
        this,
        new Success(
            job, resultJson, resultType, start, end, durationMs, queueWaitMs, expectedAttempts),
        reportStuck);
  }

  record Success(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      long queueWaitMs,
      @Nullable Integer expectedAttempts) {}

  boolean writeFull(Success success) {
    return lifecycle.completeSuccess(
        success.job(),
        success.resultJson(),
        success.resultType(),
        success.start(),
        success.end(),
        success.durationMs(),
        success.queueWaitMs(),
        success.expectedAttempts());
  }

  boolean writeMinimal(Success success) {
    JobEntity job = success.job();
    boolean preserveResult =
        batchStore != null
            && job.getJobType() == JobExecutionType.BATCH_CHILD
            && job.getDependsOn() != null
            && batchStore
                .findBatchById(job.getDependsOn())
                .map(batch -> batch.getReducer() != null)
                .orElse(false);
    return preserveResult
        ? writeFull(success)
        : lifecycle.completeSuccessMinimal(
            job,
            success.start(),
            success.end(),
            success.durationMs(),
            success.queueWaitMs(),
            success.expectedAttempts());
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

  boolean sleepBeforeRetry(JobEntity job, int attempt) {
    long baseDelay = BACKOFF_MS[Math.min(attempt - 1, BACKOFF_MS.length - 1)];
    long delay = baseDelay + jitter.getAsLong();
    try {
      sleeper.sleep(delay);
      return true;
    } catch (InterruptedException e) {
      SUCCESS_LOG.warnf("Job %s finalization retry interrupted", job.getId());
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
