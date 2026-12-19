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
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.entity.JobEntity;

/** Supplies the store writes, retry timing and observations used to complete a worker attempt. */
@ApplicationScoped
public class AttemptCompletions {

  // Operators can filter success-finalization messages by this category.
  static final Logger SUCCESS_LOG =
      Logger.getLogger("run.ratchet.ri.core.internal.JobSuccessFinalizer");
  private static final long[] BACKOFF_MS = {25L, 50L, 100L, 200L, 400L};
  private static final long JITTER_MAX_MS = 25L;

  static final SerializedJobResult REFUSED_RESULT =
      SerializedJobResult.truncated("{\"_truncated\":true,\"_refusedByStore\":true}");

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

  @Inject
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
   * Retries the success write with backoff. On interruption the caller records the interrupt and
   * retries with a clear thread flag.
   */
  public Outcome finalizeSuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      @Nullable Long queueWaitMs,
      @Nullable Integer expectedAttempts,
      AttemptOutcome pending) {
    return pending.completeSuccess(
        this,
        new Success(
            job, resultJson, resultType, start, end, durationMs, queueWaitMs, expectedAttempts));
  }

  /** Makes one more write of the same success. */
  public Outcome retrySuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      @Nullable Long queueWaitMs,
      @Nullable Integer expectedAttempts,
      AttemptOutcome pending) {
    return retrySuccess(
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

  Outcome retrySuccess(
      JobEntity job,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      long durationMs,
      @Nullable Long queueWaitMs,
      boolean reportStuck,
      @Nullable Integer expectedAttempts,
      AttemptOutcome pending) {
    return pending.retrySuccess(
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
      @Nullable Long queueWaitMs,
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
    return lifecycle.completeSuccessMinimal(
        success.job(),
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

  /**
   * SQLState class 22 means "data exception". The database read the statement and refused a value
   * in it. An outage never gives this answer, and the same value is refused every time. The value
   * can be the result or a follow-up argument made from it. If the database refuses anything else,
   * the write with the marker fails too and the result is kept.
   */
  static boolean refusesValue(Throwable failure) {
    if (isTransientStoreFailure(failure)) return false;
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof SQLException sql) {
        String state = sql.getSQLState();
        if (state != null && state.startsWith("22")) return true;
      }
    }
    return false;
  }

  /**
   * A stored value cannot be decoded here, for example because its key was removed. Every try reads
   * the same value, so no worker may wait for it. Damaged JSON arrives as an {@code
   * IllegalArgumentException} and a MongoDB value of the wrong type as a {@code
   * ClassCastException}.
   */
  public static boolean cannotDecode(Throwable failure) {
    if (JobTask.isPoison(failure)) return true;
    if (AttemptOutcome.mayPassLater(failure)) return false;
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof EncryptionConfigurationException
          || cause instanceof IllegalArgumentException
          || cause instanceof ClassCastException) return true;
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
    /** The caller owns interrupt restoration and the next success write. */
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
