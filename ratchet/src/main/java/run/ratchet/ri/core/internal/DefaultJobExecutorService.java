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
import java.time.Duration;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.ExecutionResult;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;

/**
 * Executes jobs on the configured executor. A permit must be acquired before calling {@link
 * #execute}; it is released exactly once on completion, rejection, or cancellation. Jakarta EE
 * deployments should provide a managed executor through {@link ExecutorProvider}.
 */
@ApplicationScoped
public class DefaultJobExecutorService implements JobExecutorService {

  private static final Logger log = Logger.getLogger(DefaultJobExecutorService.class);
  static final Duration START_DEADLINE = Duration.ofSeconds(30);
  private final Duration startDeadline;
  private volatile ScheduledFuture<?> startCheck;
  final AttemptRunner attempts;
  private final PollerScheduler pollerScheduler;
  private final Object submissionLock = new Object();
  private final FinalizationAdmission finalizationAdmission = new FinalizationAdmission();
  private final AtomicBoolean acceptingExecutions = new AtomicBoolean(true);
  private final Set<TrackingFutureTask> activeFutures = ConcurrentHashMap.newKeySet();

  protected DefaultJobExecutorService() {
    this(null, null, START_DEADLINE);
  }

  @Inject
  public DefaultJobExecutorService(AttemptRunner attempts, PollerScheduler pollerScheduler) {
    this(attempts, pollerScheduler, START_DEADLINE);
  }

  DefaultJobExecutorService(
      AttemptRunner attempts, PollerScheduler pollerScheduler, Duration startDeadline) {
    this.startDeadline = startDeadline;
    this.attempts = attempts;
    this.pollerScheduler = pollerScheduler;
  }

  AttemptWrites attemptWrites() {
    return attempts.attemptWrites();
  }

  public void startGuardedOutcomeRecovery() {
    attemptWrites().startGuardedRecovery(this);
  }

  public void stopGuardedOutcomeRecovery() {
    AttemptWrites current = attempts.boundWrites();
    if (current != null) current.stopGuardedRecovery(this);
  }

  public void recoverGuardedOutcome() {
    AttemptWrites current = attempts.boundWrites();
    if (current != null) current.recoverGuardedOutcome();
  }

  void watchForUnstartedTasks(ScheduledExecutorService scheduler) {
    synchronized (submissionLock) {
      if (startCheck == null && acceptingExecutions.get()) {
        startCheck =
            scheduler.scheduleWithFixedDelay(this::checkForUnstartedTasks, 5, 5, TimeUnit.SECONDS);
      }
    }
  }

  void stopStartCheck() {
    synchronized (submissionLock) {
      var check = startCheck;
      startCheck = null;
      if (check != null) check.cancel(false);
    }
  }

  private void checkForUnstartedTasks() {
    long now = attempts.timing.nanoTime();
    long deadlineNanos = startDeadline.toNanos();
    for (var task : activeFutures) {
      if (startCheck == null) return;
      if (!task.handedOff || task.runnerStarted.get() || now - task.handedOffAt < deadlineNanos)
        continue;
      try {
        // Honor short timeouts even if the scan and the hard watchdog are due together.
        var attempt = Objects.requireNonNull(task.attempt);
        if (attempt.timeoutSeconds() <= startDeadline.toSeconds() || !task.abandonUnstarted())
          continue;
        attempts.giveBackUnstarted(
            attempt,
            () -> {
              if (pollerScheduler != null) pollerScheduler.wakeup();
            });
        log.warnf(
            """
            Executor for pool '%s' did not start job %s within %d seconds; returning its claim to the \
            queue. The executor dropped the task or is saturated.""",
            task.poolName, attempt.jobId(), startDeadline.toSeconds());
      } catch (Throwable failure) {
        task.reportUnstartedFailure(
            failure, "Ratchet could not recover the unstarted task of job %s");
      }
    }
  }

  /** The drain has ended. Shutdown reset returns these claims in one store operation. */
  void cancelUnstarted() {
    for (var task : activeFutures) {
      try {
        task.abandonUnstarted();
      } catch (Throwable failure) {
        task.reportUnstartedFailure(
            failure, "Ratchet could not cancel the unstarted task of job %s during shutdown");
      }
    }
  }

  private static void cancelTimeoutHandles(
      AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef) {
    JobTimeoutHandler.TimeoutHandles handles = handlesRef.getAndSet(null);
    if (handles != null) {
      handles.cancel();
    }
  }

  @Override
  public ExecutionResult execute(JobEntity job, String poolName) {
    return dispatch(
        job.getId(),
        job.getJobType(),
        poolName,
        start -> attempts.prepare(job, start, finalizationAdmission));
  }

  @Override
  public ExecutionResult execute(JobClaimDto claim, String poolName) {
    return dispatch(
        claim.id(),
        claim.jobType(),
        poolName,
        start -> attempts.prepare(claim, start, finalizationAdmission));
  }

  private ExecutionResult dispatch(
      UUID jobId,
      JobExecutionType type,
      String poolName,
      Function<Instant, AttemptRunner.Prepared> prepare) {
    Instant start = attempts.timing.clock().instant();
    AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef = new AtomicReference<>();
    ThreadPoolManager pool = attempts.pool(poolName);
    Runnable release = permitRelease(type, pool, handlesRef);
    try {
      var prepared = prepare.apply(start);
      Callable<Void> worker =
          () -> {
            try {
              return prepared.worker().call();
            } finally {
              cancelTimeoutHandles(handlesRef);
            }
          };
      return execute(jobId, prepared.attempt(), start, worker, handlesRef, pool, release);
    } catch (RuntimeException | Error failure) {
      release.run();
      throw failure;
    }
  }

  private Runnable permitRelease(
      JobExecutionType type,
      ThreadPoolManager pool,
      AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef) {
    AtomicBoolean released = new AtomicBoolean();
    return () -> {
      if (released.compareAndSet(false, true)) {
        try {
          pool.releasePermit(type);
        } finally {
          cancelTimeoutHandles(handlesRef);
          if (pollerScheduler != null) {
            // Admit the wakeup before touching CDI, but never hold a shutdown lock during it.
            try (var permit = finalizationAdmission.enter()) {
              if (permit != null) pollerScheduler.wakeup();
            }
          }
        }
      }
    };
  }

  private ExecutionResult execute(
      UUID jobId,
      Attempt attempt,
      Instant executionStartTime,
      Callable<Void> callable,
      AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef,
      ThreadPoolManager pool,
      Runnable release) {
    TrackingFutureTask task;
    try {
      task = prepareTask(callable, release, attempt, handlesRef);
    } catch (RejectedExecutionException e) {
      release.run();
      return ExecutionResult.rejected(e);
    }

    try {
      JobTimeoutHandler.TimeoutHandles handles =
          scheduleWatchdog(jobId, attempt, task, executionStartTime);
      handlesRef.set(handles);
      // A watchdog can cancel the future before its handles are published.
      if (task.isDone()) cancelTimeoutHandles(handlesRef);
      submitToExecutor(task, pool);
      return task.success;
    } catch (RuntimeException | Error e) {
      // Only the caller that cancels a pending task can report rejection. A runner or an
      // earlier cancellation already owns the claim in every other case.
      if (!task.cancelBeforeStart()) {
        reportCallbackFailure(
            jobId, e, "Executor reported failure after job %s started or was cancelled");
        return task.success;
      }
      cancelTimeoutHandles(handlesRef);
      EngineScheduler.rethrowOutOfMemory(e);
      if (e instanceof Error error) throw error;
      return ExecutionResult.rejected(
          e instanceof RejectedExecutionException rejected
              ? rejected
              : new RejectedExecutionException("Could not schedule execution", e));
    }
  }

  private void reportCallbackFailure(UUID jobId, Throwable failure, String message) {
    try {
      OutOfMemoryError oom = EngineScheduler.outOfMemory(failure);
      if (oom != null) {
        if (pollerScheduler instanceof DefaultPollerScheduler scheduler) {
          scheduler.stopOnOutOfMemory(oom);
          return;
        }
        if (pollerScheduler != null) pollerScheduler.stop();
      }
      log.warnf(failure, message, jobId);
    } catch (RuntimeException | Error ignored) {
      // A reporting failure cannot change who owns the claim.
    }
  }

  /**
   * Non-destructive drain: blocks until all currently-executing jobs reach a terminal state, or
   * until {@code timeout} elapses. Unlike {@link #shutdownActiveExecutions()}, does NOT cancel
   * running tasks. Pair with {@link DrainController#setDraining(boolean) DrainController
   * .setDraining(true)} on entry to prevent new work from arriving during the wait.
   *
   * <p>Primary consumer: TCK runtime adapters that need a non-destructive between-tests reset
   * without tearing down the application-scoped scheduler bean.
   *
   * @return {@code true} if the executor became idle within the timeout; {@code false} otherwise
   */
  @Override
  public boolean awaitIdle(Duration timeout) throws InterruptedException {
    long deadlineNanos = attempts.timing.nanoTime() + timeout.toNanos();
    while (!activeFutures.isEmpty()) {
      long remainingNanos = deadlineNanos - attempts.timing.nanoTime();
      if (remainingNanos <= 0) {
        break;
      }
      TrackingFutureTask snapshot;
      try {
        snapshot = activeFutures.iterator().next();
      } catch (NoSuchElementException raceLost) {
        break;
      }
      boolean exited = snapshot.awaitRunnerExit(Math.min(remainingNanos, 50_000_000L));
      if (!exited && attempts.timing.nanoTime() >= deadlineNanos) {
        break;
      }
    }
    return activeFutures.isEmpty();
  }

  /** Closes admission without waiting for already admitted work. */
  public void closeFinalizationAdmission() {
    synchronized (submissionLock) {
      int inFlight = finalizationAdmission.close();
      acceptingExecutions.set(false);
      if (inFlight > 0) {
        log.debugf(
            "Shutdown closed finalization admission with %s operation(s) in flight", inFlight);
      }
    }
  }

  @Override
  public int shutdownActiveExecutions() {
    stopStartCheck();
    closeFinalizationAdmission();
    synchronized (submissionLock) {
      for (TrackingFutureTask task : activeFutures) {
        if (task.attempt != null) {
          task.attempt.stopForShutdown(task);
        } else {
          task.cancel(true);
        }
      }
    }

    long deadlineNanos = attempts.timing.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (!activeFutures.isEmpty() && attempts.timing.nanoTime() < deadlineNanos) {
      long remainingNanos = deadlineNanos - attempts.timing.nanoTime();
      if (remainingNanos <= 0) {
        break;
      }
      try {
        boolean exited =
            activeFutures.iterator().next().awaitRunnerExit(Math.min(remainingNanos, 10_000_000L));
        if (!exited && attempts.timing.nanoTime() >= deadlineNanos) {
          break;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    if (!activeFutures.isEmpty()) {
      log.warnf("Shutdown proceeding with %s active job execution(s)", activeFutures.size());
    }
    return activeFutures.size();
  }

  private JobTimeoutHandler.TimeoutHandles scheduleWatchdog(
      UUID jobId, Attempt attempt, Future<?> fut, Instant executionStartTime) {
    try {
      return attempts.scheduleWatchdog(attempt, fut, executionStartTime);
    } catch (Exception e) {
      log.warnf(e, "Watchdog scheduling error for job %s; rejecting execution", jobId);
      throw new RejectedExecutionException("Timeout monitoring could not be scheduled", e);
    }
  }

  private TrackingFutureTask prepareTask(
      Callable<Void> callable,
      Runnable release,
      @Nullable Attempt attempt,
      AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef) {
    TrackingFutureTask task = new TrackingFutureTask(callable, release, attempt, handlesRef);
    synchronized (submissionLock) {
      if (!acceptingExecutions.get()) {
        throw new RejectedExecutionException("Job executor is shutting down");
      }
      activeFutures.add(task);
      return task;
    }
  }

  private void submitToExecutor(TrackingFutureTask task, ThreadPoolManager pool) {
    if (task.isCancelled()) {
      throw new RejectedExecutionException("Job execution was canceled before submission");
    }
    try {
      ExecutorService executor = pool.getExecutor();
      task.poolName = pool.poolName();
      executor.execute(task);
      if (task.isCancelled()) {
        throw new RejectedExecutionException("Job execution was canceled during submission");
      }
      // The start check must not return a claim while submission can still reject it.
      task.handedOffAt = attempts.timing.nanoTime();
      task.handedOff = true;
    } catch (RuntimeException e) {
      // Cancellation or the actual runner exit owns tracking cleanup. An executor may throw
      // after starting the task; removing it here would hide an interruption-ignoring runner.
      if (e instanceof RejectedExecutionException rejected) {
        throw rejected;
      }
      throw new RejectedExecutionException("Job executor could not accept task", e);
    }
  }

  private volatile Runnable idleNotification = () -> {};

  @Override
  public BooleanSupplier onIdle(Runnable notification) {
    idleNotification = Objects.requireNonNull(notification, "notification");
    return activeFutures::isEmpty;
  }

  private final class TrackingFutureTask extends FutureTask<Void> {

    // Once the runner starts, reporting success must not need another allocation.
    private final ExecutionResult success = ExecutionResult.success(this);
    private final AtomicBoolean runnerStarted = new AtomicBoolean(false);
    private final CountDownLatch runnerExited = new CountDownLatch(1);
    private final Runnable release;
    private final AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef;
    private final @Nullable Attempt attempt;
    private String poolName;
    private long handedOffAt;
    private volatile boolean handedOff;

    private TrackingFutureTask(
        Callable<Void> callable,
        Runnable release,
        @Nullable Attempt attempt,
        AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef) {
      super(callable);
      this.handlesRef = handlesRef;
      this.release = release;
      this.attempt = attempt;
    }

    @Override
    public void run() {
      synchronized (this) {
        if (isCancelled()) {
          return;
        }
        runnerStarted.set(true);
      }
      try {
        super.run();
      } finally {
        markRunnerExited();
      }
    }

    private synchronized boolean cancelBeforeStart() {
      return !runnerStarted.get() && cancel(false);
    }

    private synchronized boolean abandonUnstarted() {
      if (!handedOff || runnerStarted.get() || isDone()) return false;
      var owner = Objects.requireNonNull(attempt);
      // Take ownership under the claim monitor, then drop it before cancellation calls done().
      if (!owner.takeOverUnstarted()) return false;
      try {
        return owner.cancelExecution(this);
      } catch (Throwable failure) {
        // FutureTask marks the task cancelled before done() runs the release callbacks.
        if (!isCancelled()) throw failure;
        reportCallbackFailure(
            owner.jobId(),
            failure,
            "A callback failed while Ratchet canceled the unstarted task of job %s. Ratchet still returns its claim.");
        return true;
      }
    }

    private void reportUnstartedFailure(Throwable failure, String message) {
      EngineScheduler.rethrowOutOfMemory(failure);
      log.warnf(failure, message, attempt == null ? null : attempt.jobId());
    }

    @Override
    protected void done() {
      cancelTimeoutHandles(handlesRef);
      if (!runnerStarted.get()) {
        markRunnerExited();
      }
    }

    private boolean awaitRunnerExit(long timeoutNanos) throws InterruptedException {
      return attempts.timing.waitForExit().await(runnerExited, timeoutNanos);
    }

    private void markRunnerExited() {
      try {
        release.run();
      } finally {
        activeFutures.remove(this);
        runnerExited.countDown();
        if (activeFutures.isEmpty()) idleNotification.run();
      }
    }
  }
}
