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
import java.time.Clock;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.internal.RatchetConfigKeys;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.ExecutionResult;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.ResilienceStrategy;
import run.ratchet.spi.ResultPersistenceStrategy;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobStore;

/**
 * Executes jobs on the configured executor. A permit must be acquired before calling {@link
 * #execute}; it is released exactly once on completion, rejection, or cancellation. Jakarta EE
 * deployments should provide a managed executor through {@link ExecutorProvider}.
 */
@ApplicationScoped
public class DefaultJobExecutorService implements JobExecutorService {

  private static final Logger log = Logger.getLogger(DefaultJobExecutorService.class);
  private ConnectionPoolSize connectionPoolSize;

  public void configureConnectionPoolWarning(ConnectionPoolSize size) {
    this.connectionPoolSize = size;
  }

  private final PoolRegistry poolRegistry;
  private final JobTimeoutHandler timeoutHandler;
  private final HeldKeyReleases holdReleases;
  private final PermitReleases permitReleases;
  private final int releaseParallelism;
  private final Object writeBinding = new Object();
  private volatile @Nullable AttemptWrites writes;
  private final ExecutorProvider executorProvider;
  private final RatchetOptions options;
  private final JobStore jobStore;
  private final ResourcePermitService resourcePermitService;
  private final PostExecutionHandler postExecutionHandler;
  private final NodeIdentityProvider nodeIdProvider;
  private final ExecutionObserver executionObserver;
  private final PreExecutionValidator preExecutionValidator;
  private final JobPayloadInvoker payloadInvoker;
  private final JobTransaction jobTransaction;
  private final AttemptCompletions successFinalizer;
  private final RetryPolicy retryPolicy;
  private final ResilienceStrategy resilienceStrategy;
  private final ErrorSanitizer errorSanitizer;
  private final JobLoggerFactory jobLoggerFactory;
  private final ResultPersistenceStrategy resultPersistenceStrategy;
  private final JobAuthorizationPolicy authorizationPolicy;
  private final AfterCommitRegistrar afterCommitRegistrar;
  private final JobStateFlusher jobStateFlusher;
  private final PayloadSerializer payloadSerializer;
  private final PollerScheduler pollerScheduler;
  private final ExecutionTiming timing;
  private final PreExecutionArgResolver argResolver;
  private final Object submissionLock = new Object();
  private final FinalizationAdmission finalizationAdmission = new FinalizationAdmission();
  private final AtomicBoolean acceptingExecutions = new AtomicBoolean(true);
  private final Set<TrackingFutureTask> activeFutures = ConcurrentHashMap.newKeySet();

  protected DefaultJobExecutorService() {
    this.poolRegistry = null;
    this.timeoutHandler = null;
    this.holdReleases = null;
    this.permitReleases = null;
    this.releaseParallelism = 0;
    this.executorProvider = null;
    this.options = null;
    this.jobStore = null;
    this.resourcePermitService = null;
    this.postExecutionHandler = null;
    this.nodeIdProvider = null;
    this.executionObserver = null;
    this.preExecutionValidator = null;
    this.payloadInvoker = null;
    this.jobTransaction = null;
    this.successFinalizer = null;
    this.retryPolicy = null;
    this.resilienceStrategy = null;
    this.errorSanitizer = null;
    this.jobLoggerFactory = null;
    this.resultPersistenceStrategy = null;
    this.authorizationPolicy = null;
    this.afterCommitRegistrar = null;
    this.jobStateFlusher = null;
    this.payloadSerializer = null;
    this.pollerScheduler = null;
    this.timing = ExecutionTiming.system(null);
    this.argResolver = null;
  }

  @Inject
  public DefaultJobExecutorService(
      PoolRegistry poolRegistry,
      JobTimeoutHandler timeoutHandler,
      ExecutorProvider executorProvider,
      JobStore jobStore,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler postExecutionHandler,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver executionObserver,
      PreExecutionValidator preExecutionValidator,
      JobPayloadInvoker payloadInvoker,
      JobTransaction jobTransaction,
      AttemptCompletions successFinalizer,
      RetryPolicy retryPolicy,
      ResilienceStrategy resilienceStrategy,
      ErrorSanitizer errorSanitizer,
      PollerScheduler pollerScheduler,
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      Clock clock,
      Instance<PreExecutionArgResolver> argResolver,
      Instance<ConnectionPoolSize> connectionPoolSize,
      RatchetOptions options) {
    this(
        argResolver != null && argResolver.isResolvable() ? argResolver.get() : null,
        poolRegistry,
        timeoutHandler,
        executorProvider,
        jobStore,
        resourcePermitService,
        postExecutionHandler,
        nodeIdProvider,
        executionObserver,
        preExecutionValidator,
        payloadInvoker,
        jobTransaction,
        successFinalizer,
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        pollerScheduler,
        jobLoggerFactory,
        resultPersistenceStrategy,
        authorizationPolicy,
        payloadSerializer,
        afterCommitRegistrar,
        jobStateFlusher,
        clock,
        options);
    this.connectionPoolSize =
        connectionPoolSize != null && connectionPoolSize.isResolvable()
            ? connectionPoolSize.get()
            : null;
  }

  public DefaultJobExecutorService(
      PoolRegistry poolRegistry,
      JobTimeoutHandler timeoutHandler,
      ExecutorProvider executorProvider,
      JobStore jobStore,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler postExecutionHandler,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver executionObserver,
      PreExecutionValidator preExecutionValidator,
      JobPayloadInvoker payloadInvoker,
      JobTransaction jobTransaction,
      AttemptCompletions successFinalizer,
      RetryPolicy retryPolicy,
      ResilienceStrategy resilienceStrategy,
      ErrorSanitizer errorSanitizer,
      PollerScheduler pollerScheduler,
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      Clock clock,
      Instance<PreExecutionArgResolver> argResolver,
      RatchetOptions options) {
    this(
        poolRegistry,
        timeoutHandler,
        executorProvider,
        jobStore,
        resourcePermitService,
        postExecutionHandler,
        nodeIdProvider,
        executionObserver,
        preExecutionValidator,
        payloadInvoker,
        jobTransaction,
        successFinalizer,
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        pollerScheduler,
        jobLoggerFactory,
        resultPersistenceStrategy,
        authorizationPolicy,
        payloadSerializer,
        afterCommitRegistrar,
        jobStateFlusher,
        clock,
        argResolver,
        null,
        options);
  }

  public DefaultJobExecutorService(
      PreExecutionArgResolver argResolver,
      PoolRegistry poolRegistry,
      JobTimeoutHandler timeoutHandler,
      ExecutorProvider executorProvider,
      JobStore jobStore,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler postExecutionHandler,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver executionObserver,
      PreExecutionValidator preExecutionValidator,
      JobPayloadInvoker payloadInvoker,
      JobTransaction jobTransaction,
      AttemptCompletions successFinalizer,
      RetryPolicy retryPolicy,
      ResilienceStrategy resilienceStrategy,
      ErrorSanitizer errorSanitizer,
      PollerScheduler pollerScheduler,
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      Clock clock,
      RatchetOptions options) {
    this(
        ExecutionTiming.system(clock),
        argResolver,
        poolRegistry,
        timeoutHandler,
        executorProvider,
        jobStore,
        resourcePermitService,
        postExecutionHandler,
        nodeIdProvider,
        executionObserver,
        preExecutionValidator,
        payloadInvoker,
        jobTransaction,
        successFinalizer,
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        pollerScheduler,
        jobLoggerFactory,
        resultPersistenceStrategy,
        authorizationPolicy,
        payloadSerializer,
        afterCommitRegistrar,
        jobStateFlusher,
        options);
  }

  DefaultJobExecutorService(
      ExecutionTiming timing,
      PreExecutionArgResolver argResolver,
      PoolRegistry poolRegistry,
      JobTimeoutHandler timeoutHandler,
      ExecutorProvider executorProvider,
      JobStore jobStore,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler postExecutionHandler,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver executionObserver,
      PreExecutionValidator preExecutionValidator,
      JobPayloadInvoker payloadInvoker,
      JobTransaction jobTransaction,
      AttemptCompletions successFinalizer,
      RetryPolicy retryPolicy,
      ResilienceStrategy resilienceStrategy,
      ErrorSanitizer errorSanitizer,
      PollerScheduler pollerScheduler,
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      RatchetOptions options) {
    this.poolRegistry = poolRegistry;
    this.timeoutHandler = timeoutHandler;
    this.releaseParallelism =
        options == null
            ? RatchetConfigKeys.WORKER_RELEASE_THREADS.defaultValue()
            : options.execution().releaseThreads();
    this.holdReleases =
        new HeldKeyReleases(
            releaseParallelism,
            jobStore,
            () -> executorProvider.getReleaseExecutor(),
            timing.ticker());
    this.permitReleases =
        new PermitReleases(
            releaseParallelism,
            resourcePermitService,
            () -> executorProvider.getReleaseExecutor(),
            () -> executorProvider.getScheduledExecutor(),
            timing.ticker());
    this.executorProvider = executorProvider;
    this.jobStore = jobStore;
    this.resourcePermitService = resourcePermitService;
    this.postExecutionHandler = postExecutionHandler;
    this.nodeIdProvider = nodeIdProvider;
    this.executionObserver = executionObserver;
    this.preExecutionValidator = preExecutionValidator;
    this.payloadInvoker = payloadInvoker;
    this.jobTransaction = jobTransaction;
    this.successFinalizer = successFinalizer;
    this.retryPolicy = retryPolicy;
    this.resilienceStrategy = resilienceStrategy;
    this.errorSanitizer = errorSanitizer;
    this.pollerScheduler = pollerScheduler;
    this.jobLoggerFactory = jobLoggerFactory;
    this.resultPersistenceStrategy = resultPersistenceStrategy;
    this.authorizationPolicy = authorizationPolicy;
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.jobStateFlusher = jobStateFlusher;
    this.payloadSerializer = payloadSerializer;
    this.timing = timing;
    this.options = options;
    this.argResolver = argResolver;
  }

  AttemptWrites attemptWrites() {
    AttemptWrites current = writes;
    if (current != null) return current;
    synchronized (writeBinding) {
      if (writes == null && timeoutHandler != null) {
        timeoutHandler.bindAttemptWrites(
            releaseParallelism,
            jobStore,
            executorProvider,
            timing.ticker(),
            shared -> writes = shared);
      }
      if (writes == null) {
        writes =
            AttemptWrites.forNode(releaseParallelism, jobStore, executorProvider, timing.ticker());
      }
      return writes;
    }
  }

  public void startGuardedOutcomeRecovery() {
    attemptWrites().startGuardedRecovery(this);
  }

  public void stopGuardedOutcomeRecovery() {
    AttemptWrites current = writes;
    if (current != null) current.stopGuardedRecovery(this);
  }

  public void recoverGuardedOutcome() {
    AttemptWrites current = writes;
    if (current != null) current.recoverGuardedOutcome();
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
    Instant executionStartTime = timing.clock().instant();
    JobExecutionType jobType = job.getJobType();
    AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef = new AtomicReference<>();
    ThreadPoolManager pool = poolRegistry.pool(poolName);
    Runnable release = permitRelease(jobType, pool, handlesRef);
    try {
      Attempt attempt =
          timeoutHandler.newAttempt(
              job.getId(),
              job.getTimeoutSec(),
              executionStartTime,
              job.getAttempts(),
              Objects.requireNonNull(
                  job.getClaimSeq(), "job " + job.getId() + " has no claim sequence"),
              job.getPickedBy());
      Callable<Void> callable =
          createPermitAwareRunner(
              jobType,
              poolName,
              handlesRef,
              task -> {
                task.init(job);
                bindAttempt(task, attempt);
              });
      return execute(job.getId(), attempt, executionStartTime, callable, handlesRef, pool, release);
    } catch (RuntimeException | Error failure) {
      release.run();
      throw failure;
    }
  }

  @Override
  public ExecutionResult execute(JobClaimDto claim, String poolName) {
    Instant executionStartTime = timing.clock().instant();
    JobExecutionType jobType = claim.jobType();
    AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef = new AtomicReference<>();
    ThreadPoolManager pool = poolRegistry.pool(poolName);
    Runnable release = permitRelease(jobType, pool, handlesRef);
    try {
      Attempt attempt =
          timeoutHandler.newAttempt(
              claim.id(),
              claim.timeoutSec(),
              executionStartTime,
              claim.attempts(),
              claim.claimSeq(),
              claim.pickedBy());
      Callable<Void> callable =
          createPermitAwareRunner(
              jobType,
              poolName,
              handlesRef,
              task -> {
                task.initFromClaim(claim);
                bindAttempt(task, attempt);
              });
      return execute(claim.id(), attempt, executionStartTime, callable, handlesRef, pool, release);
    } catch (RuntimeException | Error failure) {
      release.run();
      throw failure;
    }
  }

  private void bindAttempt(JobTask task, @Nullable Attempt attempt) {
    if (attempt != null) {
      attempt.bindFinalizationAdmission(finalizationAdmission);
      if (jobStore != null && jobStore.capability(ClaimExecutionAuditStore.class).isPresent()) {
        attempt.enableClaimAudit();
      }
    }
    task.attach(attempt);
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
      submitToExecutor(task, pool);
      if (task.isDone()) {
        cancelTimeoutHandles(handlesRef);
      }
      return ExecutionResult.success(task);
    } catch (RuntimeException e) {
      // An executor is allowed to fail after handing the task to a runner. Once execution has
      // begun, keep ownership here instead of rebuffering another execution of the same claim.
      if (!task.cancelBeforeStart()) {
        log.warnf(e, "Executor reported failure after starting job %s", jobId);
        return ExecutionResult.success(task);
      }
      cancelTimeoutHandles(handlesRef);
      return ExecutionResult.rejected(
          e instanceof RejectedExecutionException rejected
              ? rejected
              : new RejectedExecutionException("Could not schedule execution", e));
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
    long deadlineNanos = timing.nanoTime() + timeout.toNanos();
    while (!activeFutures.isEmpty()) {
      long remainingNanos = deadlineNanos - timing.nanoTime();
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
      if (!exited && timing.nanoTime() >= deadlineNanos) {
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

    long deadlineNanos = timing.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (!activeFutures.isEmpty() && timing.nanoTime() < deadlineNanos) {
      long remainingNanos = deadlineNanos - timing.nanoTime();
      if (remainingNanos <= 0) {
        break;
      }
      try {
        boolean exited =
            activeFutures.iterator().next().awaitRunnerExit(Math.min(remainingNanos, 10_000_000L));
        if (!exited && timing.nanoTime() >= deadlineNanos) {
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

  private Callable<Void> createPermitAwareRunner(
      JobExecutionType jobType,
      String poolName,
      AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef,
      Consumer<JobTask> initializer) {
    JobTask task = createTask();
    initializer.accept(task);

    return () -> {
      try {
        return task.call();
      } finally {
        cancelTimeoutHandles(handlesRef);
      }
    };
  }

  private JobTask createTask() {
    JobTask task =
        new JobTask(
            jobStore,
            resourcePermitService,
            postExecutionHandler,
            nodeIdProvider,
            executionObserver,
            preExecutionValidator,
            payloadInvoker,
            jobTransaction,
            successFinalizer,
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            jobLoggerFactory,
            resultPersistenceStrategy,
            authorizationPolicy,
            payloadSerializer,
            afterCommitRegistrar,
            jobStateFlusher,
            timeoutHandler,
            holdReleases,
            permitReleases,
            attemptWrites(),
            timing.clock(),
            argResolver,
            options);
    task.setRetrySleeper(timing.sleeper());
    task.configureConnectionPoolWarning(connectionPoolSize, poolRegistry);
    return task;
  }

  private JobTimeoutHandler.TimeoutHandles scheduleWatchdog(
      UUID jobId, Attempt attempt, Future<?> fut, Instant executionStartTime) {
    try {
      return timeoutHandler.scheduleTimeoutMonitoring(
          attempt,
          fut,
          executorProvider.getScheduledExecutor(),
          executionStartTime,
          attemptWrites());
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
      executor.execute(task);
      if (task.isCancelled()) {
        throw new RejectedExecutionException("Job execution was canceled during submission");
      }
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

    private final AtomicBoolean runnerStarted = new AtomicBoolean(false);
    private final CountDownLatch runnerExited = new CountDownLatch(1);
    private final Runnable release;
    private final AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef;
    private final @Nullable Attempt attempt;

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
      if (runnerStarted.get()) {
        return false;
      }
      cancel(false);
      return true;
    }

    @Override
    protected void done() {
      cancelTimeoutHandles(handlesRef);
      if (!runnerStarted.get()) {
        markRunnerExited();
      }
    }

    private boolean awaitRunnerExit(long timeoutNanos) throws InterruptedException {
      return timing.waitForExit().await(runnerExited, timeoutNanos);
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
