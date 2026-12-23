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

import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Future;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.JobTransaction;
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
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobStore;

/**
 * Owns per-executor release queues and prepares a fresh worker for each claim. The watchdog and
 * worker must use the same node-bound writes, including during shutdown.
 */
@Dependent
public final class AttemptRunner {
  private static final Logger log = Logger.getLogger(AttemptRunner.class);
  private final ConnectionPoolSize connectionPoolSize;
  private final PoolRegistry poolRegistry;
  private final JobTimeoutHandler timeoutHandler;
  final HeldKeyReleases holdReleases;
  final PermitReleases permitReleases;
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
  final ExecutionTiming timing;
  private final PreExecutionArgResolver argResolver;

  @Inject
  public AttemptRunner(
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
        ExecutionTiming.system(clock),
        argResolver != null && argResolver.isResolvable() ? argResolver.get() : null,
        connectionPoolSize != null && connectionPoolSize.isResolvable()
            ? connectionPoolSize.get()
            : null,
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
        jobLoggerFactory,
        resultPersistenceStrategy,
        authorizationPolicy,
        payloadSerializer,
        afterCommitRegistrar,
        jobStateFlusher,
        options);
  }

  public AttemptRunner(
      PreExecutionArgResolver argResolver,
      ConnectionPoolSize connectionPoolSize,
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
        connectionPoolSize,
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
        jobLoggerFactory,
        resultPersistenceStrategy,
        authorizationPolicy,
        payloadSerializer,
        afterCommitRegistrar,
        jobStateFlusher,
        options);
  }

  AttemptRunner(
      ExecutionTiming timing,
      PreExecutionArgResolver argResolver,
      ConnectionPoolSize connectionPoolSize,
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
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      RatchetOptions options) {
    this.connectionPoolSize = connectionPoolSize;
    this.poolRegistry = poolRegistry;
    this.timeoutHandler = timeoutHandler;
    this.options = Objects.requireNonNull(options, "options");
    this.releaseParallelism = this.options.execution().releaseThreads();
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
    this.jobLoggerFactory = jobLoggerFactory;
    this.resultPersistenceStrategy = resultPersistenceStrategy;
    this.authorizationPolicy = authorizationPolicy;
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.jobStateFlusher = jobStateFlusher;
    this.payloadSerializer = payloadSerializer;
    this.timing = timing;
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

  AttemptWrites boundWrites() {
    return writes;
  }

  ThreadPoolManager pool(String name) {
    return poolRegistry.pool(name);
  }

  JobTimeoutHandler.TimeoutHandles scheduleWatchdog(
      Attempt attempt, Future<?> future, Instant start) {
    return timeoutHandler.scheduleTimeoutMonitoring(
        attempt, future, executorProvider.getScheduledExecutor(), start, attemptWrites());
  }

  void giveBackUnstarted(Attempt attempt, Runnable wakePoller) {
    var writes = attemptWrites();
    String what = "return of the unstarted claim for job " + attempt.jobId();
    if (!writes.executeTimeout(what, () -> releaseUnstarted(attempt, writes, wakePoller))) {
      log.infof(
          "This node is stopping. Shutdown reset will return the claim for job %s.",
          attempt.jobId());
    }
  }

  private void releaseUnstarted(Attempt attempt, AttemptWrites writes, Runnable wakePoller) {
    Instant scheduledTime = timing.clock().instant();
    while (!Thread.currentThread().isInterrupted()) {
      try (var permit = attempt.enterFreshFinalization()) {
        if (permit == null) {
          log.infof(
              "This node is stopping. Shutdown reset will return the claim for job %s.",
              attempt.jobId());
          return;
        }
        if (tryReleaseUnstarted(attempt, writes, wakePoller, scheduledTime)) return;
      }
      // Neither executor accepted the retry. Wait without holding up shutdown.
      try {
        timing.sleeper().sleep(AttemptWrites.FIRST_RETRY_DELAY.toMillis());
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    log.infof(
        "Interrupted while returning the claim for job %s. Shutdown reset or orphan recovery will"
            + " return the claim.",
        attempt.jobId());
  }

  /** Returns false only when the write failed and the retry was refused. */
  private boolean tryReleaseUnstarted(
      Attempt attempt, AttemptWrites writes, Runnable wakePoller, Instant scheduledTime) {
    String reason = "The executor did not start the job in time";
    var id = attempt.jobId();
    long seq = attempt.claimSeq();
    int baseline = attempt.baselineAttempts();
    boolean accepted;
    try {
      accepted =
          AttemptWrites.errorsAsExceptions(
              () -> jobStore.releaseClaim(id, reason, scheduledTime, baseline, seq));
    } catch (RuntimeException failure) {
      // The start check itself revoked this attempt, so revocation does not stop these retries.
      log.debugf(failure, "Could not return the claim for job %s", id);
      return writes.handOffClaim(
          id,
          seq,
          reason,
          scheduledTime,
          baseline,
          () -> false,
          wakePoller,
          attempt::releaseHeldKey,
          () -> {},
          attempt);
    }
    if (accepted) wakePoller.run();
    else attempt.releaseHeldKey();
    return true;
  }

  record Prepared(@Nullable Attempt attempt, JobTask worker) {}

  Prepared prepare(JobEntity job, Instant start, FinalizationAdmission admission) {
    Attempt attempt =
        timeoutHandler.newAttempt(
            job.getId(),
            job.getTimeoutSec(),
            start,
            job.getAttempts(),
            Objects.requireNonNull(
                job.getClaimSeq(), "job " + job.getId() + " has no claim sequence"),
            job.getPickedBy());
    JobTask task = createTask();
    task.init(job);
    return attach(task, attempt, admission);
  }

  Prepared prepare(JobClaimDto claim, Instant start, FinalizationAdmission admission) {
    Attempt attempt =
        timeoutHandler.newAttempt(
            claim.id(),
            claim.timeoutSec(),
            start,
            claim.attempts(),
            claim.claimSeq(),
            claim.pickedBy());
    JobTask task = createTask();
    task.initFromClaim(claim);
    return attach(task, attempt, admission);
  }

  private Prepared attach(
      JobTask task, @Nullable Attempt attempt, FinalizationAdmission finalizationAdmission) {
    if (attempt != null) {
      attempt.bindFinalizationAdmission(finalizationAdmission);
      if (jobStore != null && jobStore.capability(ClaimExecutionAuditStore.class).isPresent()) {
        attempt.enableClaimAudit();
      }
    }
    task.attach(attempt);
    return new Prepared(attempt, task);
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
}
