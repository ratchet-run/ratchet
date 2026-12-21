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

import jakarta.transaction.TransactionSynchronizationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.event.AbstractJobSchedulerEvent;
import run.ratchet.api.event.JobExecutionTimedOutEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobSignalTimedOutEvent;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.SignalTimeoutException;
import run.ratchet.ri.cdi.DefaultRetryPolicy;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.ri.core.internal.PostExecutionHandler.TerminalTimeoutTransition;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.SignalStore;

/**
 * Enforces job execution timeouts with three tiers: a soft warning at a configurable percentage
 * (default 80%), an optional cooperative cancellation request at timeout minus grace, and a hard
 * cancel at 100%.
 */
public class JobTimeoutHandler {

  static final int DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE = 500;
  private static final String SIGNAL_TIMEOUT_LEASE_NAME = "signalTimeoutScan";
  private final Duration signalTimeoutLeaseTtl;
  private static final Logger log = Logger.getLogger(JobTimeoutHandler.class);
  private final JobCrudStore jobCrudStore;
  private final JobRetryStore jobRetryStore;
  private final AttemptTimeout.Services runningTimeout;
  private final JobBatchStatusStore jobBatchStatusStore;
  private final PostExecutionHandler lifecycleFacade;
  private final InternalEventPublisher eventPublisher;
  private final SignalStore signalStore;
  private final MetricsCollector metricsCollector;
  private final int softTimeoutPercent;
  private final Attempts attempts;
  private final Clock clock;
  private final int signalTimeoutBatchSize;
  private final RepeatedRowFailures signalFailures = new RepeatedRowFailures();
  // Without a position, a page of unreadable jobs would hide every expired wait behind it.
  private volatile SignalPass signalPass;
  private final long cancellationGraceSeconds;
  private final AfterCommitRegistrar afterCommitRegistrar;
  private final SingletonLeaseService singletonLeaseService;
  private final boolean durableEventsEnabled;
  // Runs onFailure after a terminal timeout commits: on the hard-timeout watchdog's thread, or on
  // the thread running the signal-timeout scan.
  private final LifecycleCallbackInvoker callbackInvoker;

  private record SignalPass(Instant cutoff, ExpiredSignalWait after) {}

  protected JobTimeoutHandler() {
    this.durableEventsEnabled = false;
    this.jobCrudStore = null;
    this.jobRetryStore = null;
    this.runningTimeout = null;
    this.jobBatchStatusStore = null;
    this.lifecycleFacade = null;
    this.eventPublisher = null;
    this.signalStore = null;
    this.metricsCollector = null;
    this.softTimeoutPercent = 0;
    this.attempts = new Attempts(0);
    this.clock = null;
    this.signalTimeoutBatchSize = 0;
    this.cancellationGraceSeconds = 0L;
    this.afterCommitRegistrar = null;
    this.singletonLeaseService = null;
    this.callbackInvoker = null;
    this.signalTimeoutLeaseTtl = null;
  }

  public JobTimeoutHandler(
      JobCrudStore jobCrudStore,
      JobRetryStore jobRetryStore,
      JobBatchStatusStore jobBatchStatusStore,
      PostExecutionHandler lifecycleFacade,
      int softTimeoutPercent,
      long defaultTimeoutSeconds,
      Clock clock,
      InternalEventPublisher eventPublisher,
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize) {
    this(
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        softTimeoutPercent,
        defaultTimeoutSeconds,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        null,
        null,
        null);
  }

  public JobTimeoutHandler(
      JobCrudStore jobCrudStore,
      JobRetryStore jobRetryStore,
      JobBatchStatusStore jobBatchStatusStore,
      PostExecutionHandler lifecycleFacade,
      int softTimeoutPercent,
      long defaultTimeoutSeconds,
      Clock clock,
      InternalEventPublisher eventPublisher,
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      TransactionSynchronizationRegistry txRegistry,
      SingletonLeaseService singletonLeaseService,
      ErrorSanitizer errorSanitizer) {
    this(
        new JakartaAfterCommitRegistrar(txRegistry),
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        softTimeoutPercent,
        defaultTimeoutSeconds,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        0L,
        singletonLeaseService,
        errorSanitizer,
        null,
        120);
  }

  public JobTimeoutHandler(
      AfterCommitRegistrar afterCommitRegistrar,
      JobCrudStore jobCrudStore,
      JobRetryStore jobRetryStore,
      JobBatchStatusStore jobBatchStatusStore,
      PostExecutionHandler lifecycleFacade,
      int softTimeoutPercent,
      long defaultTimeoutSeconds,
      Clock clock,
      InternalEventPublisher eventPublisher,
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      long cancellationGraceSeconds,
      SingletonLeaseService singletonLeaseService,
      ErrorSanitizer errorSanitizer,
      LifecycleCallbackInvoker callbackInvoker,
      long signalTimeoutLeaseTtlSeconds) {
    this(
        afterCommitRegistrar,
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        softTimeoutPercent,
        defaultTimeoutSeconds,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        cancellationGraceSeconds,
        singletonLeaseService,
        errorSanitizer,
        callbackInvoker,
        signalTimeoutLeaseTtlSeconds,
        false);
  }

  public JobTimeoutHandler(
      AfterCommitRegistrar afterCommitRegistrar,
      JobCrudStore jobCrudStore,
      JobRetryStore jobRetryStore,
      JobBatchStatusStore jobBatchStatusStore,
      PostExecutionHandler lifecycleFacade,
      int softTimeoutPercent,
      long defaultTimeoutSeconds,
      Clock clock,
      InternalEventPublisher eventPublisher,
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      long cancellationGraceSeconds,
      SingletonLeaseService singletonLeaseService,
      ErrorSanitizer errorSanitizer,
      LifecycleCallbackInvoker callbackInvoker,
      long signalTimeoutLeaseTtlSeconds,
      boolean durableEventsEnabled) {
    this(
        afterCommitRegistrar,
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        softTimeoutPercent,
        defaultTimeoutSeconds,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        cancellationGraceSeconds,
        singletonLeaseService,
        errorSanitizer,
        callbackInvoker,
        signalTimeoutLeaseTtlSeconds,
        durableEventsEnabled,
        new DefaultRetryPolicy(),
        new DoNotRetryPolicy()::shouldNotRetry);
  }

  public JobTimeoutHandler(
      AfterCommitRegistrar afterCommitRegistrar,
      JobCrudStore jobCrudStore,
      JobRetryStore jobRetryStore,
      JobBatchStatusStore jobBatchStatusStore,
      PostExecutionHandler lifecycleFacade,
      int softTimeoutPercent,
      long defaultTimeoutSeconds,
      Clock clock,
      InternalEventPublisher eventPublisher,
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      long cancellationGraceSeconds,
      SingletonLeaseService singletonLeaseService,
      ErrorSanitizer errorSanitizer,
      LifecycleCallbackInvoker callbackInvoker,
      long signalTimeoutLeaseTtlSeconds,
      boolean durableEventsEnabled,
      RetryPolicy retryPolicy,
      Predicate<Throwable> shouldNotRetry) {
    this.runningTimeout =
        new AttemptTimeout.Services(
            jobCrudStore,
            jobRetryStore,
            lifecycleFacade,
            retryPolicy,
            shouldNotRetry,
            clock,
            errorSanitizer);
    this.durableEventsEnabled = durableEventsEnabled;
    this.jobCrudStore = jobCrudStore;
    this.jobRetryStore = jobRetryStore;
    this.jobBatchStatusStore = jobBatchStatusStore;
    this.lifecycleFacade = lifecycleFacade;
    this.softTimeoutPercent = softTimeoutPercent;
    this.attempts = new Attempts(defaultTimeoutSeconds);
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.eventPublisher = eventPublisher;
    this.signalStore = signalStore;
    this.metricsCollector = metricsCollector;
    this.signalTimeoutBatchSize = Math.max(1, signalTimeoutBatchSize);
    this.cancellationGraceSeconds = Math.max(0L, cancellationGraceSeconds);
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.singletonLeaseService = singletonLeaseService;
    this.callbackInvoker = callbackInvoker;
    this.signalTimeoutLeaseTtl = Duration.ofSeconds(signalTimeoutLeaseTtlSeconds);
  }

  /** Connects the executor to this node's writer through the managed timeout-handler proxy. */
  public void bindAttemptWrites(
      int parallelism,
      JobRetryStore store,
      ExecutorProvider executors,
      LongSupplier ticker,
      Consumer<AttemptWrites> bind) {
    bind.accept(attempts.bindWrites(parallelism, store, executors, ticker));
  }

  public boolean requestUserCancel(UUID jobId) {
    return attempts.requestUserCancel(jobId);
  }

  /** Returns local attempts that started before the cutoff and have no user cancel yet. */
  public List<Attempt> localAttemptsStartedBefore(Instant cutoff) {
    return attempts.localAttemptsStartedBefore(cutoff);
  }

  public Attempt newAttempt(
      UUID jobId,
      int jobTimeoutSec,
      Instant executionStartTime,
      int baselineAttempts,
      long claimSeq,
      @Nullable String nodeId) {
    return attempts.open(
        jobId, jobTimeoutSec, executionStartTime, baselineAttempts, claimSeq, nodeId);
  }

  public TimeoutHandles scheduleTimeoutMonitoring(
      Attempt attempt,
      Future<?> future,
      ScheduledExecutorService scheduler,
      Instant executionStartTime) {
    return scheduleTimeoutMonitoring(attempt, future, scheduler, executionStartTime, null);
  }

  public TimeoutHandles scheduleTimeoutMonitoring(
      Attempt attempt,
      Future<?> future,
      ScheduledExecutorService scheduler,
      Instant executionStartTime,
      AttemptWrites writes) {
    UUID jobId = attempt.jobId();
    long timeoutSec = attempt.timeoutSeconds();
    AtomicBoolean softTimeoutSent = new AtomicBoolean(false);
    ScheduledFuture<?> soft =
        scheduler.schedule(
            () ->
                handleSoftTimeoutById(
                    jobId, future, softTimeoutSent, executionStartTime, timeoutSec),
            (timeoutSec * softTimeoutPercent) / 100,
            TimeUnit.SECONDS);
    ScheduledFuture<?> cancellationRequest = null;
    try {
      if (cancellationGraceSeconds > 0 && cancellationGraceSeconds < timeoutSec) {
        cancellationRequest =
            scheduler.schedule(
                () -> {
                  if (!future.isDone()) {
                    attempt.requestCancellation();
                    log.infof(
                        "Job %s requested to stop: %ds before its %ds timeout",
                        jobId, cancellationGraceSeconds, timeoutSec);
                  }
                },
                timeoutSec - cancellationGraceSeconds,
                TimeUnit.SECONDS);
      }
      ScheduledFuture<?> hard =
          scheduler.schedule(
              () -> handleHardTimeoutById(attempt, future, writes), timeoutSec, TimeUnit.SECONDS);
      attempts.track(attempt);
      return new TimeoutHandles(
          soft, cancellationRequest, hard, attempt, () -> attempts.untrack(attempt));
    } catch (RuntimeException | Error failure) {
      soft.cancel(false);
      if (cancellationRequest != null) cancellationRequest.cancel(false);
      throw failure;
    }
  }

  void processCooperativeTimeout(Attempt attempt) {
    Duration elapsed = Duration.between(attempt.executionStartTime(), effective().instant());
    log.warnf(
        "Job %s stopped cooperatively after a cancellation request; handling as a timeout",
        attempt.jobId());
    // A deferred retry runs after the worker's context and cancel handling have ended.
    JobContext context = JobContext.currentOrNull();
    attempt
        .outcome()
        .timeout(attempt)
        .settle(
            runningTimeout,
            this,
            elapsed,
            context != null && context.jobId().equals(attempt.jobId()));
  }

  /**
   * Scans for WAITING jobs whose signal timeout has elapsed and fails them. Should be called
   * periodically (e.g., from the poller tick). No-op if no {@code SignalStore} was wired at
   * construction time.
   *
   * <p>The scan runs under a cluster-wide singleton lease, the same coordination the orphan, batch,
   * and dead-letter recoveries use. Every node ticks the poller, so without the lease two nodes
   * scanning the same window both fail and re-increment the same WAITING job, which can also write
   * back a stale lower attempt count. When no {@code LockStore} is present the lease degrades to
   * single-node semantics (always granted), so a core-only store still scans.
   */
  public void scanSignalTimeouts() {
    if (signalStore == null) {
      return;
    }
    if (singletonLeaseService == null) {
      scanSignalTimeoutsWithLease();
      return;
    }
    // Most polls have no expired signal waits. Avoid writing the shared lease row in that case.
    // This is only a probe: re-read the batch under the lease before processing any jobs.
    if (signalStore.findTimedOutSignalJobs(effective().instant(), 1, null).isEmpty()) {
      signalPass = null;
      return;
    }
    Optional<SingletonLease> lease =
        singletonLeaseService.tryAcquire(SIGNAL_TIMEOUT_LEASE_NAME, signalTimeoutLeaseTtl);
    if (lease.isEmpty()) {
      log.debug("Signal timeout scan skipped - singleton lease held by another node");
      return;
    }
    try (SingletonLease ignored = lease.get()) {
      scanSignalTimeoutsWithLease();
    }
  }

  private void scanSignalTimeoutsWithLease() {
    Instant now = effective().instant();
    SignalPass pass = signalPass;
    // Later deadlines wait for the next pass. Otherwise a steady stream of expired waits
    // could keep us from starting over and retrying the jobs we left behind.
    Instant cutoff = pass == null ? now : pass.cutoff();
    var page =
        signalStore.findTimedOutSignalJobs(
            cutoff, signalTimeoutBatchSize, pass == null ? null : pass.after());
    for (ExpiredSignalWait wait : page) {
      try {
        processSignalTimeout(wait, now);
      } catch (Exception e) {
        // Each failed call to the key service can be slow, so make only one per poll. The next
        // poll continues behind this job, so jobs that need no key still time out.
        if (keyServiceUnavailable(e)) {
          signalPass = new SignalPass(cutoff, wait);
          throw e;
        }
        UUID id = wait.jobId();
        String message =
            """
            Job %s waits for a signal and its timeout has passed, but the timeout could not be \
            processed. The job stays WAITING and is tried again. Other jobs still time out.\
            """;
        switch (signalFailures.report(id, e.getClass())) {
          case FIRST -> log.errorf(e, message, id);
          case REPEATED -> log.debugf(e, message, id);
          case LIMIT_REACHED ->
              log.errorf(
                  """
                  The signal timeouts of more than %d jobs could not be processed. The others are \
                  not listed.\
                  """,
                  RepeatedRowFailures.LIMIT);
          case UNLISTED -> {}
        }
      }
    }
    signalPass =
        page.size() == signalTimeoutBatchSize
            ? new SignalPass(cutoff, page.get(page.size() - 1))
            : null;
  }

  private static boolean keyServiceUnavailable(Throwable failure) {
    var seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof KeyProviderUnavailableException) {
        return true;
      }
    }
    return false;
  }

  /** Applies timeout routing without an attempt baseline; each RUNNING re-read counts a failure. */
  void processHardTimeout(
      UUID jobId, long timeoutSec, long expectedClaimSeq, @Nullable String nodeId) {
    processHardTimeout(jobId, timeoutSec, Duration.ofSeconds(timeoutSec), expectedClaimSeq, nodeId);
  }

  void processHardTimeout(
      UUID jobId,
      long timeoutSec,
      Duration elapsedTime,
      long expectedClaimSeq,
      @Nullable String nodeId) {
    new AttemptTimeout(jobId, timeoutSec, expectedClaimSeq, nodeId)
        .settle(runningTimeout, this, elapsedTime, false);
  }

  /**
   * Runs a timeout transition and, when it failed the job terminally, invokes the job's {@code
   * onFailure} callback on this thread once {@link PostExecutionHandler#handleTimeoutTransition}
   * returns {@code true}, which happens only after the terminal transition has committed. Under CDI
   * the call goes through the transactional proxy, which commits its {@code REQUIRES_NEW}
   * transaction before returning; with no managed transaction around it, the store commits {@code
   * commitCompletion} itself. This thread has no outer transaction to defer to. Only the path that
   * won the terminal compare-and-swap in {@code commitCompletion} gets a transition back, so the
   * callback runs at most once per terminal transition. A retried or already-finalised job gets
   * none. A cooperative stop reuses the worker's bound context; the other paths bind a context for
   * the callback.
   */
  boolean runTimeoutTransition(
      Throwable timeoutEx,
      boolean cancelChainOnFailure,
      boolean workerContextBound,
      Function<Consumer<JobEntity>, Optional<TerminalTimeoutTransition>> transition) {
    AtomicReference<JobEntity> terminalJob = new AtomicReference<>();
    boolean committed =
        lifecycleFacade.handleTimeoutTransition(
            timeoutEx,
            cancelChainOnFailure,
            () -> {
              Optional<TerminalTimeoutTransition> outcome = transition.apply(terminalJob::set);
              outcome.ifPresent(terminal -> terminalJob.set(terminal.callbackJob()));
              return outcome;
            });
    JobEntity job = terminalJob.get();
    if (committed && job != null) {
      invokeTerminalTimeoutCallback(job, timeoutEx, workerContextBound);
    }
    return committed;
  }

  void invokeTerminalTimeoutCallback(
      JobEntity job, Throwable timeoutEx, boolean workerContextBound) {
    if (callbackInvoker == null) return;
    job.setStatus(JobStatus.FAILED);
    if (workerContextBound) {
      callbackInvoker.invokeOnFailure(job, timeoutEx);
    } else {
      callbackInvoker.invokeOnFailureInJobContext(job, timeoutEx);
    }
  }

  static TimeoutException hardTimeoutException(long timeoutSec) {
    return new TimeoutException("Hard timeout exceeded (" + timeoutSec + "s)");
  }

  void processSignalTimeout(ExpiredSignalWait wait, Instant now) {
    String message = "Signal timeout exceeded for key: " + wait.signalKey();
    SignalTimeoutException timeoutEx = new SignalTimeoutException(message);

    try {
      runTimeoutTransition(
          timeoutEx,
          true,
          false,
          prepared ->
              applySignalTimeoutTransition(
                  wait,
                  now,
                  message,
                  jobCrudStore
                      .findById(wait.jobId())
                      .map(job -> new SignalTimeoutRead(job, job))
                      .orElse(null)));
    } catch (RuntimeException failure) {
      if (!AttemptCompletions.cannotDecode(failure)) throw failure;
      // The first transaction is marked for rollback, so read again in a new one.
      // A retry is immediate because metadata carries no backoff policy.
      if (runTimeoutTransition(
          timeoutEx,
          true,
          false,
          prepared ->
              applySignalTimeoutTransition(
                  wait,
                  now,
                  message,
                  jobCrudStore
                      .findMetadataById(wait.jobId())
                      .map(job -> new SignalTimeoutRead(job, null))
                      .orElse(null)))) {
        log.warnf(
            failure,
            "Job %s timed out with unreadable data. Its onFailure callback, if any, cannot run",
            wait.jobId());
      }
    }
  }

  private enum RetryParentLock {
    LOCKED,
    CLOSED,
    CONTENDED
  }

  private RetryParentLock lockRetryParent(JobMetadata job) {
    if (job.getJobType() != JobExecutionType.BATCH_CHILD || job.getDependsOn() == null) {
      return RetryParentLock.LOCKED;
    }
    // A same-status CAS holds the parent's queue lock in the completion transaction, before
    // changing the child. Re-read after a miss to handle pause/resume races.
    UUID parentId = job.getDependsOn();
    for (int attempt = 0; attempt < 3; attempt++) {
      JobStatus status = jobCrudStore.getJobStatus(parentId);
      if (status != JobStatus.PENDING && status != JobStatus.PAUSED) {
        return RetryParentLock.CLOSED;
      }
      if (jobBatchStatusStore.compareAndSwapStatus(parentId, status, status, null)) {
        return RetryParentLock.LOCKED;
      }
    }
    return RetryParentLock.CONTENDED;
  }

  boolean batchAllowsRetry(JobMetadata job) {
    BatchRetryGuard.ParentState parentState = BatchRetryGuard.check(jobCrudStore, job);
    if (parentState.closed()) {
      log.infof(
          "Job %s not retried: batch %s is closed (parent %s)",
          job.getId(), job.getDependsOn(), parentState.description());
      return false;
    }
    return true;
  }

  private record SignalTimeoutRead(JobMetadata job, @Nullable JobEntity full) {}

  private Optional<TerminalTimeoutTransition> applySignalTimeoutTransition(
      ExpiredSignalWait wait, Instant now, String message, @Nullable SignalTimeoutRead loaded) {
    UUID jobId = wait.jobId();
    int waitingVersion = wait.version();
    if (loaded == null) {
      log.infof("Job %s no longer exists when signal timeout scanner ran", jobId);
      return Optional.empty();
    }
    JobMetadata job = loaded.job();
    JobEntity full = loaded.full();
    if (job.getStatus() != JobStatus.WAITING
        || !Objects.equals(waitingVersion, job.getVersion())
        || !Objects.equals(wait.timeout(), job.getSignalTimeout())
        || job.getSignalTimeout() == null
        || job.getSignalTimeout().isAfter(now)) {
      return Optional.empty();
    }
    // Leave the deadline expired so a later scan handles it after all children are saved.
    if (ChainScheduler.isLocked(job.getScheduledTime())) {
      return Optional.empty();
    }
    int expectedAttempts = job.getAttempts();
    int newAttempts = expectedAttempts + 1;
    boolean retryAllowed = newAttempts <= job.getMaxRetries() && batchAllowsRetry(job);
    if (retryAllowed) {
      RetryParentLock parentLock = lockRetryParent(job);
      if (parentLock == RetryParentLock.CONTENDED) {
        log.debugf(
            "Job %s signal timeout could not lock batch parent %s after 3 attempts; deferring"
                + " retry",
            jobId, job.getDependsOn());
        return Optional.empty();
      }
      retryAllowed = parentLock == RetryParentLock.LOCKED;
    }
    if (retryAllowed) {
      long backoffMs =
          full != null && full.getBackoffPolicy() != null
              ? BackoffPolicyHandler.computeDelay(
                  full.getBackoffPolicy(), full.getBackoffParamMs(), newAttempts)
              : 0L;
      Instant retryTime = now.plusMillis(backoffMs);
      boolean rescheduled =
          jobRetryStore.retryWaitingAfterSignalTimeout(
              jobId, message, retryTime, expectedAttempts, waitingVersion);
      if (rescheduled) {
        if (full != null) {
          full.setAttempts(newAttempts);
          full.setLastError(message);
          full.setScheduledTime(retryTime);
          full.setStatus(JobStatus.PENDING);
        }
        publishRetryingEvent(job, message, newAttempts, retryTime, now);
        log.warnf(
            "Job %s signal timed out but has retries remaining (%s/%s) — rescheduled for %s",
            jobId, newAttempts, job.getMaxRetries(), retryTime);
        return Optional.empty();
      }
      log.infof(
          "Job %s signal timed out but was already finalized by a competing path — no DLQ"
              + " escalation",
          jobId);
      return Optional.empty();
    }

    JobEntity failed = PostExecutionHandler.completionSnapshot(job, JobStatus.FAILED);
    failed.setVersion(waitingVersion);
    failed.setAttempts(newAttempts);
    failed.setLastError(message);
    TerminalTimeoutTransition outcome =
        terminalSignalTimeoutTransition(job, full, message, newAttempts, now);
    boolean marked =
        lifecycleFacade.completeTimeoutFailure(
            failed,
            JobStatus.WAITING,
            true,
            new SignalTimeoutException(message),
            outcome.eventsBeforeDlq());
    if (!marked) {
      log.infof("Job %s already left WAITING when signal timeout scanner ran", jobId);
      return Optional.empty();
    }

    log.infof("Job %s FAILED due to signal timeout (key=%s)", jobId, job.getSignalKey());
    if (full != null) {
      full.setAttempts(newAttempts);
      full.setLastError(message);
      full.setStatus(JobStatus.FAILED);
    }
    if (metricsCollector != null) {
      metricsCollector.signalTimedOut(job.getId(), job.getPublicJobType(), job.getSignalKey());
    }
    return Optional.of(outcome);
  }

  private Clock effective() {
    if (clock == null) {
      throw new IllegalStateException("JobTimeoutHandler clock was not initialized");
    }
    return clock;
  }

  private TerminalTimeoutTransition terminalSignalTimeoutTransition(
      JobMetadata job,
      @Nullable JobEntity full,
      String errorMessage,
      int retryAttempt,
      Instant timestamp) {
    if (eventPublisher == null && !durableEventsEnabled) {
      return new TerminalTimeoutTransition(job, full, List.of());
    }
    List<AbstractJobSchedulerEvent> events = new ArrayList<>();
    if (eventPublisher != null) {
      Duration configuredTimeout =
          job.getCreatedAt() != null && job.getSignalTimeout() != null
              ? Duration.between(job.getCreatedAt(), job.getSignalTimeout())
              : null;
      JobSignalTimedOutEvent event =
          new JobSignalTimedOutEvent(
              job.getId(),
              job.getBusinessKey(),
              job.getRecurringMasterId(),
              job.getPublicJobType(),
              job.getPriority(),
              job.getPickedBy(),
              timestamp,
              job.getSignalKey(),
              configuredTimeout);
      events.add(event);
    }
    JobFailedEvent failedEvent =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            errorMessage,
            retryAttempt);
    events.add(failedEvent);
    return new TerminalTimeoutTransition(job, full, events);
  }

  void publishHardTimeoutRetryEvents(
      JobEntity job,
      String errorMessage,
      int retryAttempt,
      Instant retryTime,
      long timeoutSec,
      Duration elapsedTime) {
    if (eventPublisher == null) {
      return;
    }
    Instant timestamp = effective().instant();
    JobExecutionTimedOutEvent timedOutEvent =
        executionTimedOutEvent(job, timestamp, timeoutSec, elapsedTime, retryAttempt);
    JobRetryingEvent retryingEvent =
        new JobRetryingEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            errorMessage,
            retryAttempt,
            retryTime);
    publishAfterCommit(
        () -> {
          eventPublisher.publish(timedOutEvent);
          eventPublisher.publish(retryingEvent);
        });
  }

  TerminalTimeoutTransition terminalHardTimeoutTransition(
      JobEntity job, String errorMessage, int retryAttempt, long timeoutSec, Duration elapsedTime) {
    if (eventPublisher == null && !durableEventsEnabled) {
      return new TerminalTimeoutTransition(job, job, List.of());
    }
    Instant timestamp = effective().instant();
    List<AbstractJobSchedulerEvent> events = new ArrayList<>();
    if (eventPublisher != null)
      events.add(executionTimedOutEvent(job, timestamp, timeoutSec, elapsedTime, retryAttempt));
    JobFailedEvent failedEvent =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            errorMessage,
            retryAttempt);
    events.add(failedEvent);
    return new TerminalTimeoutTransition(job, job, events);
  }

  private JobExecutionTimedOutEvent executionTimedOutEvent(
      JobEntity job, Instant timestamp, long timeoutSec, Duration elapsedTime, int retryAttempt) {
    return new JobExecutionTimedOutEvent(
        job.getId(),
        job.getBusinessKey(),
        job.getRecurringMasterId(),
        job.getPublicJobType(),
        job.getPriority(),
        job.getPickedBy(),
        timestamp,
        Duration.ofSeconds(timeoutSec),
        elapsedTime,
        retryAttempt);
  }

  private void publishRetryingEvent(
      JobMetadata job,
      String errorMessage,
      int retryAttempt,
      Instant retryTime,
      Instant timestamp) {
    if (eventPublisher == null) {
      return;
    }
    JobRetryingEvent event =
        new JobRetryingEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            errorMessage,
            retryAttempt,
            retryTime);
    publishAfterCommit(() -> eventPublisher.publish(event));
  }

  private void publishAfterCommit(Runnable action) {
    AfterCommitActions.runOrWarn(afterCommitRegistrar, "timeout events", action);
  }

  private String formatDuration(Duration duration) {
    long hours = duration.toHours();
    long minutes = duration.toMinutesPart();
    long seconds = duration.toSecondsPart();

    if (hours > 0) {
      return String.format("%dh %dm %ds", hours, minutes, seconds);
    } else if (minutes > 0) {
      return String.format("%dm %ds", minutes, seconds);
    } else {
      return String.format("%ds", seconds);
    }
  }

  private void handleSoftTimeoutById(
      UUID jobId,
      Future<?> future,
      AtomicBoolean softTimeoutSent,
      Instant executionStartTime,
      long timeoutSec) {
    if (!future.isDone() && softTimeoutSent.compareAndSet(false, true)) {
      Duration elapsed = Duration.between(executionStartTime, effective().instant());
      log.warnf(
          "Job %s approaching timeout - %d%% threshold reached. Elapsed: %s, Timeout: %ds",
          jobId, softTimeoutPercent, formatDuration(elapsed), timeoutSec);
    }
  }

  private void handleHardTimeoutById(Attempt attempt, Future<?> future, AttemptWrites writes) {
    attempt.hardDeadlineReached(future, attempts, writes, runningTimeout, this);
  }

  Duration reportHardTimeout(Attempt attempt) {
    Duration elapsed = Duration.between(attempt.executionStartTime(), effective().instant());
    log.errorf(
        "Job %s exceeded timeout of %ds. Cancelling execution. Elapsed: %s",
        attempt.jobId(), attempt.timeoutSeconds(), formatDuration(elapsed));
    return elapsed;
  }

  /**
   * Reports whether the hard-timeout watchdog has claimed this job's timeout retry/finalize. When
   * the interrupted worker sees {@code true} it must skip its own attempt increment and let the
   * watchdog own the transition — otherwise one timeout consumes two attempts. A genuine,
   * non-watchdog interrupt is absent from the set and still counts as a normal failed attempt.
   */
  boolean isWatchdogCancelled(UUID jobId) {
    return attempts.isWatchdogCancelled(jobId);
  }

  /**
   * Cancellable handle bundle for the soft, cancellation-request, and hard timeout tasks scheduled
   * against a job execution. Callers must invoke {@link #cancel()} on job completion so the tasks
   * do not linger in the scheduler queue until their original fire time. A handed-back timeout
   * keeps its hard task so the watchdog can finish the failed cooperative transition. {@code
   * untrack} stops user-cancel tracking for the attempt.
   */
  public record TimeoutHandles(
      @Nullable ScheduledFuture<?> soft,
      @Nullable ScheduledFuture<?> cancellationRequest,
      ScheduledFuture<?> hard,
      @Nullable Attempt attempt,
      Runnable untrack) {
    public void cancel() {
      untrack.run();
      if (soft != null) {
        soft.cancel(false);
      }
      if (cancellationRequest != null) {
        cancellationRequest.cancel(false);
      }
      if (hard != null && (attempt == null || !attempt.isTimeoutHandedBack())) {
        hard.cancel(false);
      }
    }
  }
}
