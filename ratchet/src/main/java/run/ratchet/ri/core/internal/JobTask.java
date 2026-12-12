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

import jakarta.inject.Inject;
import java.io.Serializable;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.KeyRule;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SignalDecision;
import run.ratchet.api.TransactionalUnit;
import run.ratchet.api.event.JobStartedEvent;
import run.ratchet.api.exception.CircuitBreakerOpenException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.SignalOutcomeHydrationException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.api.internal.ContinuationBindings;
import run.ratchet.api.internal.JobCheckpoints;
import run.ratchet.api.internal.JobContinuation;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.TransactionalCompletion;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalDelivery;
import run.ratchet.ri.core.internal.AttemptRelease.ReleaseOutcome;
import run.ratchet.ri.core.internal.AttemptSuccess.TransactionState;
import run.ratchet.ri.core.internal.FinalizationAdmission.FinalizationClosed;
import run.ratchet.ri.core.internal.JobPayloadInvoker.ResilienceTarget;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.CircuitBreakerExceptionFilter;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.JobLogger;
import run.ratchet.spi.JobLoggerContext;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.ResilienceStrategy;
import run.ratchet.spi.ResultPersistenceStrategy;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

/**
 * Runs a single job via reflection, handling retries, lifecycle events, and post-execution workflow
 * dispatch. Each instance is single-use and discarded after completion.
 */
public class JobTask implements Callable<Void> {

  private ConnectionPoolSize connectionPoolSize;
  private PoolRegistry connectionPools;

  void configureConnectionPoolWarning(ConnectionPoolSize size, PoolRegistry pools) {
    this.connectionPoolSize = size;
    this.connectionPools = pools;
  }

  private static final Logger log = Logger.getLogger(JobTask.class);

  /**
   * Backoff before a job released for being written by a newer Ratchet is eligible again. Long
   * enough that a laggard node does not hot-loop re-claiming an envelope it cannot read, short
   * enough that an upgraded peer drains it promptly during a rolling upgrade.
   */
  private static final Duration UPGRADE_PENDING_BACKOFF = Duration.ofSeconds(30);

  /** Delay before a batch child whose parent check failed can be claimed again. */
  private static final Duration BATCH_CHECK_RETRY_BACKOFF = Duration.ofSeconds(30);

  private final int maxContinuations;
  private @Nullable JobContinuation continuation;
  private final JobStore jobStore;
  private final ResourcePermitService resourcePermitService;
  private final PostExecutionHandler lifecycleFacade;
  private final NodeIdentityProvider nodeIdProvider;
  private final ExecutionObserver observabilityFacade;
  private final PreExecutionValidator validationFacade;
  private final PreExecutionArgResolver argResolver;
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
  private final JobTimeoutHandler timeoutHandler;
  private final HeldKeyReleases holdReleases;
  private final PermitReleases permitReleases;
  private final AttemptWrites writes;
  private final Clock clock;
  private final LifecycleCallbackInvoker callbackInvoker;
  private @Nullable Attempt attempt;
  private @Nullable JobCheckpointWriter checkpointWriter;
  private boolean stateFlushed;
  private volatile boolean workerInterrupted;
  // The body threw an interruption with its flag already clear, as Thread.sleep does. call()
  // restores it like workerInterrupted, but it does not skip the final state flush, so the failure
  // path still saves the last committed checkpoint.
  private volatile boolean bodyThrewInterrupt;
  private @Nullable JobProgressWriter progressWriter;
  private JobEntity job;
  private RetrySleeper retrySleeper = Thread::sleep;
  private RetrySleeper counterRetrySleeper = Thread::sleep;
  private RetrySleeper terminalRetrySleeper = Thread::sleep;
  private volatile long terminalRetryBaseDelayMs = 1_000;
  private volatile long terminalRetryMaxDelayMs = 30_000;
  private JobClaimDto claim;
  private volatile int claimAttempts;
  private Long loadedClaimSeq;
  // After a hand-off, the drainer and the hard-timeout watchdog can both finish the execution, so
  // its terminal change and save run under this lock. A cancel the watchdog finds may upgrade a
  // discarded execution to CANCELED.
  private final ReentrantLock executionFinishLock = new ReentrantLock();
  private volatile JobExecutionEntity currentExecution;
  private @Nullable ClaimExecutionAuditStore claimAuditStore;
  private volatile boolean auditStartUnacknowledged;
  private TracingCollector.ExecutionScope currentScope =
      TracingCollector.NoOpExecutionScope.INSTANCE;
  // volatile: this instance is single-use today (allocated fresh per submission
  // in DefaultJobExecutorService.createTask()), but the field outlives no thread
  // hop only by that invariant. Marking it volatile makes the flag correct under
  // any future task reuse and clears SpotBugs AT_STALE_THREAD_WRITE_OF_PRIMITIVE
  // at zero behavioral cost.
  private volatile boolean permitAcquired;
  // Direct callers can run a task without attaching a monitored claim.
  private AttemptOutcome unmonitoredOutcome;
  private Instant executionStart;

  protected JobTask() {
    this.maxContinuations = 1000;
    this.jobStore = null;
    this.resourcePermitService = null;
    this.lifecycleFacade = null;
    this.nodeIdProvider = null;
    this.observabilityFacade = null;
    this.validationFacade = null;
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
    this.timeoutHandler = null;
    this.holdReleases = null;
    this.permitReleases = null;
    this.writes = null;
    this.clock = null;
    this.callbackInvoker = null;
    this.argResolver = null;
  }

  @Inject
  public JobTask(
      JobStore jobStore,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler lifecycleFacade,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver observabilityFacade,
      PreExecutionValidator validationFacade,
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
      JobTimeoutHandler timeoutHandler,
      HeldKeyReleases holdReleases,
      PermitReleases permitReleases,
      AttemptWrites writes,
      Clock clock,
      PreExecutionArgResolver argResolver,
      RatchetOptions options) {
    this.maxContinuations = options.execution().maxContinuations();
    this.argResolver = argResolver;
    this.jobStore = jobStore;
    this.resourcePermitService = resourcePermitService;
    this.lifecycleFacade = lifecycleFacade;
    this.nodeIdProvider = nodeIdProvider;
    this.observabilityFacade = observabilityFacade;
    this.validationFacade = validationFacade;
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
    this.timeoutHandler = timeoutHandler;
    this.holdReleases = holdReleases;
    this.permitReleases = permitReleases;
    this.writes = writes;
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.callbackInvoker =
        new LifecycleCallbackInvoker(
            validationFacade,
            payloadInvoker,
            payloadSerializer,
            observabilityFacade,
            clock,
            errorSanitizer);
  }

  /**
   * Runs orchestration outside a transaction. Annotated job bodies and their success completion use
   * the JobTransaction carrier; ordinary jobs use separate short transactions for store updates.
   */
  @Override
  public Void call() {
    if (attempt != null) attempt.workerStarted();
    try (var entry = enterFreshFinalization()) {
      return entry == null ? null : runAttempt();
    } finally {
      if (attempt != null)
        attempt.workerEnded(() -> runFreshFinalization(this::finishCancelLeftToWorker));
    }
  }

  @SuppressWarnings("java:S1181")
  private Void runAttempt() {
    UUID jobId = getJobId();

    JobEntity jobEntity;
    try {
      jobEntity = getJob();
    } catch (Exception e) {
      // Defensive: bind() hasn't run yet, but MDC.remove() of unset keys is a safe no-op.
      UnsupportedEnvelopeVersionException upgradePending = findUpgradePending(e);
      if (isPoison(e)) {
        // Row hydration decrypted a protected surface and the decrypt failed (tampered ciphertext,
        // wrong/retired key, or an uninstalled algorithm). This is non-retryable per the DLQ
        // contract, so dead-letter the claimed RUNNING job rather than silently returning and
        // leaving it to stall until lease recovery.
        admission().undecryptableClaim(jobId, e);
      } else if (upgradePending != null) {
        // The row carries an envelope version this node cannot read yet — written by a newer
        // Ratchet during a rolling upgrade. It is valid data, not poison, so release the claim back
        // to the pending pool with backoff (preserving the attempt count) so an already-upgraded
        // peer can drain it, rather than dead-lettering valid work or stalling until lease
        // recovery.
        requeueForUpgrade(jobId, upgradePending);
      } else {
        log.errorf(e, "Job %s failed to load entity from database - aborting execution", jobId);
      }
      releaseHoldIfAttemptEnded(jobId, claim != null ? claim.businessKey() : null);
      JobMdcContext.clear();
      // This early exit precedes the execution cleanup finally that normally restores it.
      if (workerInterrupted) Thread.currentThread().interrupt();
      return null;
    }

    ResilienceTarget target = payloadInvoker.resilienceTarget(jobEntity.getPayload());
    boolean transactional = target.transactional();
    String nodeId = KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdProvider.getNodeId());
    if (claim != null
        && admission().skipStaleClaim(claim, jobEntity, nodeId, transactional, loadedClaimSeq)) {
      JobMdcContext.clear();
      return null;
    }
    try {
      BatchRetryGuard.ParentState parentState = BatchRetryGuard.check(jobStore, jobEntity);
      if (parentState.closed()) {
        admission().closedBatch(jobId, jobEntity, parentState);
        releaseHoldIfAttemptEnded(jobId, jobEntity.getBusinessKey());
        JobMdcContext.clear();
        return null;
      }
    } catch (RuntimeException e) {
      // The runner cancels its watchdog on return, and orphan recovery ignores live nodes.
      // Release through the fenced retry path, which keeps children of paused batches paused.
      log.errorf(
          e,
          "Job %s not started: could not check or cancel it for batch %s",
          jobId,
          jobEntity.getDependsOn());
      try {
        claimRelease(
                jobId,
                sanitizeError(e),
                effective().instant().plus(BATCH_CHECK_RETRY_BACKOFF),
                claimAttempts,
                expectedClaimSeq())
            .beforeBody();
      } catch (RuntimeException releaseFailure) {
        log.errorf(
            releaseFailure, "Job %s could not release claim after batch check failed", jobId);
      }
      releaseHoldIfAttemptEnded(jobId, jobEntity.getBusinessKey());
      JobMdcContext.clear();
      // This early exit precedes the execution cleanup finally that normally restores it.
      if (workerInterrupted) Thread.currentThread().interrupt();
      return null;
    }
    JobLogger logger =
        jobLoggerFactory.create(
            new JobLoggerContext(
                jobId,
                jobEntity.getPublicJobType(),
                jobEntity.getPriority(),
                nodeId,
                jobEntity.getCallerPrincipal(),
                jobEntity.getParams()));
    JobType jobType = jobEntity.getPublicJobType();
    Serializable deserializedSignalPayload;
    try {
      deserializedSignalPayload = deserializeSignalPayload(jobEntity, jobId);
    } catch (RuntimeException e) {
      UnsupportedEnvelopeVersionException upgradePending = findUpgradePending(e);
      if (upgradePending != null) {
        requeueForUpgrade(jobId, upgradePending);
      } else {
        handleFailureSafely(e);
      }
      releaseHoldIfAttemptEnded(jobId, jobEntity.getBusinessKey());
      JobMdcContext.clear();
      // This early exit precedes the execution cleanup finally that normally restores it.
      if (workerInterrupted) Thread.currentThread().interrupt();
      return null;
    }

    if (attempt != null && attempt.token().isPresent()) {
      if (!transactional)
        checkpointWriter =
            new JobCheckpointWriter(
                jobId,
                attempt,
                jobStore.capability(JobStateStore.class).orElse(null),
                afterCommitRegistrar,
                payloadSerializer,
                jobStateFlusher,
                jobEntity.getJobType() == JobExecutionType.BATCH_CHILD
                    ? jobStore
                        .capability(PartitionStore.class)
                        .<CheckpointSeedSource>map(
                            store ->
                                childId ->
                                    store
                                        .findPartitionByChild(childId)
                                        .map(
                                            row ->
                                                row.getCheckpoint() == null
                                                    ? null
                                                    : PayloadEncryptor.decryptJsonColumn(
                                                        row.getCheckpoint(),
                                                        EncryptionTarget.partitionCheckpoint(
                                                            row.getSetId(),
                                                            row.getPartitionIndex()))))
                        .orElse(null)
                    : null,
                jobTransaction != null
                    ? new UnitCarrier(
                        jobTransaction,
                        jobStore.capability(TransactionalCompletionStore.class).orElse(null),
                        () -> TransactionalPoolWarning.check(connectionPoolSize, connectionPools))
                    : null);
      jobStore
          .capability(JobStateStore.class)
          .ifPresent(
              store ->
                  progressWriter =
                      new JobProgressWriter(
                          jobId, attempt, store, payloadSerializer, jobStateFlusher, clock));
      attempt.attachStateFlush(this::flushWritersQuietly);
    }
    JobMdcContext.bindJobContext(
        jobId,
        logger,
        jobEntity.getParams(),
        nodeId,
        jobEntity.getCallerPrincipal(),
        jobType != null ? jobType.name() : null,
        deserializedSignalPayload,
        attempt != null ? attempt.deadline() : null,
        attempt != null ? attempt::isCancellationRequested : () -> false,
        attempt != null ? attempt.cancellationIdentity() : null,
        attempt != null ? attempt.token().orElse(null) : null,
        attempt != null ? () -> attempt.isCurrent(jobStore) : () -> false,
        transactional ? TRANSACTIONAL_CHECKPOINTS : checkpointWriter,
        progressWriter);

    // The JobContext/MDC bound above must be cleared on every exit. Open the clearing try right
    // after the bind so a throw from the startup observability calls (metrics, execution recording)
    // cannot leak this job's identity onto the pooled worker thread. The inner try owns
    // execution-failure handling; this outer try only guarantees the bound context is cleared.
    Throwable workerFailure = null;
    try (var use =
        jobEntity.getResourceName() == null
            ? null
            : resourcePermitService.trackPermitUse(
                jobEntity.getResourceName(), jobId, expectedClaimSeq())) {
      continuation = ContinuationBindings.continuationOf(JobContext.current());
      if (continuation != null) {
        continuation.supported(jobStore.capability(JobStateStore.class).isPresent());
        continuation.transactional(transactional);
      }
      if (jobEntity.getCallerPrincipal() != null) {
        log.debugf("Job %s created by user (present)", jobId);
      } else {
        log.debugf("Job %s created by system (no user context)", jobId);
      }

      Object jobResult;
      permitAcquired = false;
      String resilienceServiceName = target.serviceName();
      try {
        // Gates that defer or stop the job record no execution row, start event, metric or span.
        JobStatus startStatus = jobStore.getJobStatus(jobId);
        if (cancellation().stopBeforeStart(jobId, startStatus)) return null;

        if (!resilienceStrategy.isServiceAvailable(resilienceServiceName)) {
          log.infof(
              "Job %s skipped - circuit breaker OPEN for service: %s",
              jobId, resilienceServiceName);
          rescheduleForCircuitBreaker(jobEntity, resilienceServiceName);
          return null;
        }

        if (!tryAcquireResourcePermit()) {
          return null;
        }

        Long claimSeq = expectedClaimSeq();
        claimAuditStore =
            attempt != null && claimSeq != null && claimSeq > 0
                ? jobStore.capability(ClaimExecutionAuditStore.class).orElse(null)
                : null;
        if (claimAuditStore == null) observabilityFacade.recordJobStart(jobEntity);

        int attemptNumber = jobEntity.getAttempts() + 1;
        try {
          if (claimAuditStore == null) {
            currentExecution = observabilityFacade.startExecution(jobId, attemptNumber, nodeId);
          } else {
            attempt.enableClaimAudit();
            try (var permit = attempt.enterFreshFinalization()) {
              if (permit == null) return null;
              if (!beginClaimExecution(jobId, attemptNumber, nodeId, claimSeq)) return null;
            }
            if (attempt.isRevoked()) return null;
            observabilityFacade.recordJobStart(jobEntity);
          }
        } catch (Throwable executionRecordError) {
          // The execution-history write is durable state, not a metric. When it fails before the
          // payload runs, fail the job through normal failure handling so it reaches a terminal
          // state (or a policy-driven retry) instead of stranding in RUNNING until orphan recovery.
          log.errorf(
              executionRecordError,
              "Job %s execution-history start write failed; failing the job",
              jobId);
          handleFailureSafely(executionRecordError);
          return null;
        }

        Instant start = effective().instant();
        executionStart = start;
        observabilityFacade.publishEvent(
            new JobStartedEvent(
                jobEntity.getId(),
                jobEntity.getBusinessKey(),
                jobEntity.getRecurringMasterId(),
                jobEntity.getPublicJobType(),
                jobEntity.getPriority(),
                jobEntity.getPickedBy(),
                start));

        if (log.isDebugEnabled()) {
          log.debugv(
              "Job {0} starting execution [type={1}, priority={2}, attempt={3}/{4},"
                  + " payload={5}.{6}]",
              jobId,
              jobEntity.getJobType(),
              jobEntity.getPriority(),
              jobEntity.getAttempts() + 1,
              jobEntity.getMaxRetries() + 1,
              jobEntity.getPayload().target(),
              jobEntity.getPayload().method());
        }

        currentScope = observabilityFacade.startExecutionScope(jobEntity);
        if (transactional && jobStore.capability(TransactionalCompletionStore.class).isEmpty()) {
          UnsupportedOperationException failure =
              new UnsupportedOperationException(
                  "@TransactionalJob requires a store advertising TransactionalCompletionStore");
          runFreshFinalization(
              () ->
                  failures()
                      .handleNonRetryableFailure(
                          failure, job.getAttempts(), sanitizeError(failure)));
          return null;
        }

        // Authorization check before breaker scope — denial must not trip the circuit breaker
        if (authorizationPolicy != null) {
          authorizationPolicy.checkExecute(jobEntity.getId(), jobEntity.getCallerPrincipal());
        }
        // Validate before breaker scope — config errors must not trip the circuit breaker
        try {
          JobPayloadInputValidator.requireBoundTaskArguments(jobEntity.getPayload());
        } catch (IllegalStateException unbound) {
          runFreshFinalization(() -> admission().unboundPayload(jobEntity, unbound));
          return null;
        }
        validationFacade.validateSecurity(jobEntity.getPayload());

        // Last-moment argument resolution (late binding), after the security gate cleared the
        // dispatch target and before the resilience scope so resolver failures don't trip the
        // breaker. The target identity stays pinned; only arguments can change.
        JobPayload dispatchPayload = resolveArguments(jobEntity.getPayload(), jobEntity.getId());
        dispatchPayload = payloadInvoker.materializeArguments(dispatchPayload, payloadSerializer);

        JobPayload invocationPayload = dispatchPayload;
        if (transactional) {
          executeTransactional(start, invocationPayload, target);
          return null;
        }
        try (var strategyPermit = enterFreshFinalization()) {
          if (strategyPermit == null) return null;
          CircuitBreakerExceptionFilter filter = target.exceptionFilter();
          if (attempt != null && attempt.usesBodyAdmission()) {
            filter =
                filter.merge(
                    new CircuitBreakerExceptionFilter(
                        List.of(), List.of(FinalizationClosed.class), null));
          }
          jobResult =
              resilienceStrategy.execute(
                  target.serviceName(),
                  filter,
                  () -> {
                    try (var bodyPermit = requireFreshFinalization()) {
                      return runPayload(invocationPayload);
                    }
                  });
        }

        runFreshFinalization(
            () -> {
              flushStateQuietly();
              successes().bodyReturned(start, jobResult, continuation);
            });
      } catch (FinalizationClosed stopped) {
        return null;
      } catch (CircuitBreakerOpenException e) {
        runFreshFinalization(
            () -> {
              log.infof(
                  "Job %s rescheduled - circuit breaker OPEN for service: %s",
                  jobId, resilienceServiceName);
              flushStateQuietly();
              rescheduleForCircuitBreaker(jobEntity, resilienceServiceName, e);
            });
      } catch (Throwable t) {
        runFreshFinalization(() -> handleFailureSafely(t));
      } finally {
        try {
          if (permitAcquired) releaseResourcePermit();
          runFreshFinalization(() -> releaseHoldIfAttemptEnded(jobId, job.getBusinessKey()));
        } finally {
          log.debugf("Job %s execution complete - cleaning up context", jobId);
          currentScope.close();
        }
      }
    } catch (RuntimeException | Error failure) {
      workerFailure = failure;
      throw failure;
    } finally {
      try {
        closeStateWritersAndClearContext(workerFailure);
      } finally {
        if (workerInterrupted || bodyThrewInterrupt) Thread.currentThread().interrupt();
      }
    }
    return null;
  }

  void runFreshFinalization(Runnable operation) {
    try (var permit = enterFreshFinalization()) {
      if (permit != null) operation.run();
    }
  }

  private @Nullable FinalizationAdmission.Permit enterFreshFinalization() {
    return attempt == null ? FinalizationAdmission.UNRESTRICTED : attempt.enterFreshFinalization();
  }

  private FinalizationAdmission.Permit requireFreshFinalization() {
    var permit = enterFreshFinalization();
    if (permit == null) throw new FinalizationClosed();
    return permit;
  }

  private boolean beginClaimExecution(UUID jobId, int attemptNumber, String nodeId, long claimSeq) {
    UUID executionId = UuidV7Factory.create();
    Instant startedAt = effective().instant();
    BiFunction<String, String, FailedExecution> timeoutFailure =
        (errorClass, error) ->
            new FailedExecution(
                executionId,
                jobId,
                attemptNumber,
                nodeId,
                startedAt,
                effective().instant(),
                errorClass,
                error,
                true);
    if (!attempt.reserveTimeoutHistory(
        new Attempt.TimeoutHistory(
            timeoutFailure,
            this::acknowledgeFailedExecution,
            (errorClass, error) ->
                finishClaimTimeout(timeoutFailure.apply(errorClass, error), claimSeq)))) {
      return false;
    }
    JobExecutionEntity execution = JobExecutionEntity.start(jobId, attemptNumber, nodeId);
    execution.setId(executionId);
    execution.setStartedAt(startedAt);
    boolean recorded;
    try {
      recorded =
          retryTransientStoreOperation(
              () ->
                  claimAuditStore.beginClaimExecution(
                      executionId, jobId, claimSeq, nodeId, attemptNumber, startedAt));
    } catch (RuntimeException | Error failure) {
      // The start may have committed with no reply. Failure handling may update only that row.
      auditStartUnacknowledged = true;
      currentExecution = execution;
      throw failure;
    }
    if (recorded) {
      currentExecution = execution;
      return true;
    }
    boolean canceled;
    try {
      canceled =
          retryTransientStoreOperation(() -> jobStore.wasCanceledUnderClaim(jobId, claimSeq));
    } catch (RuntimeException unavailable) {
      // A rejected start may belong to another worker of this claim. Resolve only cancellation.
      if (writes != null && AttemptCompletions.isTransientStoreFailure(unavailable)) {
        writes.deferGuardedOutcome(
            "fenced start cancellation for job " + jobId,
            () ->
                retryClaimHistory(
                    attempt,
                    jobId,
                    () -> {
                      if (!jobStore.wasCanceledUnderClaim(jobId, claimSeq)) return false;
                      try {
                        finishClaimCancellation(execution, effective().instant());
                      } finally {
                        attempt.finishCancelFoundByTimeout();
                      }
                      return true;
                    }));
      } else {
        log.warnf(unavailable, "Job %s fenced start cancellation left to recovery", jobId);
      }
      return false;
    }
    if (canceled) {
      auditStartUnacknowledged = true;
      currentExecution = execution;
      handleCanceledDuringExecution(startedAt);
    }
    return false;
  }

  private void finishClaimTimeout(FailedExecution failure, long claimSeq) {
    finishClaimFailure(
        failure, "timed-out", () -> claimAuditStore.finishFailedExecution(failure, claimSeq));
  }

  private void finishClaimFailure(FailedExecution failure, String reason, BooleanSupplier finish) {
    try {
      if (finish.getAsBoolean()) {
        acknowledgeFailedExecution(failure);
      }
    } catch (RuntimeException storeFailure) {
      if (writes != null && AttemptCompletions.isTransientStoreFailure(storeFailure)) {
        log.warnf(storeFailure, "Job %s %s execution will be retried", failure.jobId(), reason);
        writes.deferGuardedOutcome(
            reason + " execution history for job " + failure.jobId(),
            () -> retryClaimHistory(attempt, failure.jobId(), finish));
      } else {
        log.warnf(storeFailure, "Job %s %s execution left to recovery", failure.jobId(), reason);
      }
    }
  }

  private void closeStateWritersAndClearContext(@Nullable Throwable workerFailure) {
    Throwable failure = workerFailure;
    if (checkpointWriter != null) {
      failure = runCleanup(failure, checkpointWriter::close);
    }
    if (progressWriter != null) {
      failure = runCleanup(failure, progressWriter::close);
    }
    failure = runCleanup(failure, JobMdcContext::clear);
    if (workerFailure == null) {
      if (failure instanceof RuntimeException runtimeFailure) throw runtimeFailure;
      if (failure instanceof Error error) throw error;
    }
  }

  private static @Nullable Throwable runCleanup(@Nullable Throwable primary, Runnable cleanup) {
    try {
      cleanup.run();
    } catch (RuntimeException | Error failure) {
      if (primary == null) return failure;
      if (primary != failure) primary.addSuppressed(failure);
    }
    return primary;
  }

  private void flushStateQuietly() {
    if (stateFlushed
        || attempt == null
        || attempt.isSuperseded()
        || workerInterrupted
        || Thread.currentThread().isInterrupted()) return;
    stateFlushed = true;
    flushWritersQuietly();
  }

  private void flushWritersQuietly() {
    try {
      if (checkpointWriter != null) checkpointWriter.flush();
    } catch (Throwable failure) {
      log.warnf(failure, "Final checkpoint flush failed for job %s", getJobId());
    }
    try {
      if (progressWriter != null) progressWriter.flush();
    } catch (Throwable failure) {
      log.warnf(failure, "Final progress flush failed for job %s", getJobId());
    }
  }

  private AttemptOutcome workerOutcome() {
    if (attempt != null) return attempt.outcome();
    synchronized (this) {
      if (unmonitoredOutcome == null) unmonitoredOutcome = new AttemptOutcome();
      return unmonitoredOutcome;
    }
  }

  public void attach(@Nullable Attempt attempt) {
    this.attempt = attempt;
    if (attempt != null) {
      attempt.attachCancelFinish(
          () -> runFreshFinalization(this::recordCancelFoundByTimeout),
          () -> runFreshFinalization(this::releaseClaimHold));
    }
  }

  public void init(JobEntity job) {
    this.job = job;
    this.claim = null;
    this.claimAttempts = job.getAttempts();
  }

  public void initFromClaim(JobClaimDto claim) {
    this.claim = claim;
    this.claimAttempts = claim.attempts();
    this.job = null;
  }

  private JobEntity getJob() {
    if (job == null && claim != null) {
      job =
          jobStore
              .findById(claim.id())
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "Job " + claim.id() + " not found - may have been deleted"));
    }
    if (job != null && claim != null) {
      loadedClaimSeq = job.getClaimSeq();
      job.setClaimSeq(claim.claimSeq());
    }
    return job;
  }

  Long expectedClaimSeq() {
    return claim != null ? claim.claimSeq() : job.getClaimSeq();
  }

  /** Records that this attempt no longer owns its claim, so isCurrentAttempt answers false. */
  void markAttemptSuperseded() {
    if (attempt != null) {
      attempt.markSuperseded();
    }
  }

  void warnRejectedOwnerWrite() {
    markAttemptSuperseded();
    log.warnf(
        "Rejected owner write for job %s, stale claimSeq %s, node %s",
        getJobId(),
        expectedClaimSeq(),
        KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdProvider.getNodeId()));
  }

  private UUID getJobId() {
    return job != null ? job.getId() : claim.id();
  }

  /**
   * Detects payload-decryption poison anywhere in a throwable's cause chain. These are the
   * exceptions {@link run.ratchet.ri.core.DoNotRetryPolicy} treats as non-retryable: the ciphertext
   * cannot be recovered by re-running, so the job must be dead-lettered rather than retried or left
   * stalled. A non-poison load failure (a missing row, a transient store error) falls through to
   * the caller's normal abort, which leaves the claim for lease/orphan recovery.
   */
  private static boolean isPoison(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof PayloadDecryptionException || c instanceof KeyNotFoundException) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the {@link UnsupportedEnvelopeVersionException} in a throwable's cause chain, or {@code
   * null}. A future-version envelope is valid data this node cannot read yet (a newer Ratchet wrote
   * it mid-rollout), distinct from poison: it must be requeued for an upgraded peer, not
   * dead-lettered.
   */
  private static UnsupportedEnvelopeVersionException findUpgradePending(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof UnsupportedEnvelopeVersionException u) {
        return u;
      }
    }
    return null;
  }

  JobEntity poisonedJobSnapshot(UUID jobId) {
    JobEntity snapshot = new JobEntity();
    snapshot.setId(jobId);
    snapshot.setStatus(JobStatus.RUNNING);
    snapshot.setClaimSeq(expectedClaimSeq());
    if (claim == null) {
      snapshot.setPickedBy(KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdProvider.getNodeId()));
      return snapshot;
    }
    snapshot.setJobType(claim.jobType());
    snapshot.setPriority(claim.priority());
    snapshot.restorePickedBy(claim.pickedBy());
    snapshot.setBusinessKey(claim.businessKey());
    snapshot.setAttempts(Math.max(0, claim.attempts()));
    snapshot.setMaxRetries(Math.max(0, claim.maxRetries()));
    snapshot.setDependsOn(claim.dependsOn());
    return snapshot;
  }

  /**
   * Releases a claimed job whose payload was written by a newer Ratchet (an envelope version this
   * node cannot read yet) back to the pending pool with backoff, so an already-upgraded peer drains
   * it. The attempt count is preserved — this is not a failed attempt, it is a node that has not
   * caught up — and a metric plus a throttled warning surface a node stuck behind the fleet.
   */
  private void requeueForUpgrade(UUID jobId, UnsupportedEnvelopeVersionException ex) {
    observabilityFacade.recordEnvelopeVersionSkew(jobId, ex.version(), ex.maxSupportedVersion());
    log.warnf(
        "Job %s carries encryption envelope version %d but this node reads up to %d — releasing the"
            + " claim for an upgraded peer. Upgrade this node to drain these rows.",
        jobId, ex.version(), ex.maxSupportedVersion());
    Instant newScheduledTime = effective().instant().plus(UPGRADE_PENDING_BACKOFF);
    // claimAttempts comes from the claim, or from the job on the entity path (buffered-entity
    // resubmission, claim == null), so a non-zero persisted count is preserved as this method
    // documents.
    int attempts = claimAttempts;
    try {
      claimRelease(jobId, sanitizeError(ex), newScheduledTime, attempts, expectedClaimSeq())
          .beforeBody();
    } catch (Throwable t) {
      log.errorf(
          t,
          "Job %s could not be released for upgrade — will require lease/orphan recovery",
          jobId);
    }
  }

  private Serializable deserializeSignalPayload(JobEntity jobEntity, UUID jobId) {
    // Decrypt at rest before deserializing; no-op when no cipher is active or the value is
    // plaintext. Let the decryption exception types propagate unwrapped so DoNotRetryPolicy can
    // tell poison (corrupt ciphertext / forgotten key -> DLQ) from a transient key-provider outage
    // (KeyProviderUnavailableException -> retry). Wrapping them in IllegalArgumentException here
    // would force every case onto the non-retryable path and dead-letter a job a retry could have
    // recovered.
    // Encrypted payloads from before exact hydration are bound to the normalized signal key.
    String signalKey = KeyRule.SIGNAL_KEY.normalizeOptionalForLookup(jobEntity.getSignalKey());
    String rawSignalPayload =
        PayloadEncryptor.decryptValue(
            jobEntity.getSignalPayload(), EncryptionTarget.signal(signalKey));

    if (DefaultJobSchedulerService.SIGNAL_PAYLOAD_TYPE_DECISION.equals(
        jobEntity.getSignalPayloadType())) {
      Serializable innerPayload = null;
      if (rawSignalPayload != null && payloadSerializer != null) {
        try {
          Object obj = payloadSerializer.deserialize(rawSignalPayload, Object.class);
          if (obj instanceof Serializable s) {
            innerPayload = s;
          }
        } catch (Exception e) {
          log.warnf(
              "Failed to deserialize signal inner payload for job %s: %s", jobId, e.getMessage());
        }
      }
      String outcomeStr = jobEntity.getSignalOutcome();
      if (outcomeStr != null) {
        SignalDecision.Outcome outcome;
        try {
          outcome = SignalDecision.Outcome.valueOf(outcomeStr);
        } catch (IllegalArgumentException e) {
          throw new SignalOutcomeHydrationException(jobId, outcomeStr, e);
        }
        return new SignalDecision(outcome, innerPayload, jobEntity.getSignalRejectionReason());
      }
    } else if (rawSignalPayload != null && payloadSerializer != null) {
      // Deserialize to Object.class, not Serializable.class: JSON-B cannot instantiate the abstract
      // Serializable target, so the old form always threw and silently left the payload null. This
      // mirrors the SignalDecision inner-payload branch above. The payload round-trips as its
      // JSON-native shape (String / Number / Boolean / List / Map); see signalPayload(Class).
      try {
        Object obj = payloadSerializer.deserialize(rawSignalPayload, Object.class);
        if (obj instanceof Serializable s) {
          return s;
        }
      } catch (Exception e) {
        log.warnf("Failed to deserialize signal payload for job %s: %s", jobId, e.getMessage());
      }
    }
    return null;
  }

  /** Runs onFailure once the forced FAILED transition commits if failure handling itself fails. */
  void handleFailureSafely(Throwable t) {
    failures().bodyThrewSafely(t);
  }

  // Retry transient store conflicts for permit acquisition and no-charge reschedules.
  static final int TRANSIENT_STORE_TRIES = 3;
  static final int TRANSIENT_BACKOFF_MIN_MS = 20;
  static final int TRANSIENT_BACKOFF_MAX_MS = 100;

  private AcquireResult acquireResourcePermit(String resourceName, long claimSeq) {
    return retryTransientStoreOperation(
        () ->
            resourcePermitService.tryAcquire(
                resourceName,
                job.getId(),
                claimSeq,
                KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdProvider.getNodeId())));
  }

  private <T> T retryTransientStoreOperation(Supplier<T> operation) {
    // call() has no transaction: each store REQUIRED call starts a fresh transaction.
    for (int attempt = 1; ; attempt++) {
      try {
        return operation.get();
      } catch (RuntimeException failure) {
        if (!AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
        if (attempt == TRANSIENT_STORE_TRIES) {
          throw failure;
        }
        try {
          retrySleeper.sleep(
              ThreadLocalRandom.current()
                  .nextInt(TRANSIENT_BACKOFF_MIN_MS, TRANSIENT_BACKOFF_MAX_MS + 1));
        } catch (InterruptedException interrupted) {
          // Callers may still write to the store; call() restores the interrupt when it ends.
          workerInterrupted = true;
          throw failure;
        }
      }
    }
  }

  private AttemptRelease claimRelease(
      UUID jobId, String reason, Instant scheduledTime, int attempts, long claimSeq) {
    return claimRelease(
        new AttemptRelease.Request(jobId, reason, scheduledTime, attempts, claimSeq));
  }

  private AttemptRelease claimRelease(AttemptRelease.Request request) {
    return workerOutcome().release(this, attempt, jobStore, writes, request);
  }

  private ReleaseOutcome rescheduleWithoutChargingAttempt(
      UUID jobId,
      String reason,
      Instant scheduledTime,
      int attempts,
      long claimSeq,
      Runnable onRejected,
      Runnable afterAccepted,
      Runnable afterDropped) {
    return claimRelease(jobId, reason, scheduledTime, attempts, claimSeq)
        .apply(onRejected, afterAccepted, afterDropped);
  }

  Runnable releaseHeldKeyOnRejection(UUID jobId, long claimSeq, Runnable onRejected) {
    String businessKey =
        job != null ? job.getBusinessKey() : claim != null ? claim.businessKey() : null;
    return () -> {
      try {
        onRejected.run();
      } finally {
        if (businessKey != null) holdReleases.release(jobId, claimSeq);
      }
    };
  }

  void sleepForRelease(long delayMs) throws InterruptedException {
    retrySleeper.sleep(delayMs);
  }

  boolean interruptedDuringRelease() {
    recordInterrupt(Thread.interrupted());
    return workerInterrupted;
  }

  private boolean tryAcquireResourcePermit() {
    String resourceName = job.getResourceName();
    if (resourceName == null) {
      return true;
    }

    try {
      long claimSeq = expectedClaimSeq();
      AcquireResult result;
      try {
        result = acquireResourcePermit(resourceName, claimSeq);
      } catch (RuntimeException e) {
        if (!AttemptCompletions.isTransientStoreFailure(e)) throw e;
        // The store calls below run with the interrupt flag clear; call() restores it at the end.
        recordInterrupt(Thread.interrupted());
        // The failure can come after the permit insert committed. permitAcquired stays false, so
        // call() would not release it. Releasing a permit this claim does not hold is a no-op.
        releaseResourcePermit();
        // An interrupted acquire or backoff keeps the failure path; only exhausted tries
        // reschedule.
        if (workerInterrupted) {
          throw e;
        }
        int retryDelay = permitRetryDelay(resourceName);
        claimRelease(
                job.getId(),
                "Permit check failed transiently for resource: " + resourceName,
                effective().instant().plusMillis(retryDelay),
                claimAttempts,
                claimSeq)
            .beforeBody();
        log.warnf(
            e,
            "Permit check failed transiently for job %s, resource '%s'",
            job.getId(),
            resourceName);
        return false;
      }

      if (result == AcquireResult.ACQUIRED) {
        permitAcquired = true;
        log.infof("Job %s acquired permit for resource '%s'", job.getId(), resourceName);
        return true;
      }

      if (result == AcquireResult.AT_CAPACITY) {
        log.debugf("Job %s parked waiting for resource '%s'", job.getId(), resourceName);
        // The store parked the claim, which is this attempt's outcome.
        workerOutcome().recordWrite();
        return false;
      }
      // The reschedule is claim-fenced. After a real supersede the store rejects it. If the store
      // misjudged a live claim, it succeeds and the job is not left RUNNING with no worker.
      int retryDelay = permitRetryDelay(resourceName);
      if (!claimRelease(
              job.getId(),
              "Waiting for resource: " + resourceName,
              effective().instant().plusMillis(retryDelay),
              claimAttempts,
              claimSeq)
          .beforeBody()) return false;

      log.warnf(
          "Store reported job %s claim %s superseded but its reschedule succeeded",
          job.getId(), claimSeq);
      return false;
    } catch (IllegalArgumentException e) {
      log.errorf(e, "Job %s references unconfigured resource: %s", job.getId(), resourceName);
      failures().bodyThrew(e);
      return false;
    }
  }

  private int permitRetryDelay(String resourceName) {
    try {
      return resourcePermitService.getRetryDelay(resourceName);
    } catch (RuntimeException e) {
      if (!AttemptCompletions.isTransientStoreFailure(e)) throw e;
      log.warnf(
          e, "Permit retry delay lookup failed for resource '%s'; using default", resourceName);
      return ResourcePermitService.DEFAULT_RETRY_DELAY_MS;
    }
  }

  private void releaseResourcePermit() {
    String resourceName = job.getResourceName();
    if (resourceName != null) {
      try {
        boolean released =
            attempt == null
                ? permitReleases.release(resourceName, job.getId(), expectedClaimSeq())
                : permitReleases.release(resourceName, job.getId(), expectedClaimSeq(), attempt);
        if (released) {
          log.infof("Job %s released permit for resource '%s'", job.getId(), resourceName);
        }
      } catch (Exception e) {
        log.warnf(e, "Permit release error for job %s", job.getId());
      }
    }
  }

  /**
   * Reschedules a job when the circuit breaker is open, without counting it as a retry attempt. The
   * job goes back to PENDING with a delay matching the circuit breaker's typical OPEN-to-HALF_OPEN
   * transition window.
   */
  private void rescheduleForCircuitBreaker(JobEntity jobEntity, String serviceName) {
    rescheduleForCircuitBreaker(
        jobEntity,
        serviceName,
        new CircuitBreakerOpenException("Circuit breaker OPEN for service: " + serviceName));
  }

  private void rescheduleForCircuitBreaker(
      JobEntity jobEntity, String serviceName, CircuitBreakerOpenException rejection) {
    long delayMs = resilienceStrategy.getRetryDelay(serviceName).toMillis();
    Instant newScheduledTime = effective().instant().plusMillis(delayMs);

    FailedExecution trackedFailure = null;
    if (currentExecution != null) {
      String errorClass = rejection.getClass().getName();
      String error = sanitizeError(rejection);
      if (hasTrackedExecution()) {
        trackedFailure = snapshotFailedExecution(errorClass, error);
      } else {
        currentExecution.markFailed(errorClass, error);
        observabilityFacade.saveExecution(currentExecution);
      }
    }

    FailedExecution execution = trackedFailure;
    String reason = "Circuit breaker OPEN for service: " + serviceName;
    int attempts = claimAttempts;
    long claimSeq = expectedClaimSeq();
    claimRelease(
            new AttemptRelease.Request(
                jobEntity.getId(),
                reason,
                newScheduledTime,
                attempts,
                claimSeq,
                execution == null
                    ? null
                    : () ->
                        claimAuditStore.releaseClaimWithFailedExecution(
                            execution, reason, newScheduledTime, attempts, claimSeq)))
        .forOpenCircuit(execution == null ? null : () -> acknowledgeFailedExecution(execution));
  }

  boolean wasJobCanceledDuringExecution() {
    JobStatus freshStatus = jobStore.getJobStatus(job.getId());
    if (freshStatus == null) {
      log.infof("Job %s no longer exists during execution", job.getId());
      return false;
    }
    return cancellation().canceledUnderClaim(job.getId(), freshStatus);
  }

  /**
   * Cancellation ends the job CANCELED, not FAILED, so onFailure does not run. A canceled batch
   * child still counts toward the batch's failed items. The cancel path already handled the chain
   * and the batch.
   */
  void handleCanceledDuringExecution(Instant start) {
    cancellation().confirmed(start);
  }

  /** Ends this attempt's execution CANCELED and records the cancellation. */
  void recordCanceledAttempt(Instant start) {
    log.infof("Job %s was canceled during execution - result discarded", job.getId());

    Instant endTime = effective().instant();
    long executionMs = Duration.between(start, endTime).toMillis();

    executionFinishLock.lock();
    try {
      job.setExecutionStartTime(start);
      job.setExecutionEndTime(endTime);
      job.setExecutionDurationMs(executionMs);

      if (currentExecution != null) {
        if (claimAuditStore == null) {
          currentExecution.markCanceled();
          saveCanceledExecution();
        } else {
          finishClaimCancellation(currentExecution, endTime);
        }
      }
    } finally {
      executionFinishLock.unlock();
    }

    observabilityFacade.recordJobCancellation(job);
  }

  /**
   * Finishes a cancel that the hard-timeout watchdog found, for an attempt that wrote no outcome of
   * its own. An attempt that wrote its own outcome, such as a retry, was not the one canceled.
   */
  private void recordCancelFoundByTimeout() {
    if (job != null) cancellation().foundByWatchdog();
  }

  /** Releases the business-key hold of the claim this attempt runs under. */
  private void releaseClaimHold() {
    Attempt current = attempt;
    String key = claim != null ? claim.businessKey() : job != null ? job.getBusinessKey() : null;
    if (current != null) releaseHeldBusinessKey(current.jobId(), key, current.claimSeq());
  }

  /**
   * Finishes a cancel that the watchdog found while this worker ran. The interrupt is cleared for
   * the store calls, since some drivers close the connection of an interrupted thread.
   */
  private void finishCancelLeftToWorker() {
    boolean interrupted = Thread.interrupted();
    try {
      recordCancelFoundByTimeout();
    } catch (RuntimeException failure) {
      log.errorf(failure, "Job %s could not record its cancellation", attempt.jobId());
    } finally {
      try {
        releaseClaimHold();
      } finally {
        if (interrupted) Thread.currentThread().interrupt();
      }
    }
  }

  private void finishClaimCancellation(JobExecutionEntity execution, Instant endedAt) {
    var audit = claimAuditStore;
    UUID executionId = execution.getId();
    UUID jobId = execution.getJobId();
    long claimSeq = expectedClaimSeq();
    BooleanSupplier finish =
        () -> audit.finishCanceledExecution(executionId, jobId, claimSeq, endedAt);
    try {
      if (finish.getAsBoolean()) execution.markCanceled(endedAt);
    } catch (RuntimeException failure) {
      if (writes != null && AttemptCompletions.isTransientStoreFailure(failure)) {
        log.warnf(
            failure, "Job %s canceled execution could not be closed; scheduling retry", jobId);
        Attempt current = attempt;
        writes.deferGuardedOutcome(
            "canceled execution history for job " + jobId,
            () -> retryClaimHistory(current, jobId, finish));
      } else {
        log.warnf(failure, "Job %s canceled execution left to recovery", jobId);
      }
    }
  }

  private static void retryClaimHistory(
      @Nullable Attempt attempt, UUID jobId, BooleanSupplier finish) {
    try (var permit =
        attempt == null ? FinalizationAdmission.UNRESTRICTED : attempt.enterFreshFinalization()) {
      // Recovery handles unfinished history once finalization has closed.
      if (permit == null) return;
      try {
        finish.getAsBoolean();
      } catch (RuntimeException failure) {
        if (AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
        log.warnf(failure, "Job %s claim-bound execution history left to recovery", jobId);
      }
    }
  }

  private void saveCanceledExecution() {
    AttemptCancellation.saveHistory(
        job.getId(),
        () -> observabilityFacade.saveExecution(currentExecution),
        writes == null
            ? null
            : () ->
                writes.retryHistory(
                    job.getId(), currentExecution, observabilityFacade, executionFinishLock));
  }

  Instant cancelStart() {
    return executionStart != null
        ? executionStart
        : attempt != null ? attempt.executionStartTime() : effective().instant();
  }

  boolean jobWasCanceled() {
    if (Thread.currentThread().isInterrupted()) return false;
    try {
      return AttemptOutcome.classifyMiss(jobStore, job.getId(), expectedClaimSeq())
          == Miss.CANCELED;
    } catch (RuntimeException failure) {
      log.debugf(failure, "Could not read cancellation status for job %s", job.getId());
      return false;
    }
  }

  /**
   * Releases this claim's held business key once a cancel or a lost fenced write ended the attempt,
   * including on the exits before the body runs.
   */
  private void releaseHoldIfAttemptEnded(UUID jobId, @Nullable String businessKey) {
    cancellation().releaseEndedHold(jobId, businessKey);
  }

  void releaseHeldBusinessKey(UUID jobId, @Nullable String businessKey, Long claimSeq) {
    if (businessKey == null || claimSeq == null) return;
    holdReleases.release(jobId, claimSeq);
  }

  private AttemptAdmission admission() {
    return workerOutcome().admission(this, jobStore, lifecycleFacade);
  }

  int claimAttempts() {
    return claimAttempts;
  }

  void settleTrackedTerminal(
      BooleanSupplier write, Runnable accepted, Consumer<TerminalDelivery> rejected) {
    workerOutcome()
        .settleTrackedTerminal(
            "completion for job " + getJobId(),
            writes,
            write,
            delivery -> accepted.run(),
            rejected);
  }

  void finishCancellationAfterTerminalMiss() {
    AttemptOutcome.finishTimeoutMiss(jobStore, attempt, Miss.WRITE_MISSED);
  }

  boolean hasTrackedExecution() {
    return claimAuditStore != null && currentExecution != null;
  }

  void saveUnboundExecution(IllegalStateException unbound) {
    if (hasTrackedExecution()) {
      saveAcceptedExecutionFailure(unbound.getClass().getName(), sanitizeError(unbound), null);
    } else if (currentExecution != null) {
      currentExecution.markFailed(unbound.getClass().getName(), sanitizeError(unbound));
      observabilityFacade.saveExecution(currentExecution);
    }
  }

  private AttemptCancellation cancellation() {
    return workerOutcome().cancellation(this, attempt, jobStore);
  }

  private AttemptSuccess successes() {
    return workerOutcome().workerSuccess(this, job, attempt, jobStore, successFinalizer);
  }

  AttemptFailure failures() {
    return workerOutcome()
        .workerFailure(
            owner ->
                new AttemptFailure(
                    owner,
                    attempt,
                    job,
                    claimAttempts,
                    expectedClaimSeq(),
                    claim == null ? job.getBusinessKey() : claim.businessKey(),
                    new AttemptFailure.Services(
                        jobStore,
                        lifecycleFacade,
                        validationFacade,
                        retryPolicy,
                        writes,
                        observabilityFacade,
                        callbackInvoker,
                        holdReleases,
                        clock,
                        nodeIdProvider,
                        errorSanitizer,
                        timeoutHandler),
                    new FailureEffects()));
  }

  private final class FailureEffects implements AttemptFailure.Effects {
    @Override
    public boolean workerInterrupted() {
      return workerInterrupted || Thread.currentThread().isInterrupted();
    }

    @Override
    public void waitForGuardedRecovery() throws InterruptedException {
      try {
        retrySleeper.sleep(AttemptWrites.FIRST_RETRY_DELAY.toMillis());
      } catch (InterruptedException interrupted) {
        workerInterrupted = true;
        Thread.currentThread().interrupt();
        throw interrupted;
      }
    }

    @Override
    public JobExecutionEntity execution() {
      return currentExecution;
    }

    @Override
    public void flushState() {
      flushStateQuietly();
    }

    @Override
    public void saveTerminalHistory(String errorClass, String error) {
      if (currentExecution != null) {
        currentExecution.markFailed(errorClass, error);
        observabilityFacade.saveExecution(currentExecution);
      }
    }

    @Override
    public void saveDeferredHistory(String errorClass, String error, @Nullable Instant endedAt) {
      saveDeferredExecutionFailure(errorClass, error, endedAt);
    }

    @Override
    public void finishDiscardedHistory() {
      finishDiscardedClaimExecution();
    }

    @Override
    public boolean hasTrackedHistory() {
      return hasTrackedExecution();
    }

    @Override
    public void saveAcceptedHistory(String errorClass, String error, @Nullable Instant endedAt) {
      saveAcceptedExecutionFailure(errorClass, error, endedAt);
    }

    @Override
    public @Nullable FailedExecution failedHistory(String errorClass, String error) {
      return snapshotFailedExecution(errorClass, error);
    }

    @Override
    public void acknowledgeFailedHistory(FailedExecution history) {
      acknowledgeFailedExecution(history);
    }

    @Override
    public void recordCancellation() {
      recordCanceledAttempt(cancelStart());
    }

    @Override
    public void spanFailure(String errorClass, String error, int number) {
      currentScope.failure(errorClass, error, number);
    }
  }

  private @Nullable FailedExecution snapshotFailedExecution(
      @Nullable String errorClass, String error) {
    return snapshotFailedExecution(errorClass, error, null);
  }

  private @Nullable FailedExecution snapshotFailedExecution(
      @Nullable String errorClass, String error, @Nullable Instant endedAt) {
    executionFinishLock.lock();
    try {
      if (currentExecution == null
          || currentExecution.getId() == null
          || currentExecution.getStatus() != ExecutionStatus.RUNNING) return null;
      return new FailedExecution(
          currentExecution.getId(),
          currentExecution.getJobId(),
          currentExecution.getAttempt(),
          currentExecution.getNodeId(),
          currentExecution.getStartedAt(),
          endedAt == null ? executionEndTime() : endedAt,
          errorClass,
          error,
          auditStartUnacknowledged);
    } finally {
      executionFinishLock.unlock();
    }
  }

  private void acknowledgeFailedExecution(FailedExecution history) {
    executionFinishLock.lock();
    try {
      if (currentExecution != null
          && history.id().equals(currentExecution.getId())
          && currentExecution.getStatus() == ExecutionStatus.RUNNING)
        currentExecution.markFailed(
            history.errorClass(), history.errorMessage(), history.endedAt());
    } finally {
      executionFinishLock.unlock();
    }
  }

  private void saveDeferredExecutionFailure(Throwable ex) {
    saveDeferredExecutionFailure(ex.getClass().getName(), sanitizeError(ex));
  }

  private void saveDeferredExecutionFailure(String errorClass, String errorMessage) {
    saveDeferredExecutionFailure(errorClass, errorMessage, null);
  }

  private void saveDeferredExecutionFailure(
      String errorClass, String errorMessage, @Nullable Instant endedAt) {
    if (!hasTrackedExecution()) saveAcceptedExecutionFailure(errorClass, errorMessage, endedAt);
  }

  private void saveAcceptedExecutionFailure(
      String errorClass, String errorMessage, @Nullable Instant endedAt) {
    // Reading the published execution also makes its start flag visible.
    JobExecutionEntity execution = currentExecution;
    if (execution == null) return;
    if (auditStartUnacknowledged) {
      var failure = snapshotFailedExecution(errorClass, errorMessage, endedAt);
      if (failure != null) {
        long claimSeq = expectedClaimSeq();
        finishClaimFailure(
            failure, "failed", () -> claimAuditStore.finishFailedExecution(failure, claimSeq));
      }
      return;
    }
    executionFinishLock.lock();
    try {
      if (execution.getStatus() != ExecutionStatus.RUNNING) return;
      execution.markFailed(
          errorClass, errorMessage, endedAt == null ? executionEndTime() : endedAt);
      AttemptFailure.saveFailedHistory(
          job.getId(), execution, observabilityFacade, writes, executionFinishLock);
    } finally {
      executionFinishLock.unlock();
    }
  }

  private Instant executionEndTime() {
    return claimAuditStore == null ? Instant.now() : effective().instant();
  }

  ReleaseOutcome releaseContinuation(
      Instant scheduled, Runnable rejected, Runnable accepted, Runnable dropped) {
    long claimSeq = expectedClaimSeq();
    BooleanSupplier write = continuationReleaseWrite(scheduled, claimSeq);
    if (write == null) {
      return rescheduleWithoutChargingAttempt(
          job.getId(), null, scheduled, claimAttempts, claimSeq, rejected, accepted, dropped);
    }
    var request =
        new AttemptRelease.Request(job.getId(), null, scheduled, claimAttempts, claimSeq, write);
    return claimRelease(request).apply(rejected, accepted, dropped);
  }

  private @Nullable BooleanSupplier continuationReleaseWrite(Instant scheduled, long claimSeq) {
    JobExecutionEntity execution = currentExecution;
    var audit = claimAuditStore;
    if (audit == null || execution == null) return null;
    Instant endedAt = effective().instant();
    var history =
        new SucceededExecution(
            execution.getId(),
            execution.getJobId(),
            endedAt,
            Math.max(0, endedAt.toEpochMilli() - execution.getStartedAt().toEpochMilli()));
    int attempts = claimAttempts;
    return () -> {
      var released =
          audit.releaseClaimWithSucceededExecution(history, scheduled, attempts, claimSeq);
      if (released.isEmpty()) {
        return jobStore.releaseClaim(history.jobId(), null, scheduled, attempts, claimSeq);
      }
      if (released.get()) {
        executionFinishLock.lock();
        try {
          if (execution.getStatus() == ExecutionStatus.RUNNING) execution.markSucceeded(endedAt);
        } finally {
          executionFinishLock.unlock();
        }
      }
      return released.get();
    };
  }

  void waitForCounterRetry() throws InterruptedException {
    counterRetrySleeper.sleep(
        ThreadLocalRandom.current()
            .nextInt(TRANSIENT_BACKOFF_MIN_MS, TRANSIENT_BACKOFF_MAX_MS + 1));
  }

  void discardExecution() {
    if (hasTrackedExecution()) {
      finishDiscardedClaimExecution();
    } else {
      saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
    }
  }

  private void finishDiscardedClaimExecution() {
    if (attempt == null || attempt.isRevoked()) return;
    try (var permit = enterFreshFinalization()) {
      if (permit == null) return;
      var discarded =
          snapshotFailedExecution(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      if (discarded == null) return;
      long claimSeq = expectedClaimSeq();
      finishClaimFailure(
          discarded,
          "discarded",
          () -> {
            // An absent live row can mean the original claim already accepted a terminal result.
            // Require a newer durable sequence before recording a discard.
            var liveClaim = jobStore.currentClaim(discarded.jobId()).orElse(null);
            boolean newer = liveClaim != null && liveClaim.claimSeq() > claimSeq;
            if (!newer && !attempt.isRevoked()) {
              newer = claimAuditStore.hasClaimAfter(discarded.jobId(), claimSeq);
            }
            return newer
                && !attempt.isRevoked()
                && claimAuditStore.finishFailedExecution(discarded, claimSeq);
          });
    }
  }

  void endContinuationSpan(Instant start) {
    currentScope.success(Duration.between(start, effective().instant()).toMillis());
  }

  void publishContinuation(long next, Instant scheduled, Duration delay) {
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(scheduled);
    job.setLastError(null);
    executionFinishLock.lock();
    try {
      if (currentExecution != null && currentExecution.getStatus() != ExecutionStatus.SUCCEEDED) {
        currentExecution.markSucceeded();
        observabilityFacade.saveExecution(currentExecution);
      }
    } finally {
      executionFinishLock.unlock();
    }
    log.infof(
        "Job %s continuing (%d/%d) in %d ms",
        job.getId(), next, maxContinuations, delay.toMillis());
  }

  private static final JobCheckpoints TRANSACTIONAL_CHECKPOINTS =
      new JobCheckpoints() {
        @Override
        public void write(String value) {
          throw new IllegalStateException("@TransactionalJob does not support checkpoint()");
        }

        @Override
        public String runInTransaction(TransactionalUnit unit) {
          throw new IllegalStateException("@TransactionalJob does not support runInTransaction()");
        }

        @Override
        public Optional<String> read() {
          return Optional.empty();
        }
      };

  private static final class TransactionOutcome {
    private TransactionState state;
    private boolean workDone;
    // Set by the after-commit proof when the transaction commits.
    private volatile boolean committed;
    private TransactionalCompletion completion;
    private SerializedJobResult serializedResult;
    private Instant end;
    private Throwable failure;

    private void reset() {
      state = null;
      workDone = false;
      committed = false;
      completion = null;
      serializedResult = null;
      end = null;
      failure = null;
    }
  }

  private void executeTransactional(Instant start, JobPayload payload, ResilienceTarget target) {
    TransactionalPoolWarning.check(connectionPoolSize, connectionPools);
    TransactionOutcome outcome = new TransactionOutcome();
    AttemptSuccess success = successes();
    CircuitBreakerExceptionFilter filter =
        target
            .exceptionFilter()
            .merge(
                new CircuitBreakerExceptionFilter(
                    List.of(), List.of(TransactionalOutcomeException.class), null));
    Throwable failure = null;
    try {
      resilienceStrategy.execute(
          target.serviceName(),
          filter,
          () -> runTransactionalPayload(start, payload, outcome, success));
    } catch (Throwable thrown) {
      // Unwrap before inspecting exception types, including circuit-open rejection.
      failure = thrown instanceof TransactionalOutcomeException ? thrown.getCause() : thrown;
    }

    failure =
        success.transactionFinished(
            start,
            new AttemptSuccess.TransactionResult(
                outcome.state,
                outcome.failure,
                outcome.end,
                outcome.serializedResult,
                outcome.completion),
            failure);
    if (failure == null) return;
    Throwable uncommitted = failure;
    runFreshFinalization(
        () -> {
          if (uncommitted instanceof CircuitBreakerOpenException rejection) {
            flushStateQuietly();
            rescheduleForCircuitBreaker(job, target.serviceName(), rejection);
          } else {
            handleFailureSafely(uncommitted);
          }
        });
  }

  private Object runTransactionalPayload(
      Instant start, JobPayload payload, TransactionOutcome outcome, AttemptSuccess success)
      throws Exception {
    outcome.reset();
    for (int transactionAttempt = 1; ; transactionAttempt++) {
      Object result;
      try (var carrier = requireFreshFinalization()) {
        result =
            jobTransaction.run(
                () -> {
                  Object value;
                  try (var bodyPermit = requireFreshFinalization()) {
                    value = runPayload(payload);
                  }
                  try (var completionPermit = requireFreshFinalization()) {
                    if (attempt != null && attempt.isSuperseded()) {
                      throw new CompletionRejectedException();
                    }
                    registerCommitProof(outcome);
                    SerializedJobResult serialized =
                        resultPersistenceStrategy.serialize(job.getId(), value);
                    Instant end = effective().instant();
                    TransactionalCompletion completion =
                        success.completeInCurrentTransaction(
                            lifecycleFacade,
                            serialized.json(),
                            serialized.type(),
                            start,
                            end,
                            Duration.between(start, end).toMillis(),
                            queueWaitMs(start));
                    outcome.serializedResult = serialized;
                    outcome.end = end;
                    outcome.completion = completion;
                    outcome.workDone = true;
                    return value;
                  }
                });
      } catch (FinalizationClosed stopped) {
        outcome.state = TransactionState.SHUTDOWN;
        outcome.failure = stopped;
        throw new TransactionalOutcomeException(stopped);
      } catch (CompletionRejectedException rejected) {
        outcome.state = TransactionState.FENCE_REJECTED;
        outcome.failure = rejected;
        throw new TransactionalOutcomeException(rejected);
      } catch (Throwable failure) {
        outcome.failure = failure;
        if (outcome.workDone) {
          outcome.state = TransactionState.COMMIT_UNKNOWN;
          log.warnf(
              failure,
              "Job %s transaction commit failed; outcome unknown (container or manager default"
                  + " transaction timeout applies)",
              job.getId());
          throw new TransactionalOutcomeException(failure);
        }
        boolean transientFailure = AttemptCompletions.isTransientStoreFailure(failure);
        if (transientFailure
            && transactionAttempt < 5
            && !workerInterrupted
            && !bodyThrewInterrupt
            && sleepTransactionBackoff(transactionAttempt)) {
          outcome.reset();
          continue;
        }
        outcome.state = TransactionState.ROLLED_BACK;
        if (transientFailure) throw new TransactionalOutcomeException(failure);
        if (failure instanceof Exception exception) throw exception;
        if (failure instanceof Error error) throw error;
        throw new IllegalStateException(failure);
      }
      if (!outcome.committed) {
        outcome.reset();
        outcome.state = TransactionState.ROLLED_BACK;
        IllegalStateException failure =
            new IllegalStateException(
                "Job "
                    + job.getId()
                    + " transaction rolled back without an error, so the job's work was not saved");
        outcome.failure = failure;
        throw failure;
      }
      outcome.state = TransactionState.COMMITTED;
      return result;
    }
  }

  private void registerCommitProof(TransactionOutcome outcome) {
    if (!jobTransaction.isRollbackOnly()) {
      AfterCommitRegistrar.Result result =
          afterCommitRegistrar.registerAfterCommit(() -> outcome.committed = true);
      if (result == AfterCommitRegistrar.Result.REGISTERED) return;
      if (result != AfterCommitRegistrar.Result.ROLLBACK_ONLY) {
        throw new IllegalStateException(
            "Job "
                + job.getId()
                + " transaction commit cannot be confirmed ("
                + result
                + "), so the job's work was rolled back");
      }
    }
    throw new IllegalStateException(
        "Job "
            + job.getId()
            + " transaction is marked for rollback, so the job's work was not saved. A common cause"
            + " is a job that catches an exception from a nested transactional call.");
  }

  boolean sleepTransactionBackoff(int attempt) {
    if (Thread.interrupted()) {
      workerInterrupted = true;
      return false;
    }
    try {
      retrySleeper.sleep((25L << (attempt - 1)) + ThreadLocalRandom.current().nextLong(26));
      return true;
    } catch (InterruptedException interrupted) {
      workerInterrupted = true;
      return false;
    }
  }

  /**
   * Records a cleared interrupt for restoration when the task ends. Only ever sets the field, so
   * concurrent records cannot lose one.
   */
  void recordInterrupt(boolean interrupted) {
    if (interrupted) workerInterrupted = true;
  }

  @FunctionalInterface
  interface RetrySleeper {
    void sleep(long ms) throws InterruptedException;
  }

  void setRetrySleeper(RetrySleeper sleeper) {
    retrySleeper = sleeper;
    counterRetrySleeper = sleeper;
    terminalRetrySleeper = sleeper;
  }

  void setCounterRetrySleeper(RetrySleeper sleeper) {
    counterRetrySleeper = sleeper;
  }

  void setTerminalRetrySleeper(RetrySleeper sleeper) {
    terminalRetrySleeper = sleeper;
  }

  long terminalRetryBaseDelay() {
    return terminalRetryBaseDelayMs;
  }

  void setTerminalRetryDelays(long baseDelayMs, long maxDelayMs) {
    if (baseDelayMs <= 0 || maxDelayMs < baseDelayMs) {
      throw new IllegalArgumentException("Invalid terminal retry delays");
    }
    terminalRetryBaseDelayMs = baseDelayMs;
    terminalRetryMaxDelayMs = maxDelayMs;
  }

  boolean terminalRetryRevoked() {
    if (attempt == null || !attempt.isRevoked()) return false;
    log.warnf(
        "Job %s terminal retry stopped by shutdown or the watchdog; leaving it for its owner,"
            + " orphan recovery or restart",
        job.getId());
    return true;
  }

  record TerminalRetryWait(boolean interrupted, boolean revoked) {}

  TerminalRetryWait waitForTerminalRetry(long delayMs) {
    boolean interrupted = Thread.interrupted();
    recordInterrupt(interrupted);
    if (terminalRetryRevoked()) return new TerminalRetryWait(interrupted, true);
    try {
      terminalRetrySleeper.sleep(delayMs);
    } catch (InterruptedException sleepInterrupted) {
      interrupted = true;
      workerInterrupted = true;
      if (terminalRetryRevoked()) return new TerminalRetryWait(true, true);
    }
    return new TerminalRetryWait(interrupted, false);
  }

  long nextTerminalRetryDelay(long delayMs) {
    return delayMs >= terminalRetryMaxDelayMs / 2 ? terminalRetryMaxDelayMs : delayMs * 2;
  }

  private long queueWaitMs(Instant start) {
    return job.getPickedAt() != null ? Duration.between(job.getPickedAt(), start).toMillis() : 0;
  }

  void handleSupersededSuccess() {
    markAttemptSuperseded();
    log.infof("Job %s already in terminal state, skipping success handling", job.getId());
    discardExecution();
  }

  void publishTransactionalSuccess(Instant start, AttemptSuccess.TransactionResult outcome) {
    lifecycleFacade.runFollowups(outcome.completion());
    runFreshFinalization(this::flushStateQuietly);
    long executionMs = Duration.between(start, outcome.end()).toMillis();
    publishSuccess(
        start,
        outcome.end(),
        executionMs,
        () -> queueWaitMs(start),
        outcome.result().json(),
        outcome.result().type());
  }

  AttemptContinuation continuations() {
    return workerOutcome()
        .continuation(this, attempt, job, jobStore, payloadSerializer, maxContinuations);
  }

  void reportSuccess(AttemptSuccess success, Instant start, Object jobResult) {
    Instant endTime = effective().instant();
    long executionMs = Duration.between(start, endTime).toMillis();
    long queueMs =
        job.getPickedAt() != null ? Duration.between(job.getPickedAt(), start).toMillis() : 0;

    SerializedJobResult serializedResult =
        resultPersistenceStrategy.serialize(job.getId(), jobResult);
    success.returned(start, endTime, executionMs, queueMs, serializedResult, claimAttempts);
  }

  void publishOrdinarySuccess(
      Instant start, Instant end, long executionMs, long queueMs, SerializedJobResult result) {
    publishSuccess(start, end, executionMs, () -> queueMs, result.json(), result.type());
    log.debugf("Job %s succeeded in %s ms", job.getId(), executionMs);
  }

  private void publishSuccess(
      Instant start,
      Instant end,
      long executionMs,
      LongSupplier queueWait,
      String resultJson,
      String resultType) {
    observabilityFacade.recordJobSuccess(job, executionMs);
    currentScope.success(executionMs);
    if (currentExecution != null) {
      currentExecution.markSucceeded();
      observabilityFacade.saveExecution(currentExecution);
    }
    job.setStatus(JobStatus.SUCCEEDED);
    job.setJobResult(resultJson);
    job.setResultType(resultType);
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(end);
    job.setExecutionDurationMs(executionMs);
    job.setQueueWaitMs(queueWait.getAsLong());
    callbackInvoker.invokeOnSuccess(job);
  }

  /**
   * Consults the optional {@link PreExecutionArgResolver}: only the returned invocation's arguments
   * are honored — the dispatch target the security gate validated cannot change.
   */
  @SuppressWarnings("java:S112")
  private JobPayload resolveArguments(JobPayload payload, UUID jobId) {
    if (argResolver == null) {
      return payload;
    }
    JobInvocation invocation =
        new JobInvocation(
            payload.target(),
            payload.method(),
            payload.methodDescriptor(),
            payload.isStatic(),
            payload.args(),
            payload.runtimeArgIndexes());
    JobInvocation resolved = argResolver.resolveArguments(jobId, invocation);
    if (resolved == null || resolved == invocation) {
      return payload;
    }
    return new JobPayload(
        payload.target(),
        payload.method(),
        payload.methodDescriptor(),
        payload.isStatic(),
        resolved.arguments(),
        resolved.runtimeArgIndexes());
  }

  private Object runPayload(JobPayload payload) throws Exception {
    // validateSecurity() is called by call() BEFORE entering the resilience scope.
    // Do not re-validate here — security exceptions inside the breaker would poison it.

    log.debugf(
        "Job %s resolving target: %s.%s (static=%s)",
        job.getId(), payload.target(), payload.method(), payload.isStatic());

    try {
      if (continuation != null) continuation.clear();
      if (attempt != null && !attempt.markBodyStarted()) {
        throw new InterruptedException("Attempt cancelled before its body started");
      }
      try {
        return payloadInvoker.invoke(payload);
      } catch (Exception ex) {
        if (AttemptFailure.isInterruption(ex)) bodyThrewInterrupt = true;
        throw ex;
      }
    } catch (ClassNotFoundException cnfe) {
      log.errorf(cnfe, "Job %s target class not found: %s", job.getId(), payload.target());
      throw cnfe;
    } catch (NoSuchMethodException e) {
      log.errorf(
          e,
          "Job %s target method not found: %s with descriptor %s in class %s",
          job.getId(),
          payload.method(),
          payload.methodDescriptor(),
          payload.target());
      throw e;
    } finally {
      if (attempt != null) attempt.markBodyFinished();
      recordInterrupt(Thread.interrupted());
    }
  }

  Clock effective() {
    if (clock == null) {
      throw new IllegalStateException("JobTask clock was not initialized");
    }
    return clock;
  }

  String sanitizeError(Throwable failure) {
    return AttemptFailure.sanitizeError(errorSanitizer, failure);
  }
}
