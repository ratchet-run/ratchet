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
import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SignalDecision;
import run.ratchet.api.TransactionalUnit;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobStartedEvent;
import run.ratchet.api.exception.CircuitBreakerOpenException;
import run.ratchet.api.exception.JobTimeoutException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.SignalOutcomeHydrationException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.api.internal.ContinuationBindings;
import run.ratchet.api.internal.JobCheckpoints;
import run.ratchet.api.internal.JobContinuation;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.TransactionalCompletion;
import run.ratchet.ri.core.internal.AttemptOutcome.FailureSource;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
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
import run.ratchet.spi.internal.StringKeyNormalizer;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.BatchAssociationChanged;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobRetryStore.RetryDisposition;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.ExtensionValidation;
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

  private static final String CONTINUATION_NAMESPACE = "ratchet.continuation";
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
  private JobExecutionEntity currentExecution;
  // Once the worker chooses a closed-parent terminal, only this retry can finish that claim.
  private volatile WorkerRetry closedParentRetry;
  // The failure-handling backstop must propagate VM termination from the delay policy.
  private volatile @Nullable Error fatalRetryDelay;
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
    try {
      return runAttempt();
    } finally {
      if (attempt != null && attempt.workerEnded()) finishCancelLeftToWorker();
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
        deadLetterPoisonedJob(jobId, e);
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
    String nodeId = StringKeyNormalizer.optional(nodeIdProvider.getNodeId(), "node id");
    if (claim != null
        && (jobEntity.getStatus() != JobStatus.RUNNING
            || (jobEntity.getPickedBy() != null && !nodeId.equals(jobEntity.getPickedBy()))
            || (transactional && !Objects.equals(loadedClaimSeq, claim.claimSeq())))) {
      log.infof(
          "Job %s claim no longer owned by this node (status=%s, pickedBy=%s) - skipping execution",
          jobId, jobEntity.getStatus(), jobEntity.getPickedBy());
      releaseHeldBusinessKey(jobId, jobEntity.getBusinessKey(), claim.claimSeq());
      JobMdcContext.clear();
      return null;
    }
    try {
      BatchRetryGuard.ParentState parentState = BatchRetryGuard.check(jobStore, jobEntity);
      if (parentState.closed()) {
        // Completion fences the worker claim and atomically releases its reservation and
        // counts the child. An older task must not cancel a recovered RUNNING attempt.
        Instant now = effective().instant();
        if (jobStore
            .commitCompletion(
                new JobCompletionPlan(
                    jobId,
                    JobStatus.RUNNING,
                    JobStatus.CANCELED,
                    null,
                    null,
                    null,
                    jobEntity.getAttempts(),
                    now,
                    now,
                    0L,
                    0L,
                    jobEntity.getDependsOn(),
                    null,
                    List.of(),
                    expectedClaimSeq(),
                    claimAttempts,
                    List.of(),
                    null,
                    null))
            .committed()) {
          workerOutcome().recordWrite();
        } else {
          warnRejectedOwnerWrite();
        }
        log.infof(
            "Job %s not started: batch %s is closed (parent %s)",
            jobId, jobEntity.getDependsOn(), parentState.description());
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
        if (rescheduleWithoutChargingAttempt(
                jobId,
                sanitizeError(e),
                effective().instant().plus(BATCH_CHECK_RETRY_BACKOFF),
                claimAttempts,
                expectedClaimSeq(),
                this::warnRejectedOwnerWrite,
                () -> {},
                () -> {})
            == ReleaseOutcome.ACCEPTED) {
          workerOutcome().recordWrite();
        }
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
        if (canceledUnderThisClaim(startStatus)) {
          handleCanceledDuringExecution(effective().instant());
          return null;
        }
        if (startStatus == null || startStatus == JobStatus.CANCELED) {
          // A job whose row is gone, or whose cancel ended another claim, has nothing left to run.
          // That is not this attempt's cancel, so the attempt records nothing.
          log.infof(
              "Job %s %s before execution; not running it",
              jobId, startStatus == null ? "no longer exists" : "was canceled under another claim");
          markAttemptSuperseded();
          return null;
        }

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

        observabilityFacade.recordJobStart(jobEntity);

        int attemptNumber = jobEntity.getAttempts() + 1;
        try {
          currentExecution = observabilityFacade.startExecution(jobId, attemptNumber, nodeId);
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
          handleNonRetryableFailure(failure, job.getAttempts(), sanitizeError(failure));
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
          try {
            if (currentExecution != null) {
              currentExecution.markFailed(unbound.getClass().getName(), sanitizeError(unbound));
              observabilityFacade.saveExecution(currentExecution);
            }
            if (lifecycleFacade.moveToDlqAndHandlePermanentFailure(
                jobEntity, unbound, claimAttempts)) {
              workerOutcome().recordWrite();
            } else {
              markAttemptSuperseded();
              if (jobWasCanceled()) handleCanceledDuringExecution(cancelStart());
            }
          } catch (Throwable finalizationFailure) {
            log.errorf(
                finalizationFailure,
                "Job %s unbound batch callback finalization rolled back; stale-RUNNING recovery"
                    + " will retry it",
                jobEntity.getId());
          }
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
        jobResult =
            resilienceStrategy.execute(
                target.serviceName(),
                target.exceptionFilter(),
                () -> runPayload(invocationPayload));

        flushStateQuietly();
        if (wasJobCanceledAfterExecution()) handleCanceledDuringExecution(start);
        else if (continuation != null && continuation.delay() != null) {
          handleContinuation(start, jobResult, continuation.delay());
        } else handleSuccess(start, jobResult);
      } catch (CircuitBreakerOpenException e) {
        log.infof(
            "Job %s rescheduled - circuit breaker OPEN for service: %s",
            jobId, resilienceServiceName);
        flushStateQuietly();
        rescheduleForCircuitBreaker(jobEntity, resilienceServiceName, e);
      } catch (Throwable t) {
        handleFailureSafely(t);
      } finally {
        if (permitAcquired) {
          releaseResourcePermit();
        }
        releaseHoldIfAttemptEnded(jobId, job.getBusinessKey());
        log.debugf("Job %s execution complete - cleaning up context", jobId);
        currentScope.close();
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
      attempt.attachCancelFinish(this::recordCancelFoundByTimeout, this::releaseClaimHold);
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

  private Long expectedClaimSeq() {
    return claim != null ? claim.claimSeq() : job.getClaimSeq();
  }

  /** Records that this attempt no longer owns its claim, so isCurrentAttempt answers false. */
  private void markAttemptSuperseded() {
    if (attempt != null) {
      attempt.markSuperseded();
    }
  }

  private void warnRejectedOwnerWrite() {
    markAttemptSuperseded();
    log.warnf(
        "Rejected owner write for job %s, stale claimSeq %s, node %s",
        getJobId(),
        expectedClaimSeq(),
        StringKeyNormalizer.optional(nodeIdProvider.getNodeId(), "node id"));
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

  /**
   * Moves a job whose payload failed to decrypt during hydration to a terminal FAILED state without
   * retry. The entity never finished hydrating, so a lightweight claim snapshot is passed to the
   * {@link PostExecutionHandler} composite that owns the terminal transition, ordered failure/DLQ
   * event registration, and batch/workflow bookkeeping in one {@code REQUIRES_NEW} transaction. If
   * that transaction fails, it rolls back as a unit and stale-RUNNING recovery can reclaim the job.
   *
   * <p>onFailure does not run here. AbstractJobRowMapper and Mongo DocumentMapper decrypt the job
   * payload, parameters, and both callback payloads as one unit: findById fails as a whole, and no
   * store read returns the callback payload alone. The claim snapshot has no callback payload. A
   * poisoned signal payload fails later in deserializeSignalPayload, after the entity loaded, and
   * goes through normal failure handling or handleFailureSafely, which runs onFailure.
   */
  private void deadLetterPoisonedJob(UUID jobId, Throwable ex) {
    log.errorf(
        ex,
        "Job %s carries undecryptable payload ciphertext (poison) — moving to FAILED/DLQ without"
            + " retry",
        jobId);
    JobEntity poisonedJob = poisonedJobSnapshot(jobId);
    try {
      if (lifecycleFacade.moveToDlqAndHandlePermanentFailure(poisonedJob, ex, claimAttempts)) {
        workerOutcome().recordWrite();
      } else {
        markAttemptSuperseded();
        log.infof("Job %s already left RUNNING while poison handling was in progress", jobId);
      }
    } catch (Throwable t) {
      log.errorf(
          t,
          "Job %s poison finalization rolled back — stale-RUNNING recovery will retry it",
          jobId);
    }
  }

  private JobEntity poisonedJobSnapshot(UUID jobId) {
    JobEntity snapshot = new JobEntity();
    snapshot.setId(jobId);
    snapshot.setStatus(JobStatus.RUNNING);
    snapshot.setClaimSeq(expectedClaimSeq());
    if (claim == null) {
      snapshot.setPickedBy(nodeIdProvider.getNodeId());
      return snapshot;
    }
    snapshot.setJobType(claim.jobType());
    snapshot.setPriority(claim.priority());
    snapshot.setPickedBy(claim.pickedBy());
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
      if (rescheduleWithoutChargingAttempt(
              jobId,
              sanitizeError(ex),
              newScheduledTime,
              attempts,
              expectedClaimSeq(),
              this::warnRejectedOwnerWrite,
              () -> {},
              () -> {})
          == ReleaseOutcome.ACCEPTED) {
        workerOutcome().recordWrite();
      }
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
    String rawSignalPayload =
        PayloadEncryptor.decryptValue(
            jobEntity.getSignalPayload(), EncryptionTarget.signal(jobEntity.getSignalKey()));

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
  private void handleFailureSafely(Throwable t) {
    if (t instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
    if (closedParentRetry != null) {
      closedParentRetry.reportUnresolved(t);
      return;
    }
    try {
      handleFailure(t);
    } catch (Throwable failureHandlingError) {
      if (failureHandlingError instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
      if (closedParentRetry != null) {
        closedParentRetry.reportUnresolved(failureHandlingError);
        return;
      }
      if (attempt != null && attempt.isSuperseded()) {
        saveDeferredExecutionFailure(t);
        leaveUnconfirmedCancelToWatchdog();
        return;
      }
      log.errorf(
          failureHandlingError,
          "Job %s failure handling itself failed, forcing FAILED status",
          job.getId());
      String safeError;
      try {
        safeError = errorSanitizer.sanitize(t);
      } catch (Throwable sanitizerError) {
        safeError = t.getClass().getName();
      }
      if (attempt != null && !attempt.holdTimeoutForWorker()) {
        log.infof(
            "Job %s timeout owned by the watchdog — deferring forced failure to the watchdog",
            job.getId());
        saveDeferredExecutionFailure(t);
        return;
      }
      boolean failed = false;
      try {
        failed = forceFailure(safeError);
      } catch (Throwable lastResort) {
        saveDeferredExecutionFailure(t);
        workerOutcome().deferFailure();
        log.warnf("Job %s forced FAILED write is retried until it lands", job.getId());
        if (writes != null) {
          writes.retryOutcome(
              "forced FAILED write for job " + job.getId(), forcedFailureFinisher(safeError, t));
        } else {
          log.errorf(
              "Job %s has no outcome retry helper; leaving forced failure to orphan recovery",
              job.getId());
        }
      }
      if (failed) {
        // The forced write ended the job, so its execution ends FAILED with the body's error.
        saveDeferredExecutionFailure(t.getClass().getName(), safeError);
        invokeOnFailureAfterLastResort(t);
      }
      leaveUnconfirmedCancelToWatchdog();
    }
  }

  private Runnable forcedFailureFinisher(String safeError, Throwable failure) {
    // Retries may outlive the worker, so use a copy and captured collaborators.
    JobEntity copy = PostExecutionHandler.completionSnapshot(job, job.getStatus());
    copy.setOnFailurePayload(job.getOnFailurePayload());
    copy.setParams(job.getParams());
    copy.setCallerPrincipal(job.getCallerPrincipal());
    return forcedFailureFinisher(
        copy,
        claimAttempts,
        attempt,
        lifecycleFacade,
        jobStore,
        callbackInvoker,
        safeError,
        failure,
        null,
        null,
        null);
  }

  private static Runnable forcedFailureFinisher(
      JobEntity copy,
      int expected,
      Attempt control,
      PostExecutionHandler lifecycle,
      JobStore store,
      LifecycleCallbackInvoker callbacks,
      String safeError,
      Throwable failure,
      @Nullable Predicate<JobEntity> guardedWrite,
      @Nullable Runnable retryMiss,
      @Nullable Runnable afterCommitted) {
    ForcedFailureState state = new ForcedFailureState();
    Runnable finishMiss =
        () -> {
          try {
            if (retryMiss != null) {
              retryMiss.run();
              return;
            }
            if (control != null
                && AttemptOutcome.classifyMiss(store, copy.getId(), control.claimSeq())
                    == Miss.CANCELED) {
              control.finishCancelFoundByTimeout();
            }
          } catch (RuntimeException cancelError) {
            if (!AttemptCompletions.isTransientStoreFailure(cancelError)) {
              log.errorf(
                  cancelError,
                  "Job %s could not classify a missed failure transition; retrying",
                  copy.getId());
            }
            throw cancelError;
          }
        };
    return () -> {
      if (state.finished) return;
      if (state.missed) {
        finishMiss.run();
        return;
      }
      copy.setLastError(safeError);
      boolean committed =
          guardedWrite != null
              ? guardedWrite.test(copy)
              : lifecycle.completeFailure(copy, JobStatus.RUNNING, false, expected);
      if (committed) {
        state.finished = true;
        if (afterCommitted != null) {
          try {
            afterCommitted.run();
          } catch (Throwable notificationFailure) {
            log.errorf(
                notificationFailure,
                "Job %s forced FAILED write committed but notification failed",
                copy.getId());
          }
        }
        if (callbacks != null) {
          try {
            callbacks.invokeOnFailureInJobContext(copy, failure);
          } catch (Throwable callbackError) {
            log.errorf(
                callbackError,
                "Job %s onFailure callback failed after last-resort failure handling",
                copy.getId());
          }
        }
      } else {
        state.missed = true;
        try {
          if (control != null) control.markSuperseded();
        } catch (Throwable supersedeError) {
          log.errorf(supersedeError, "Job %s could not mark its attempt superseded", copy.getId());
        }
        finishMiss.run();
      }
    };
  }

  private static final class ForcedFailureState {
    private boolean finished;
    private boolean missed;
  }

  private boolean forceFailure(String safeError) {
    job.setLastError(safeError);
    if (lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, claimAttempts)) {
      workerOutcome().recordWrite();
      job.setStatus(JobStatus.FAILED);
      return true;
    } else {
      markAttemptSuperseded();
      // A cancel that was already handled is not counted again.
      if (!workerOutcome().cancelHandled() && jobWasCanceled())
        handleCanceledDuringExecution(cancelStart());
      if (!workerOutcome().cancelHandled()) {
        saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      }
    }
    return false;
  }

  private void invokeOnFailureAfterLastResort(Throwable t) {
    if (callbackInvoker == null) {
      return;
    }
    try {
      if (JobContext.currentOrNull() != null) {
        callbackInvoker.invokeOnFailure(job, t);
      } else {
        callbackInvoker.invokeOnFailureInJobContext(job, t);
      }
    } catch (Throwable callbackError) {
      log.errorf(
          callbackError,
          "Job %s onFailure callback failed after last-resort failure handling",
          job.getId());
    }
  }

  // Retry transient store conflicts for permit acquisition and no-charge reschedules.
  static final int TRANSIENT_STORE_TRIES = 3;
  private static final int TRANSIENT_BACKOFF_MIN_MS = 20;
  private static final int TRANSIENT_BACKOFF_MAX_MS = 100;

  private AcquireResult acquireResourcePermit(String resourceName, long claimSeq) {
    return retryTransientStoreOperation(
        () ->
            resourcePermitService.tryAcquire(
                resourceName,
                job.getId(),
                claimSeq,
                StringKeyNormalizer.optional(nodeIdProvider.getNodeId(), "node id")));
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

  private enum ReleaseOutcome {
    /** The write landed on the worker. */
    ACCEPTED,
    /** The fenced write was rejected and the worker ran onRejected. */
    REJECTED,
    /** The drainer owns the write and will run exactly one completion callback. */
    HANDED_OFF,
    /** No write remains after revocation or interruption of the fallback loop. */
    NOT_WRITTEN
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
    Supplier<Boolean> write =
        () -> jobStore.releaseClaim(jobId, reason, scheduledTime, attempts, claimSeq);
    boolean accepted;
    try {
      recordInterrupt(Thread.interrupted());
      for (int retry = 1; ; retry++) {
        if (retry > 1 && claimRescheduleRevoked(jobId)) return ReleaseOutcome.NOT_WRITTEN;
        try {
          accepted = write.get();
          break;
        } catch (RuntimeException failure) {
          if (!AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
          if (retry == TRANSIENT_STORE_TRIES) throw failure;
          try {
            retrySleeper.sleep(
                ThreadLocalRandom.current()
                    .nextInt(TRANSIENT_BACKOFF_MIN_MS, TRANSIENT_BACKOFF_MAX_MS + 1));
          } catch (InterruptedException interrupted) {
            workerInterrupted = true;
            throw failure;
          }
        }
      }
    } catch (RuntimeException failure) {
      if (!AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
      String businessKey =
          job != null ? job.getBusinessKey() : claim != null ? claim.businessKey() : null;
      Runnable afterRejected =
          () -> {
            // Runs on the drainer thread after the hand-off. The worker ends the attempt right
            // after it and no longer changes the fields read here.
            try {
              onRejected.run();
            } finally {
              if (businessKey != null) {
                holdReleases.release(jobId, claimSeq);
              }
            }
          };
      if (claimRescheduleRevoked(jobId)) return ReleaseOutcome.NOT_WRITTEN;
      if (writes != null
          && writes.handOffClaim(
              jobId,
              claimSeq,
              reason,
              scheduledTime,
              attempts,
              () -> attempt != null && attempt.isRevoked(),
              afterAccepted,
              afterRejected,
              afterDropped)) return ReleaseOutcome.HANDED_OFF;
      while (true) {
        recordInterrupt(Thread.interrupted());
        if (workerInterrupted) {
          log.errorf(
              "Job %s stays RUNNING for shutdown reset or orphan recovery after interruption",
              jobId);
          return ReleaseOutcome.NOT_WRITTEN;
        }
        if (claimRescheduleRevoked(jobId)) return ReleaseOutcome.NOT_WRITTEN;
        try {
          retrySleeper.sleep(5000);
        } catch (InterruptedException interrupted) {
          workerInterrupted = true;
          continue;
        }
        recordInterrupt(Thread.interrupted());
        if (workerInterrupted) continue;
        if (claimRescheduleRevoked(jobId)) return ReleaseOutcome.NOT_WRITTEN;
        try {
          accepted = write.get();
        } catch (RuntimeException retryFailure) {
          if (!AttemptCompletions.isTransientStoreFailure(retryFailure)) throw retryFailure;
          if (claimRescheduleRevoked(jobId)) return ReleaseOutcome.NOT_WRITTEN;
          if (writes != null
              && writes.handOffClaim(
                  jobId,
                  claimSeq,
                  reason,
                  scheduledTime,
                  attempts,
                  () -> attempt != null && attempt.isRevoked(),
                  afterAccepted,
                  afterRejected,
                  afterDropped)) return ReleaseOutcome.HANDED_OFF;
          continue;
        }
        if (!accepted) onRejected.run();
        return accepted ? ReleaseOutcome.ACCEPTED : ReleaseOutcome.REJECTED;
      }
    }
    if (!accepted) onRejected.run();
    return accepted ? ReleaseOutcome.ACCEPTED : ReleaseOutcome.REJECTED;
  }

  private boolean claimRescheduleRevoked(UUID jobId) {
    if (attempt != null && attempt.isRevoked()) {
      log.infof("Job %s claim reschedule belongs to the timeout watchdog", jobId);
      return true;
    }
    return false;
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
        if (rescheduleWithoutChargingAttempt(
                job.getId(),
                "Permit check failed transiently for resource: " + resourceName,
                effective().instant().plusMillis(retryDelay),
                claimAttempts,
                claimSeq,
                this::warnRejectedOwnerWrite,
                () -> {},
                () -> {})
            == ReleaseOutcome.ACCEPTED) {
          workerOutcome().recordWrite();
        }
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
      if (rescheduleWithoutChargingAttempt(
              job.getId(),
              "Waiting for resource: " + resourceName,
              effective().instant().plusMillis(retryDelay),
              claimAttempts,
              claimSeq,
              this::warnRejectedOwnerWrite,
              () -> {},
              () -> {})
          != ReleaseOutcome.ACCEPTED) {
        return false;
      }
      workerOutcome().recordWrite();

      log.warnf(
          "Store reported job %s claim %s superseded but its reschedule succeeded",
          job.getId(), claimSeq);
      return false;
    } catch (IllegalArgumentException e) {
      log.errorf(e, "Job %s references unconfigured resource: %s", job.getId(), resourceName);
      handleFailure(e);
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
        if (permitReleases.release(resourceName, job.getId(), expectedClaimSeq())) {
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

    if (currentExecution != null) {
      currentExecution.markFailed(rejection.getClass().getName(), sanitizeError(rejection));
      observabilityFacade.saveExecution(currentExecution);
    }

    if (rescheduleWithoutChargingAttempt(
            jobEntity.getId(),
            "Circuit breaker OPEN for service: " + serviceName,
            newScheduledTime,
            claimAttempts,
            expectedClaimSeq(),
            () -> {
              if (jobWasCanceled()) {
                markAttemptSuperseded();
                handleCanceledDuringExecution(cancelStart());
              } else {
                warnRejectedOwnerWrite();
              }
            },
            () -> {},
            () -> {})
        == ReleaseOutcome.ACCEPTED) {
      workerOutcome().recordWrite();
    }
  }

  private boolean wasJobCanceledDuringExecution() {
    JobStatus freshStatus = jobStore.getJobStatus(job.getId());
    if (freshStatus == null) {
      log.infof("Job %s no longer exists during execution", job.getId());
      return false;
    }
    return canceledUnderThisClaim(freshStatus);
  }

  /** True when the job is CANCELED by a cancel that ended this attempt's claim. */
  private boolean canceledUnderThisClaim(JobStatus freshStatus) {
    return freshStatus == JobStatus.CANCELED
        && AttemptOutcome.classifyMiss(jobStore, job.getId(), expectedClaimSeq()) == Miss.CANCELED;
  }

  private boolean wasJobCanceledAfterExecution() {
    try {
      return wasJobCanceledDuringExecution();
    } catch (RuntimeException failure) {
      if (!AttemptCompletions.isTransientStoreFailure(failure)) throw failure;
      // The payload already succeeded. Let bounded success finalization retry the unavailable
      // store instead of turning this read failure into a second business execution. Its atomic
      // RUNNING-to-SUCCEEDED transition still protects a concurrent cancellation or deletion.
      log.warnf(
          failure,
          "Job %s cancellation check unavailable; deferring to success finalization",
          job.getId());
      return false;
    }
  }

  /**
   * Cancellation ends the job CANCELED, not FAILED, so onFailure does not run. A canceled batch
   * child still counts toward the batch's failed items. The cancel path already handled the chain
   * and the batch.
   */
  private void handleCanceledDuringExecution(Instant start) {
    workerOutcome().recordCancel();
    if (attempt != null && !attempt.claimCancelFinish()) return;
    recordCanceledAttempt(start);
  }

  /** Ends this attempt's execution CANCELED and records the cancellation. */
  private void recordCanceledAttempt(Instant start) {
    log.infof("Job %s was canceled during execution - result discarded", job.getId());

    Instant endTime = effective().instant();
    long executionMs = Duration.between(start, endTime).toMillis();

    executionFinishLock.lock();
    try {
      job.setExecutionStartTime(start);
      job.setExecutionEndTime(endTime);
      job.setExecutionDurationMs(executionMs);

      if (currentExecution != null) {
        currentExecution.markCanceled();
        saveCanceledExecution();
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
    if (job != null && !workerOutcome().outcomeWritten()) recordCanceledAttempt(cancelStart());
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

  /**
   * The job is already CANCELED. Retry its history once inline and retain a transient failure for
   * the history drain.
   */
  private void saveCanceledExecution() {
    try {
      observabilityFacade.saveExecution(currentExecution);
    } catch (RuntimeException failure) {
      log.warnf(failure, "Job %s could not save its canceled execution; retrying", job.getId());
      try {
        observabilityFacade.saveExecution(currentExecution);
      } catch (RuntimeException retryFailure) {
        if (writes != null && AttemptCompletions.isTransientStoreFailure(retryFailure)) {
          writes.retryHistory(
              job.getId(), currentExecution, observabilityFacade, executionFinishLock);
          return;
        }
        log.errorf(
            retryFailure,
            "Job %s could not save its canceled execution; its history keeps the earlier status",
            job.getId());
      }
    }
  }

  private Instant cancelStart() {
    return executionStart != null
        ? executionStart
        : attempt != null ? attempt.executionStartTime() : effective().instant();
  }

  private boolean jobWasCanceled() {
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
    // A cancel left to this worker is finished when the worker ends, and that releases the hold.
    if (attempt != null && attempt.isCancelLeftToWorker()) return;
    if (businessKey != null
        && (workerOutcome().cancelHandled() || (attempt != null && attempt.isSuperseded()))) {
      releaseHeldBusinessKey(jobId, businessKey, expectedClaimSeq());
    }
  }

  private void releaseHeldBusinessKey(UUID jobId, @Nullable String businessKey, Long claimSeq) {
    if (businessKey == null || claimSeq == null) return;
    holdReleases.release(jobId, claimSeq);
  }

  private void handleFailure(Throwable ex) {
    FailureSource source =
        AttemptOutcome.classifyFailure(attempt, timeoutHandler != null, ex, this::jobWasCanceled);
    if (source == FailureSource.USER_CANCEL) {
      handleCanceledDuringExecution(cancelStart());
      return;
    }
    // Watchdog ownership is claimed before the interrupt marker is published. A superseded
    // worker must defer every failure, including checkpoint exceptions, throughout that window
    // and after the marker is removed. The owner flushes checkpoints before changing the outcome.
    if (source == FailureSource.SUPERSEDED) {
      log.infof("Job %s attempt superseded — deferring failure to its owner", job.getId());
      saveDeferredExecutionFailure(
          isWatchdogOwnedInterrupt(ex)
              ? JobTimeoutHandler.hardTimeoutException(attempt.timeoutSeconds())
              : ex);
      return;
    }
    boolean cooperativeStop = source == FailureSource.COOPERATIVE_TIMEOUT;
    if (!cooperativeStop) {
      log.errorf(
          ex, "Job %s failed with %s: %s", job.getId(), ex.getClass().getName(), ex.getMessage());
    }

    // The hard-timeout watchdog interrupted this worker and already owns the retry/finalize for the
    // timeout (including the attempt increment). Defer to it so a single timeout does not burn two
    // attempts. A non-watchdog interrupt is not marked and falls through to count as normal.
    if (isWatchdogOwnedInterrupt(ex)) {
      log.infof(
          "Job %s interrupted by hard-timeout watchdog — deferring retry to the watchdog",
          job.getId());
      logIfTimeout(ex);
      saveDeferredExecutionFailure(
          attempt == null ? ex : JobTimeoutHandler.hardTimeoutException(attempt.timeoutSeconds()));
      return;
    }

    String sanitized = sanitizeError(ex);

    // The job stopped itself after a cancellation request. Whoever claims the attempt first (this
    // worker or the hard-timeout watchdog) runs the transition. On worker failure, hand it back
    // to the watchdog, or retry here if the watchdog already passed while the worker owned it.
    // Both paths retain the baseline so a committed increment is not repeated on a re-run.
    if (cooperativeStop) {
      if (attempt.claimTimeoutForWorker()) {
        flushStateQuietly();
        if (jobWasCanceled()) {
          handleCanceledDuringExecution(cancelStart());
          return;
        }
        log.infof("Job %s stopped cooperatively after cancellation was requested", job.getId());
        boolean executionSaved = false;
        try {
          if (currentExecution != null) {
            currentExecution.markFailed(ex.getClass().getName(), sanitized);
            observabilityFacade.saveExecution(currentExecution);
          }
          executionSaved = true;
          timeoutHandler.processCooperativeTimeout(attempt);
        } catch (RuntimeException failure) {
          log.warnf(
              failure,
              "Job %s cooperative timeout handling failed; handing the timeout back to the"
                  + " watchdog",
              job.getId());
          if (attempt.handBackTimeoutToWatchdog()) {
            return;
          }
          Runnable finish =
              attempt.cooperativeTimeoutFinisher(
                  timeoutHandler, observabilityFacade, executionSaved ? null : currentExecution);
          if (writes != null) {
            writes.retryOutcome("cooperative timeout for job " + job.getId(), finish);
          } else {
            try {
              finish.run();
            } catch (RuntimeException retryFailure) {
              log.errorf(
                  retryFailure,
                  "Job %s cooperative timeout handling failed without a retry scheduler",
                  job.getId());
            }
          }
        }
        // A cancel that committed after the check above made the timeout transition miss.
        Miss miss = attempt.outcome().retryMiss();
        if (attempt.isSuperseded()
            && (miss == Miss.CANCELED || (miss == null && jobWasCanceled()))) {
          handleCanceledDuringExecution(cancelStart());
        }
      } else {
        log.infof(
            "Job %s stopped after the hard-timeout watchdog claimed it — deferring to the watchdog",
            job.getId());
        saveDeferredExecutionFailure(ex);
      }
      return;
    }

    // The worker takes the timeout before it charges or decides this attempt, so the watchdog
    // cannot decide it as well. A watchdog that claimed the timeout first owns the outcome.
    if (attempt != null && !attempt.holdTimeoutForWorker()) {
      log.infof(
          "Job %s timeout claimed by the watchdog first — deferring failure to the watchdog",
          job.getId());
      saveDeferredExecutionFailure(ex);
      return;
    }

    handleHeldFailure(ex, sanitized);
    leaveUnconfirmedCancelToWatchdog();
  }

  /**
   * After a held failure that wrote no outcome and confirmed no cancel, for example a missed write
   * whose cancel read failed, hands the timeout back so the watchdog checks for that cancel at the
   * deadline. Its writes are fenced on this claim, so it cannot decide the attempt again. If the
   * watchdog already passed, it will not check, so the worker reads the status once more itself.
   */
  private void leaveUnconfirmedCancelToWatchdog() {
    if (attempt == null
        || !workerOutcome().canHandBackTimeout()
        || !attempt.holdTimeoutForWorker()) {
      return;
    }
    if (attempt.handBackTimeoutToWatchdog()) return;
    // The read runs with the interrupt cleared, as the watchdog's own cancel check does.
    boolean interrupted = Thread.interrupted();
    try {
      if (AttemptOutcome.classifyMiss(jobStore, attempt.jobId(), attempt.claimSeq())
          == Miss.CANCELED) {
        handleCanceledDuringExecution(cancelStart());
      }
    } catch (RuntimeException e) {
      log.warnf(
          e, "Job %s could not check for a cancel that beat its failure write", attempt.jobId());
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  /** Retains an accepted retry across transient parent, delay and store failures. */
  private void handleHeldFailure(Throwable ex, String sanitized) {
    flushStateQuietly();

    // Non-retryable: skip retry count increment
    if (validationFacade.shouldNotRetry(ex)) {
      // The stored count is not incremented, but observers get the 1-based attempt that failed.
      int failedAttempt = job.getAttempts() + 1;
      logIfTimeout(ex);
      handleNonRetryableFailure(ex, job.getAttempts(), sanitized);
      // A cancel that won the failure write counts as a cancellation only.
      if (!workerOutcome().cancelHandled()) {
        observabilityFacade.recordJobFailure(job, ex, failedAttempt);
        currentScope.failure(ex.getClass().getName(), sanitized, failedAttempt);
      }
      return;
    }

    // The terminal write or the retry write applies this charge under the original count fence.
    int failedAttempt = Math.addExact(claimAttempts, 1);
    job.setAttempts(failedAttempt);
    logIfTimeout(ex);
    if (!AttemptRetryRule.allows(retryPolicy, job.getMaxRetries(), failedAttempt, ex)) {
      moveToDlq(ex, failedAttempt, sanitized);
      if (!workerOutcome().cancelHandled()) recordWorkerFailure(ex, failedAttempt, sanitized);
      return;
    }

    WorkerRetry retry = new WorkerRetry(ex, sanitized, failedAttempt);
    ClaimRetryResult result;
    try {
      result = retry.write();
    } catch (RuntimeException failure) {
      retry.defer(failure);
      return;
    }
    switch (result.disposition()) {
      case CANCELED_UNDER_CLAIM -> {
        workerOutcome().recordRetryMiss(Miss.CANCELED);
        markAttemptSuperseded();
        handleCanceledDuringExecution(cancelStart());
      }
      case SUPERSEDED -> {
        workerOutcome().recordRetryMiss(Miss.SUPERSEDED);
        warnRejectedOwnerWrite();
      }
      case PARENT_CLOSED -> {
        retry.useClosedParent(result);
        job.setJobType(JobExecutionType.BATCH_CHILD);
        job.setDependsOn(result.parentId());
        boolean committed;
        try {
          committed = completeWorkerFailure(ex, failedAttempt, sanitized, retry);
        } catch (RuntimeException failure) {
          retry.prepareTerminal(true);
          retry.replanIfAssociationChanged(failure);
          retry.finishOrDefer();
          return;
        }
        if (committed) {
          log.errorf(ex, "Job %s moved to DLQ after %s attempts", job.getId(), failedAttempt);
        }
        if (!workerOutcome().cancelHandled()) recordWorkerFailure(ex, failedAttempt, sanitized);
      }
      case SCHEDULED -> {
        retry.markScheduled(job);
        observabilityFacade.publishEvent(retry.event(job));
        scheduleReadyJobsUpdate(retry.backoff);
        log.warnf(
            "Job %s retrying in %s ms (attempt %s/%s) due to: %s: %s",
            job.getId(),
            retry.backoff,
            failedAttempt,
            job.getMaxRetries(),
            ex.getClass().getName(),
            ex.getMessage());
        recordWorkerFailure(ex, failedAttempt, sanitized);
      }
    }
  }

  private void recordWorkerFailure(Throwable failure, int attemptNumber, String sanitized) {
    observabilityFacade.recordJobFailure(job, failure, attemptNumber);
    currentScope.failure(failure.getClass().getName(), sanitized, attemptNumber);
  }

  private static void logClosedRetryParent(JobEntity job, @Nullable JobStatus parentStatus) {
    log.infof(
        "Job %s not retried: batch %s is closed (parent %s)",
        job.getId(),
        job.getDependsOn(),
        new BatchRetryGuard.ParentState(true, parentStatus).description());
  }

  /** Retains the retry decision across a lost acknowledgement, including after the body exits. */
  private final class WorkerRetry {
    private final Throwable failure;
    private final String error;
    private final int attemptNumber;
    private final long claimSeq = expectedClaimSeq();
    private final int baseline = claimAttempts;
    private final Thread worker = Thread.currentThread();
    private final JobEntity snapshot =
        PostExecutionHandler.completionSnapshot(job, job.getStatus());
    private final String businessKey =
        claim != null ? claim.businessKey() : snapshot.getBusinessKey();
    private Instant timestamp;
    private long backoff;
    private Instant scheduledTime;
    private FailedExecution history;
    private Runnable terminal;
    private volatile boolean confirmedFailure;
    // Only the originating worker transfers a fatal guarded write to the drain.
    private @Nullable Error guardedWriteError;
    private boolean fatalRecoveryOffered;
    private PostExecutionHandler.GuardedFailureProof pendingProof;
    private volatile boolean guardedCommitConfirmed;

    WorkerRetry(Throwable failure, String error, int attemptNumber) {
      this.failure = failure;
      this.error = error;
      this.attemptNumber = attemptNumber;
      snapshot.setOnFailurePayload(job.getOnFailurePayload());
      snapshot.setParams(job.getParams());
      snapshot.setCallerPrincipal(job.getCallerPrincipal());
      snapshot.setMaxRetries(job.getMaxRetries());
      snapshot.setBackoffPolicy(job.getBackoffPolicy());
      snapshot.setBackoffParamMs(job.getBackoffParamMs());
    }

    ClaimRetryResult write() {
      if (scheduledTime == null) {
        // Preserve the policy's ordering: an already closed batch never asks for a delay.
        BatchRetryGuard.ParentState parent = BatchRetryGuard.check(jobStore, snapshot);
        if (parent.closed()) {
          return ClaimRetryResult.parentClosed(snapshot.getDependsOn(), parent.status());
        }
        try {
          backoff =
              AttemptRetryRule.delayMillis(
                  retryPolicy,
                  snapshot.getBackoffPolicy(),
                  snapshot.getBackoffParamMs(),
                  attemptNumber);
        } catch (VirtualMachineError | ThreadDeath fatal) {
          fatalRetryDelay = fatal;
          throw fatal;
        } catch (RuntimeException | Error invalid) {
          throw delayFailure(invalid);
        }
        captureTimestamp();
        try {
          scheduledTime = timestamp.plusMillis(backoff);
        } catch (DateTimeException | ArithmeticException invalid) {
          throw delayFailure(invalid);
        }
      }
      prepareHistory();
      FailedExecution atomicHistory = jobStore instanceof JobAuditStore ? history : null;
      ClaimRetry request =
          new ClaimRetry(
              snapshot.getId(), claimSeq, baseline, false, error, scheduledTime, atomicHistory);
      ClaimRetryResult result = lifecycleFacade.retryClaim(jobStore, request);
      if (result.disposition() == RetryDisposition.SCHEDULED && atomicHistory != null) {
        executionFinishLock.lock();
        try {
          if (currentExecution.getStatus() == ExecutionStatus.RUNNING)
            currentExecution.markFailed(
                atomicHistory.errorClass(), atomicHistory.errorMessage(), atomicHistory.endedAt());
        } finally {
          executionFinishLock.unlock();
        }
      } else if (result.disposition() == RetryDisposition.SUPERSEDED
          || result.disposition() == RetryDisposition.SCHEDULED) {
        saveFailedHistory();
      }
      return result;
    }

    private void prepareHistory() {
      executionFinishLock.lock();
      try {
        if (history == null
            && currentExecution != null
            && currentExecution.getId() != null
            && currentExecution.getStatus() == ExecutionStatus.RUNNING) {
          history =
              new FailedExecution(
                  currentExecution.getId(),
                  currentExecution.getJobId(),
                  currentExecution.getAttempt(),
                  currentExecution.getNodeId(),
                  currentExecution.getStartedAt(),
                  Instant.now(),
                  failure.getClass().getName(),
                  error);
        }
      } finally {
        executionFinishLock.unlock();
      }
    }

    private void saveFailedHistory() {
      saveDeferredExecutionFailure(
          failure.getClass().getName(), error, history == null ? null : history.endedAt());
    }

    void defer(RuntimeException writeFailure) {
      if (!AttemptCompletions.isTransientStoreFailure(writeFailure) || writes == null)
        throw writeFailure;
      finishOrDefer();
    }

    private void finishOrDefer() {
      captureTimestamp();
      workerOutcome().deferRetry();
      prepareHistory();
      if (writes != null) {
        String what = "failure transition for job " + job.getId();
        var result =
            writes.retryOutcome(what, this::finishDeferred, () -> closedParentRetry == this);
        if (result == ReleaseRetries.Result.LIVE_REFUSED && closedParentRetry == this)
          recoverRefusedGuardedWrite(what, null);
      } else {
        // With no drain, try the guarded write once and replan once if it rejects the association.
        try {
          finishDeferred();
        } catch (RuntimeException failure) {
          if (!replanIfAssociationChanged(failure)) throw failure;
          finishDeferred();
        }
      }
      if (confirmedFailure)
        currentScope.failure(failure.getClass().getName(), error, attemptNumber);
    }

    private boolean completeGuardedFailure(JobEntity target) {
      if (guardedCommitConfirmed) return true;
      var proof = new PostExecutionHandler.GuardedFailureProof();
      try {
        return proof.capture(
            target,
            () ->
                lifecycleFacade.completeFailure(target, JobStatus.RUNNING, false, baseline, true));
      } catch (AttemptOutcome.UnconfirmedCompletion unknown) {
        if (proof.hasCandidate()) pendingProof = proof;
        throw unknown;
      } catch (Error fatal) {
        pendingProof = proof;
        if (Thread.currentThread() != worker
            && proof.hasCandidate()
            && !(fatal instanceof VirtualMachineError)
            && !(fatal instanceof ThreadDeath)) {
          // The release executor already owns this write. Retain its reservation for confirmation.
          throw new RatchetTransientStoreException(
              "Guarded failure acknowledgement is unknown for " + snapshot.getId(), fatal);
        }
        if (Thread.currentThread() == worker && !fatalRecoveryOffered) guardedWriteError = fatal;
        throw fatal;
      }
    }

    private void reportUnresolved(Throwable failure) {
      if (failure instanceof Error fatal) {
        if (guardedWriteError == fatal && !fatalRecoveryOffered) handOffFatalWrite(fatal);
        throw fatal;
      }
      log.errorf(failure, "Job %s could not finish its guarded retry transition", snapshot.getId());
    }

    private void handOffFatalWrite(Error fatal) {
      // The original inline reservation has unwound. A new delayed entry owns the guarded write;
      // an Error from that entry must not create a chain of replacement reservations.
      fatalRecoveryOffered = true;
      guardedWriteError = null;
      try {
        captureTimestamp();
        prepareHistory();
      } catch (Throwable preparationFailure) {
        if (preparationFailure != fatal) fatal.addSuppressed(preparationFailure);
      }
      try {
        if (terminal == null) prepareTerminal(true);
        workerOutcome().deferRetry();
        if (writes == null) {
          if (pendingProof != null && pendingProof.confirm()) {
            guardedCommitConfirmed = true;
            pendingProof = null;
            runTerminal();
          } else {
            log.errorf(
                "Job %s has no scheduler for its guarded failure recovery", snapshot.getId());
          }
          return;
        }
        String what = "guarded failure transition for job " + snapshot.getId();
        if (writes.deferGuardedOutcome(what, this::finishDeferred)
            == ReleaseRetries.Result.LIVE_REFUSED) recoverRefusedGuardedWrite(what, fatal);
      } catch (Throwable handoffFailure) {
        if (handoffFailure != fatal) fatal.addSuppressed(handoffFailure);
      }
    }

    private void recoverRefusedGuardedWrite(String what, @Nullable Error original) {
      do {
        // No executor accepted the reservation. This worker still owns the fenced recovery.
        if (original instanceof VirtualMachineError || original instanceof ThreadDeath) {
          log.errorf(original, "Could not schedule %s during VM or thread termination", what);
          return;
        }
        if (workerInterrupted || Thread.currentThread().isInterrupted()) {
          log.warnf("Interrupted while retaining %s after scheduler refusal", what);
          return;
        }
        try {
          retrySleeper.sleep(AttemptWrites.FIRST_RETRY_DELAY.toMillis());
        } catch (InterruptedException interrupted) {
          workerInterrupted = true;
          Thread.currentThread().interrupt();
          if (original != null) original.addSuppressed(interrupted);
          return;
        }
        if (workerInterrupted || Thread.currentThread().isInterrupted()) return;
        try {
          finishDeferred();
          return;
        } catch (VirtualMachineError | ThreadDeath fatal) {
          throw fatal;
        } catch (RuntimeException | Error unresolved) {
          if (original == null && unresolved instanceof Error fatal) throw fatal;
          // No new owner yet. Try the drain again before another worker-side attempt.
          log.warnf(unresolved, "Could not finish %s after scheduler refusal", what);
        }
      } while (writes.deferGuardedOutcome(what, this::finishDeferred)
          == ReleaseRetries.Result.LIVE_REFUSED);
    }

    private RuntimeException delayFailure(Throwable invalid) {
      if (closedParentRetry == this && !AttemptCompletions.isTransientStoreFailure(invalid))
        return new InvalidGuardedDelay(invalid);
      if (invalid instanceof RuntimeException runtime) return runtime;
      return new IllegalStateException("Retry delay policy failed", invalid);
    }

    private void useClosedParent(ClaimRetryResult result) {
      closedParentRetry = this;
      snapshot.setJobType(JobExecutionType.BATCH_CHILD);
      snapshot.setDependsOn(result.parentId());
      logClosedRetryParent(snapshot, result.parentStatus());
    }

    private boolean replanIfAssociationChanged(RuntimeException failure) {
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        if (cause instanceof BatchAssociationChanged changed) {
          snapshot.setDependsOn(changed.actualBatchId());
          terminal = null;
          return true;
        }
      }
      return false;
    }

    private void captureTimestamp() {
      if (timestamp == null) timestamp = effective().instant();
    }

    void markScheduled(JobEntity target) {
      workerOutcome().recordWrite();
      target.setStatus(JobStatus.PENDING);
      target.setAttempts(attemptNumber);
      target.setScheduledTime(scheduledTime);
      target.setLastError(error);
    }

    JobRetryingEvent event(JobEntity target) {
      return new JobRetryingEvent(
          target.getId(),
          target.getBusinessKey(),
          target.getRecurringMasterId(),
          target.getPublicJobType(),
          target.getPriority(),
          target.getPickedBy(),
          timestamp,
          error,
          attemptNumber,
          scheduledTime);
    }

    void finishDeferred() {
      if (pendingProof != null) {
        // A revoked worker can still owe notifications for its own earlier durable commit.
        guardedCommitConfirmed = pendingProof.confirm();
        pendingProof = null;
      }
      if (!guardedCommitConfirmed && attempt != null && attempt.isRevoked()) {
        log.infof("Job %s failure transition dropped after attempt revocation", snapshot.getId());
        return;
      }
      if (terminal != null) {
        runTerminal();
        return;
      }
      ClaimRetryResult result;
      try {
        result = write();
      } catch (InvalidGuardedDelay invalid) {
        log.errorf(
            invalid.getCause(),
            "Job %s retry delay failed, forcing FAILED status under its batch guard",
            snapshot.getId());
        prepareTerminal(true);
        runTerminal();
        return;
      } catch (Throwable writeFailure) {
        if (writeFailure instanceof Error fatal && fatal == fatalRetryDelay) throw fatal;
        // A changed association invalidates the old closure. A failed read or retry write
        // cannot establish whether this new parent permits another attempt.
        if (closedParentRetry == this) throw writeFailure;
        if (writeFailure instanceof RuntimeException runtime
            && AttemptCompletions.isTransientStoreFailure(runtime)) throw runtime;
        log.errorf(
            writeFailure,
            "Job %s retry transition failed, forcing FAILED status",
            snapshot.getId());
        prepareTerminal(false);
        runTerminal();
        return;
      }
      switch (result.disposition()) {
        case CANCELED_UNDER_CLAIM -> {
          workerOutcome().recordRetryMiss(Miss.CANCELED);
          finishDeferredCancel();
        }
        case SUPERSEDED -> {
          workerOutcome().recordRetryMiss(Miss.SUPERSEDED);
          warnRejectedOwnerWrite();
          if (Thread.currentThread() != worker && businessKey != null) {
            holdReleases.release(snapshot.getId(), claimSeq);
          }
          recordDeferredFailure();
        }
        case PARENT_CLOSED -> {
          useClosedParent(result);
          prepareTerminal(true);
          runTerminal();
        }
        case SCHEDULED -> {
          markScheduled(snapshot);
          try {
            observabilityFacade.publishEvent(event(snapshot));
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but event publication failed",
                snapshot.getId());
          }
          try {
            long remaining =
                Math.max(0, Duration.between(effective().instant(), scheduledTime).toMillis());
            observabilityFacade.scheduleDelayedJobReadyCallback(remaining);
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but wake-up scheduling failed",
                snapshot.getId());
          }
          recordDeferredFailure();
          try {
            log.infof(
                "Job %s retrying at %s (attempt %s/%s) due to: %s: %s",
                snapshot.getId(),
                scheduledTime,
                attemptNumber,
                snapshot.getMaxRetries(),
                failure.getClass().getName(),
                failure.getMessage());
          } catch (Throwable notificationFailure) {
            log.warnf(
                notificationFailure,
                "Job %s retry landed but retry logging failed",
                snapshot.getId());
          }
        }
      }
    }

    private void finishDeferredCancel() {
      if (attempt != null) {
        attempt.finishCancelFoundByTimeout();
        attempt.markSuperseded();
      } else {
        try {
          handleCanceledDuringExecution(cancelStart());
        } finally {
          if (Thread.currentThread() != worker && holdReleases != null && businessKey != null)
            holdReleases.release(snapshot.getId(), claimSeq);
        }
      }
    }

    private void runTerminal() {
      try {
        terminal.run();
      } catch (RuntimeException failure) {
        replanIfAssociationChanged(failure);
        throw failure;
      }
    }

    private void prepareTerminal(boolean guardBatchAssociation) {
      terminal =
          forcedFailureFinisher(
              snapshot,
              baseline,
              attempt,
              lifecycleFacade,
              jobStore,
              callbackInvoker,
              error,
              failure,
              guardBatchAssociation ? this::completeGuardedFailure : null,
              () -> {
                if (AttemptOutcome.classifyMiss(jobStore, snapshot.getId(), claimSeq)
                    == Miss.CANCELED) {
                  finishDeferredCancel();
                } else saveFailedHistory();
              },
              () -> {
                saveFailedHistory();
                recordDeferredFailure();
              });
    }

    private void recordDeferredFailure() {
      confirmedFailure = true;
      try {
        observabilityFacade.recordJobFailure(snapshot, failure, attemptNumber);
      } catch (Throwable notificationFailure) {
        log.warnf(
            notificationFailure, "Job %s retry landed but failure metric failed", snapshot.getId());
      }
    }
  }

  /** A local delay failure after a guarded completion reported a changed batch association. */
  private static final class InvalidGuardedDelay extends RuntimeException {
    @Serial private static final long serialVersionUID = 1L;

    InvalidGuardedDelay(Throwable cause) {
      super(cause);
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
    executionFinishLock.lock();
    try {
      if (currentExecution == null || currentExecution.getStatus() != ExecutionStatus.RUNNING) {
        return;
      }
      currentExecution.markFailed(
          errorClass, errorMessage, endedAt == null ? Instant.now() : endedAt);
      try {
        observabilityFacade.saveExecution(currentExecution);
      } catch (RuntimeException failure) {
        log.warnf(failure, "Job %s could not save deferred execution failure", job.getId());
        if (AttemptCompletions.isTransientStoreFailure(failure) && writes != null) {
          writes.retryHistory(
              job.getId(), currentExecution, observabilityFacade, executionFinishLock);
        }
      }
    } finally {
      executionFinishLock.unlock();
    }
  }

  private boolean handleNonRetryableFailure(Throwable ex, int attempt, String sanitized) {
    log.warnf(
        "Job %s failed with non-retryable exception: %s - moving directly to DLQ",
        job.getId(), ex.getClass().getName());

    return transitionToDlq(ex, attempt, sanitized);
  }

  private void handleContinuation(Instant start, Object jobResult, Duration delay) {
    if (attempt.isSuperseded()) {
      saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      return;
    }
    JobStateStore store = jobStore.capability(JobStateStore.class).orElseThrow();
    long nextCount;
    int conflicts = 0;
    int transientFailures = 0;
    boolean terminalRetry = false;
    boolean interrupted = Thread.interrupted();
    recordInterrupt(interrupted);
    long delayMs = terminalRetryBaseDelayMs;
    try {
      while (true) {
        boolean counterStoreCall = false;
        try {
          recordInterrupt(Thread.interrupted());
          counterStoreCall = true;
          var state = store.getState(job.getId(), CONTINUATION_NAMESPACE);
          counterStoreCall = false;
          if ((transientFailures > 0 || terminalRetry) && terminalRetryRevoked()) {
            saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
            return;
          }
          long count = 0;
          Long claimSeq = null;
          if (state.isPresent()) {
            try {
              Map<?, ?> decoded = payloadSerializer.deserialize(state.get().json(), Map.class);
              claimSeq = continuationClaimSeq(decoded);
              Object value = decoded == null ? null : decoded.get("count");
              if (!(value instanceof Number number)) {
                throw new IllegalArgumentException("Counter is not a number");
              }
              count =
                  number instanceof BigInteger integer
                      ? integer.longValueExact()
                      : number instanceof BigDecimal decimal
                          ? decimal.longValueExact()
                          : new BigDecimal(number.toString()).longValueExact();
              if (count < 0) {
                throw new IllegalArgumentException("Counter is negative");
              }
            } catch (RuntimeException malformed) {
              log.warnf(
                  "Job %s has a malformed continuation counter; treating it as 0", job.getId());
              count = 0;
              // A malformed count was not written by this code, so its stamp proves nothing.
              claimSeq = null;
            }
          }
          if (claimSeq != null && claimSeq.equals(expectedClaimSeq())) {
            nextCount = count;
            break;
          }
          if (count >= maxContinuations) {
            IllegalStateException failure =
                new IllegalStateException(
                    "Continuation limit "
                        + maxContinuations
                        + " reached (ratchet.execution.max-continuations)");
            String sanitized = sanitizeError(failure);
            int failedAttempt = job.getAttempts() + 1;
            boolean failed = handleNonRetryableFailure(failure, job.getAttempts(), sanitized);
            // A cancel that won the failure write counts as a cancellation only.
            if (!workerOutcome().cancelHandled()) {
              observabilityFacade.recordJobFailure(job, failure, failedAttempt);
              currentScope.failure(failure.getClass().getName(), sanitized, failedAttempt);
            }
            if (failed) {
              try {
                recordInterrupt(Thread.interrupted());
                if (!store.updateState(
                    job.getId(),
                    CONTINUATION_NAMESPACE,
                    continuationJson(0),
                    state.orElseThrow().version())) {
                  log.warnf("Job %s continuation counter reset lost a version race", job.getId());
                }
              } catch (RuntimeException resetFailure) {
                log.warnf(resetFailure, "Job %s could not reset continuation counter", job.getId());
              }
            }
            return;
          }
          String json = continuationJson(count + 1, expectedClaimSeq());
          recordInterrupt(Thread.interrupted());
          counterStoreCall = true;
          StateWriteResult result =
              state.isEmpty()
                  ? store.initState(job.getId(), CONTINUATION_NAMESPACE, json, expectedClaimSeq())
                  : store.updateState(
                      job.getId(),
                      CONTINUATION_NAMESPACE,
                      json,
                      state.get().version(),
                      expectedClaimSeq());
          counterStoreCall = false;
          if (result == StateWriteResult.UPDATED) {
            nextCount = count + 1;
            break;
          }
          if (result == StateWriteResult.SUPERSEDED) {
            markAttemptSuperseded();
            if (jobWasCanceled()) {
              // A cancel committed after the post-body check and superseded the counter write.
              handleCanceledDuringExecution(start);
            } else {
              saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
            }
            return;
          }
          if (++conflicts == 3) {
            throw new IllegalStateException(
                "Continuation counter write conflicted on all 3 attempts");
          }
        } catch (RuntimeException failure) {
          if (!counterStoreCall) throw failure;
          if (!AttemptCompletions.isTransientStoreFailure(failure)) {
            if (terminalRetryRevoked()) {
              saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
              return;
            }
            throw failure;
          }
          boolean retryInterrupted = Thread.interrupted();
          interrupted |= retryInterrupted;
          // attempt is non-null: it was dereferenced at entry, so revocation stops this loop.
          if (terminalRetryRevoked()) {
            saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
            return;
          }
          if (!terminalRetry && !retryInterrupted && ++transientFailures < TRANSIENT_STORE_TRIES) {
            try {
              counterRetrySleeper.sleep(
                  ThreadLocalRandom.current()
                      .nextInt(TRANSIENT_BACKOFF_MIN_MS, TRANSIENT_BACKOFF_MAX_MS + 1));
              if (terminalRetryRevoked()) {
                saveDeferredExecutionFailure(
                    null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
                return;
              }
              continue;
            } catch (InterruptedException sleepInterrupted) {
              interrupted = true;
              workerInterrupted = true;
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
          TerminalRetryWait wait = waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked() || terminalRetryRevoked()) {
            saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
            return;
          }
          delayMs = nextTerminalRetryDelay(delayMs);
        }
      }
      if ((transientFailures > 0 || terminalRetry) && terminalRetryRevoked()) {
        saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
        return;
      }
    } finally {
      recordInterrupt(interrupted);
    }
    final long next = nextCount;
    Instant scheduled = effective().instant().plus(delay);
    ReleaseOutcome outcome =
        rescheduleWithoutChargingAttempt(
            job.getId(),
            null,
            scheduled,
            claimAttempts,
            expectedClaimSeq(),
            () -> continuationRejected(start),
            () -> continuationLanded(next, scheduled, delay),
            this::continuationDropped);
    if (outcome == ReleaseOutcome.ACCEPTED) {
      continuationLanded(next, scheduled, delay);
    } else if (outcome == ReleaseOutcome.REJECTED) {
      return;
    } else if (outcome == ReleaseOutcome.NOT_WRITTEN) {
      saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      return;
    }
    if (jobResult != null) log.debugf("Job %s continuation return value ignored", job.getId());
    currentScope.success(Duration.between(start, effective().instant()).toMillis());
  }

  private void continuationLanded(long next, Instant scheduled, Duration delay) {
    workerOutcome().recordWrite();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(scheduled);
    job.setLastError(null);
    executionFinishLock.lock();
    try {
      if (currentExecution != null) {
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

  private void continuationRejected(Instant start) {
    if (jobWasCanceled()) {
      markAttemptSuperseded();
      handleCanceledDuringExecution(start);
    } else {
      warnRejectedOwnerWrite();
      saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
    }
  }

  private void continuationDropped() {
    saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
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
      return number instanceof BigInteger integer
          ? integer.longValueExact()
          : number instanceof BigDecimal decimal
              ? decimal.longValueExact()
              : new BigDecimal(number.toString()).longValueExact();
    } catch (RuntimeException malformed) {
      return null;
    }
  }

  private String continuationJson(long count, long claimSeq) {
    Map<String, Long> counter = new LinkedHashMap<>();
    counter.put("count", count);
    counter.put("claimSeq", claimSeq);
    return payloadSerializer.serialize(counter, ExtensionValidation.MAX_STATE_BYTES);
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

  private enum TransactionState {
    COMMITTED,
    COMMIT_UNKNOWN,
    FENCE_REJECTED,
    ROLLED_BACK
  }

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
    CircuitBreakerExceptionFilter filter =
        target
            .exceptionFilter()
            .merge(
                new CircuitBreakerExceptionFilter(
                    List.of(), List.of(TransactionalOutcomeException.class), null));
    Throwable failure = null;
    try {
      resilienceStrategy.execute(
          target.serviceName(), filter, () -> runTransactionalPayload(start, payload, outcome));
    } catch (Throwable thrown) {
      // Unwrap before inspecting exception types, including circuit-open rejection.
      failure = thrown instanceof TransactionalOutcomeException ? thrown.getCause() : thrown;
    }

    if (outcome.state == TransactionState.COMMITTED) {
      handleTransactionalSuccess(start, outcome);
      return;
    }
    if (outcome.state == TransactionState.COMMIT_UNKNOWN) {
      resolveCommitOutcome(start, outcome);
      return;
    }
    if (outcome.state == TransactionState.FENCE_REJECTED) {
      if (AttemptOutcome.classifyMiss(jobStore, job.getId(), expectedClaimSeq()) == Miss.CANCELED) {
        handleCanceledDuringExecution(start);
      } else {
        handleSupersededSuccess();
      }
      return;
    }
    if (failure == null) {
      // A custom strategy returned a fallback, but nothing committed, so the attempt still fails.
      failure =
          outcome.failure != null
              ? outcome.failure
              : new IllegalStateException(
                  "Job "
                      + job.getId()
                      + " resilience strategy returned without a committed transaction, so the"
                      + " job's work was not saved");
    }
    if (failure instanceof CircuitBreakerOpenException rejection) {
      flushStateQuietly();
      rescheduleForCircuitBreaker(job, target.serviceName(), rejection);
    } else {
      handleFailureSafely(failure);
    }
  }

  private Object runTransactionalPayload(
      Instant start, JobPayload payload, TransactionOutcome outcome) throws Exception {
    outcome.reset();
    for (int transactionAttempt = 1; ; transactionAttempt++) {
      Object result;
      try {
        result =
            jobTransaction.run(
                () -> {
                  Object value = runPayload(payload);
                  if (attempt != null && attempt.isSuperseded()) {
                    throw new CompletionRejectedException();
                  }
                  registerCommitProof(outcome);
                  SerializedJobResult serialized =
                      resultPersistenceStrategy.serialize(job.getId(), value);
                  Instant end = effective().instant();
                  TransactionalCompletion completion =
                      lifecycleFacade.completeSuccessInCurrentTransaction(
                          job,
                          serialized.json(),
                          serialized.type(),
                          start,
                          end,
                          Duration.between(start, end).toMillis(),
                          queueWaitMs(start),
                          claimAttempts);
                  outcome.serializedResult = serialized;
                  outcome.end = end;
                  outcome.completion = completion;
                  outcome.workDone = true;
                  return value;
                });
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

  private boolean sleepTransactionBackoff(int attempt) {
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
  private void recordInterrupt(boolean interrupted) {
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

  void setTerminalRetryDelays(long baseDelayMs, long maxDelayMs) {
    if (baseDelayMs <= 0 || maxDelayMs < baseDelayMs) {
      throw new IllegalArgumentException("Invalid terminal retry delays");
    }
    terminalRetryBaseDelayMs = baseDelayMs;
    terminalRetryMaxDelayMs = maxDelayMs;
  }

  private void resolveCommitOutcome(Instant start, TransactionOutcome outcome) {
    TransactionalCompletionStore store =
        jobStore.capability(TransactionalCompletionStore.class).orElseThrow();
    boolean interrupted = Thread.interrupted();
    recordInterrupt(interrupted);
    TerminalOutcome terminal = null;
    try {
      for (int readAttempt = 1; readAttempt <= 5; readAttempt++) {
        interrupted |= Thread.interrupted();
        try {
          terminal = store.terminalOutcome(job.getId(), expectedClaimSeq());
          break;
        } catch (RuntimeException readFailure) {
          if (!AttemptCompletions.isTransientStoreFailure(readFailure)
              || (readAttempt == 5 && attempt == null)) {
            log.errorf(
                readFailure,
                "Job %s commit outcome could not be resolved; leaving it for orphan recovery"
                    + " or restart",
                job.getId());
            return;
          }
          if (terminalRetryRevoked()) return;
          if (readAttempt == 5) break;
          interrupted |= Thread.interrupted();
          if (!sleepTransactionBackoff(readAttempt)) {
            interrupted = true;
            recordInterrupt(Thread.interrupted());
            if (terminalRetryRevoked()) return;
          }
        }
      }
      if (terminal == null) {
        log.warnf(
            "Job %s commit outcome remains unknown; continuing outcome reads; body will not rerun",
            job.getId());
        long delayMs = terminalRetryBaseDelayMs;
        while (terminal == null) {
          TerminalRetryWait wait = waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked()) return;
          try {
            terminal = store.terminalOutcome(job.getId(), expectedClaimSeq());
          } catch (RuntimeException readFailure) {
            interrupted |= Thread.interrupted();
            if (terminalRetryRevoked()) return;
            if (!AttemptCompletions.isTransientStoreFailure(readFailure)) {
              log.errorf(
                  readFailure,
                  "Job %s commit outcome could not be resolved; leaving it for orphan recovery"
                      + " or restart",
                  job.getId());
              return;
            }
          }
          delayMs = nextTerminalRetryDelay(delayMs);
        }
      }
    } finally {
      recordInterrupt(interrupted);
    }
    switch (terminal) {
      case COMMITTED -> handleTransactionalSuccess(start, outcome);
      case ROLLED_BACK -> handleFailureSafely(outcome.failure);
      case CANCELED -> handleCanceledDuringExecution(start);
      case SUPERSEDED -> handleSupersededSuccess();
    }
  }

  private boolean terminalRetryRevoked() {
    if (attempt == null || !attempt.isRevoked()) return false;
    log.warnf(
        "Job %s terminal retry stopped by shutdown or the watchdog; leaving it for its owner,"
            + " orphan recovery or restart",
        job.getId());
    return true;
  }

  private record TerminalRetryWait(boolean interrupted, boolean revoked) {}

  private TerminalRetryWait waitForTerminalRetry(long delayMs) {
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

  private long nextTerminalRetryDelay(long delayMs) {
    return delayMs >= terminalRetryMaxDelayMs / 2 ? terminalRetryMaxDelayMs : delayMs * 2;
  }

  private long queueWaitMs(Instant start) {
    return job.getPickedAt() != null ? Duration.between(job.getPickedAt(), start).toMillis() : 0;
  }

  private void handleSupersededSuccess() {
    markAttemptSuperseded();
    log.infof("Job %s already in terminal state, skipping success handling", job.getId());
    saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
  }

  private void handleTransactionalSuccess(Instant start, TransactionOutcome outcome) {
    workerOutcome().recordWrite();
    lifecycleFacade.runFollowups(outcome.completion);
    flushStateQuietly();
    long executionMs = Duration.between(start, outcome.end).toMillis();
    observabilityFacade.recordJobSuccess(job, executionMs);
    currentScope.success(executionMs);
    if (currentExecution != null) {
      currentExecution.markSucceeded();
      observabilityFacade.saveExecution(currentExecution);
    }
    job.setStatus(JobStatus.SUCCEEDED);
    job.setJobResult(outcome.serializedResult.json());
    job.setResultType(outcome.serializedResult.type());
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(outcome.end);
    job.setExecutionDurationMs(executionMs);
    job.setQueueWaitMs(queueWaitMs(start));
    callbackInvoker.invokeOnSuccess(job);
  }

  private void handleSuccess(Instant start, Object jobResult) {
    Instant endTime = effective().instant();
    long executionMs = Duration.between(start, endTime).toMillis();
    long queueMs =
        job.getPickedAt() != null ? Duration.between(job.getPickedAt(), start).toMillis() : 0;

    SerializedJobResult serializedResult =
        resultPersistenceStrategy.serialize(job.getId(), jobResult);
    String resultJson = serializedResult.json();
    String resultType = serializedResult.type();

    AttemptOutcome pending = workerOutcome();
    AttemptCompletions.Outcome finalizationState =
        successFinalizer.finalizeSuccess(
            job,
            resultJson,
            resultType,
            start,
            endTime,
            executionMs,
            queueMs,
            claimAttempts,
            pending);
    if (finalizationState == AttemptCompletions.Outcome.INTERRUPTED) {
      workerInterrupted = true;
      finalizationState =
          successFinalizer.finalizeMinimalSuccess(
              job,
              resultJson,
              resultType,
              start,
              endTime,
              executionMs,
              queueMs,
              true,
              claimAttempts,
              pending);
    }
    if (finalizationState == AttemptCompletions.Outcome.STUCK && attempt != null) {
      log.warnf(
          "Job %s success finalization remains stuck; continuing minimal writes; body will not"
              + " rerun",
          job.getId());
      boolean interrupted = Thread.interrupted();
      recordInterrupt(interrupted);
      long delayMs = terminalRetryBaseDelayMs;
      try {
        while (finalizationState == AttemptCompletions.Outcome.STUCK) {
          TerminalRetryWait wait = waitForTerminalRetry(delayMs);
          interrupted |= wait.interrupted();
          if (wait.revoked()) return;
          finalizationState =
              successFinalizer.finalizeMinimalSuccess(
                  job,
                  resultJson,
                  resultType,
                  start,
                  endTime,
                  executionMs,
                  queueMs,
                  claimAttempts,
                  pending);
          if (finalizationState == AttemptCompletions.Outcome.STUCK) {
            interrupted |= Thread.interrupted();
            if (terminalRetryRevoked()) return;
          }
          delayMs = nextTerminalRetryDelay(delayMs);
        }
      } finally {
        recordInterrupt(interrupted);
      }
    }
    if (finalizationState == AttemptCompletions.Outcome.TERMINAL_SKIPPED) {
      if (jobWasCanceled()) {
        handleCanceledDuringExecution(cancelStart());
        return;
      }
      markAttemptSuperseded();
      log.infof("Job %s already in terminal state, skipping success handling", job.getId());
      saveDeferredExecutionFailure(null, JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE);
      return;
    }
    if (finalizationState == AttemptCompletions.Outcome.STUCK) {
      return;
    }
    workerOutcome().recordWrite();

    observabilityFacade.recordJobSuccess(job, executionMs);
    currentScope.success(executionMs);

    if (currentExecution != null) {
      currentExecution.markSucceeded();
      observabilityFacade.saveExecution(currentExecution);
    }

    job.setStatus(JobStatus.SUCCEEDED);
    job.setJobResult(
        finalizationState == AttemptCompletions.Outcome.COMPLETED_FULL ? resultJson : null);
    job.setResultType(
        finalizationState == AttemptCompletions.Outcome.COMPLETED_FULL ? resultType : null);
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(endTime);
    job.setExecutionDurationMs(executionMs);
    job.setQueueWaitMs(queueMs);

    callbackInvoker.invokeOnSuccess(job);

    log.debugf("Job %s succeeded in %s ms", job.getId(), executionMs);
  }

  /**
   * True when this failure is the worker noticing the hard-timeout watchdog's interrupt and the
   * watchdog has claimed the job's timeout retry/finalize. Both conditions are required: the
   * interrupt narrows it to a cancel-driven failure, and the watchdog marker confirms this node's
   * own watchdog (not, say, a shutdown interrupt) owns the attempt. The marker is set before the
   * worker is interrupted, so it is already visible here.
   */
  private boolean isWatchdogOwnedInterrupt(Throwable ex) {
    if (timeoutHandler == null) {
      return false;
    }
    return isInterruption(ex) && timeoutHandler.isWatchdogCancelled(job.getId());
  }

  private static boolean isInterruption(Throwable ex) {
    return ex instanceof InterruptedException || ex.getCause() instanceof InterruptedException;
  }

  // Matches JobTimeoutException, TimeoutException, and InterruptedException at top level and
  // one cause deep — all three are produced by JobTimeoutHandler cancel paths.
  private void logIfTimeout(Throwable ex) {
    boolean wasTimeout =
        ex instanceof JobTimeoutException
            || ex instanceof TimeoutException
            || isInterruption(ex)
            || ex.getCause() instanceof JobTimeoutException
            || ex.getCause() instanceof TimeoutException;
    if (wasTimeout) {
      log.errorf(ex, "Job %s was cancelled due to timeout", job.getId());
    }
  }

  private void moveToDlq(Throwable ex, int attempt, String sanitized) {
    if (transitionToDlq(ex, attempt, sanitized)) {
      log.errorf(ex, "Job %s moved to DLQ after %s attempts", job.getId(), attempt);
    }
  }

  private boolean transitionToDlq(Throwable ex, int attempt, String sanitized) {
    if (currentExecution != null) {
      currentExecution.markFailed(ex.getClass().getName(), sanitized);
      observabilityFacade.saveExecution(currentExecution);
    }

    return completeWorkerFailure(ex, attempt, sanitized);
  }

  private boolean completeWorkerFailure(Throwable ex, int attempt, String sanitized) {
    return completeWorkerFailure(ex, attempt, sanitized, null);
  }

  private boolean completeWorkerFailure(
      Throwable ex, int attempt, String sanitized, @Nullable WorkerRetry retry) {
    job.setAttempts(attempt);
    job.setLastError(sanitized);
    boolean committed =
        retry == null
            ? lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, claimAttempts)
            : retry.completeGuardedFailure(job);
    if (committed) {
      workerOutcome().recordWrite();
      job.setStatus(JobStatus.FAILED);
      if (retry != null) retry.saveFailedHistory();
      callbackInvoker.invokeOnFailure(job, ex);
      return true;
    }
    markAttemptSuperseded();
    if (jobWasCanceled()) handleCanceledDuringExecution(cancelStart());
    else if (retry != null) retry.saveFailedHistory();
    return false;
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
        if (isInterruption(ex)) bodyThrewInterrupt = true;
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

  private void scheduleReadyJobsUpdate(long backoff) {
    if (backoff > 0) {
      observabilityFacade.scheduleDelayedJobReadyCallback(backoff);
    }
  }

  private Clock effective() {
    if (clock == null) {
      throw new IllegalStateException("JobTask clock was not initialized");
    }
    return clock;
  }

  private String sanitizeError(Throwable failure) {
    try {
      String sanitized = errorSanitizer.sanitize(failure);
      return sanitized != null ? sanitized : failure.getClass().getName();
    } catch (Throwable sanitizerError) {
      return failure.getClass().getName();
    }
  }
}
