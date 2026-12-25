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
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
import run.ratchet.api.exception.AttemptSupersededException;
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
import run.ratchet.ri.core.ResourcePermitService.PermitUse;
import run.ratchet.ri.core.TransactionalCompletion;
import run.ratchet.ri.core.internal.AttemptOutcome.Miss;
import run.ratchet.ri.core.internal.AttemptOutcome.TerminalDelivery;
import run.ratchet.ri.core.internal.AttemptRelease.ReleaseOutcome;
import run.ratchet.ri.core.internal.AttemptSuccess.TransactionState;
import run.ratchet.ri.core.internal.FinalizationAdmission.FinalizationClosed;
import run.ratchet.ri.core.internal.JobPayloadInvoker.ResilienceTarget;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.security.TargetLookup;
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
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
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
   * Delay before a job this node could not start can be claimed again. Long enough that a node that
   * cannot read the row does not claim it in a tight loop, short enough that another node, for
   * example an upgraded one, picks it up soon.
   */
  private static final Duration UNSTARTED_BACKOFF = Duration.ofSeconds(30);

  private final int maxContinuations;
  private final Duration missingTargetGrace;
  private @Nullable JobContinuation continuation;
  private boolean forgetMissingTarget;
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
  final AttemptWrites writes;
  private final Clock clock;
  private final LifecycleCallbackInvoker callbackInvoker;
  private @Nullable Attempt attempt;
  private @Nullable JobCheckpointWriter checkpointWriter;
  private volatile boolean workerInterrupted;
  // The body threw with its interrupt flag cleared. Skip retry waits and restore the flag on exit.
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
  private @Nullable AttemptHistory unmonitoredHistory;
  private TracingCollector.ExecutionScope currentScope =
      TracingCollector.NoOpExecutionScope.INSTANCE;
  // volatile: this instance is single-use today (allocated fresh per submission
  // in AttemptRunner.createTask()), but the field outlives no thread
  // hop only by that invariant. Marking it volatile makes the flag correct under
  // any future task reuse and clears SpotBugs AT_STALE_THREAD_WRITE_OF_PRIMITIVE
  // at zero behavioral cost.
  private volatile boolean permitAcquired;
  // Direct callers can run a task without attaching a monitored claim.
  private AttemptOutcome unmonitoredOutcome;
  private Instant executionStart;

  protected JobTask() {
    this.maxContinuations = 1000;
    this.missingTargetGrace = Duration.ofSeconds(3600);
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
    this.missingTargetGrace = Duration.ofSeconds(options.execution().missingTargetGraceSeconds());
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
    } catch (Throwable e) {
      // Defensive: bind() hasn't run yet, but MDC.remove() of unset keys is a safe no-op.
      UnsupportedEnvelopeVersionException upgradePending = findUpgradePending(e);
      if (isPoison(e)) {
        // Row hydration decrypted a protected surface and the decrypt failed (tampered ciphertext,
        // wrong/retired key, or an uninstalled algorithm). This is non-retryable per the DLQ
        // contract, so dead-letter the claimed RUNNING job rather than silently returning and
        // leaving it RUNNING until this node stops.
        admission().undecryptableClaim(jobId, e);
      } else if (upgradePending != null) {
        // The row carries an envelope version this node cannot read yet — written by a newer
        // Ratchet during a rolling upgrade. It is valid data, not poison, so release the claim back
        // to the pending pool with backoff (preserving the attempt count) so an already-upgraded
        // peer can drain it, rather than dead-lettering valid work.
        requeueForUpgrade(jobId, upgradePending);
      } else if (AttemptCompletions.cannotDecode(e)) {
        endOrGiveBackUnreadable(jobId, e);
      } else {
        // The job did not run, so this is not a failed attempt. Orphan recovery skips the claims of
        // a live node, so the worker has to give the claim back itself.
        log.errorf(e, "Job %s failed to load entity from database; giving its claim back", jobId);
        giveBackUnstarted(jobId, e);
      }
      releaseHoldIfAttemptEnded(jobId, claim != null ? claim.businessKey() : null);
      JobMdcContext.clear();
      // This early exit precedes the execution cleanup finally that normally restores it.
      if (workerInterrupted) Thread.currentThread().interrupt();
      EngineScheduler.rethrowOutOfMemory(e);
      return null;
    }

    PreparedAttempt prepared;
    try {
      prepared = prepare(jobId, jobEntity);
    } catch (Throwable failure) {
      try {
        if (AttemptCompletions.isTransientStoreFailure(failure)) {
          giveBackUnstarted(jobId, failure);
        } else {
          runFreshFinalization(() -> handleFailureSafely(failure));
        }
      } finally {
        try {
          releaseHoldIfAttemptEnded(jobId, jobEntity.getBusinessKey());
        } finally {
          closeStateWritersAndClearContext(failure);
          if (workerInterrupted) Thread.currentThread().interrupt();
        }
      }
      EngineScheduler.rethrowOutOfMemory(failure);
      return null;
    }
    return prepared == null ? null : runPrepared(jobId, jobEntity, prepared);
  }

  private record PreparedAttempt(ResilienceTarget target, String nodeId, @Nullable PermitUse use) {}

  /**
   * Checks the claim and binds the job context. Returns null when it has already settled the claim.
   * The caller settles the claim when this throws.
   */
  private @Nullable PreparedAttempt prepare(UUID jobId, JobEntity jobEntity) {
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
      giveBackUnstarted(jobId, e);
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
      if (checkpointWriter != null)
        checkpointWriter.onShutdown(() -> flushWritersQuietly(StateFlush.SHUTDOWN));
      attempt.attachStateFlush(() -> flushWritersQuietly(StateFlush.WATCHDOG));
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
    continuation = ContinuationBindings.continuationOf(JobContext.current());
    if (continuation != null) {
      continuation.supported(jobStore.capability(JobStateStore.class).isPresent());
      continuation.transactional(transactional);
    }

    var use =
        jobEntity.getResourceName() == null
            ? null
            : resourcePermitService.trackPermitUse(
                jobEntity.getResourceName(), jobId, expectedClaimSeq());
    return new PreparedAttempt(target, nodeId, use);
  }

  private Void runPrepared(UUID jobId, JobEntity jobEntity, PreparedAttempt prepared) {
    ResilienceTarget target = prepared.target();
    boolean transactional = target.transactional();
    String nodeId = prepared.nodeId();
    // The JobContext/MDC bound by prepare must be cleared on every exit. Open the clearing try here
    // so a throw from the startup observability calls (metrics, execution recording) cannot leak
    // this job's identity onto the pooled worker thread. The inner try owns execution-failure
    // handling; this outer try only guarantees the bound context is cleared.
    Throwable workerFailure = null;
    try (var use = prepared.use()) {
      if (jobEntity.getCallerPrincipal() != null) {
        log.debugf("Job %s created by user (present)", jobId);
      } else {
        log.debugf("Job %s created by system (no user context)", jobId);
      }

      Object jobResult;
      permitAcquired = false;
      String resilienceServiceName = target.serviceName();
      boolean beforePermit = true;
      try {
        // Gates that defer or stop the job record no execution row, start event, metric or span.
        JobStatus startStatus = jobStore.getJobStatus(jobId);
        if (cancellation().stopBeforeStart(jobId, startStatus)) return null;

        Optional<TargetLookup> missing =
            validationFacade
                .findMissingTarget(jobEntity)
                .or(() -> lifecycleFacade.findMissingConditionTarget(jobEntity));
        if (missing.isPresent() && gaveBackMissingTarget(jobId, jobEntity, missing.get())) {
          return null;
        }

        if (!resilienceStrategy.isServiceAvailable(resilienceServiceName)) {
          log.infof(
              "Job %s skipped - circuit breaker OPEN for service: %s",
              jobId, resilienceServiceName);
          rescheduleForCircuitBreaker(jobEntity, resilienceServiceName);
          return null;
        }

        // From here on, the permit and history steps settle their own transient failures.
        beforePermit = false;
        if (!tryAcquireResourcePermit()) {
          return null;
        }

        Long claimSeq = expectedClaimSeq();
        var claimAuditStore =
            attempt != null && claimSeq != null && claimSeq > 0
                ? jobStore.capability(ClaimExecutionAuditStore.class).orElse(null)
                : null;
        if (claimAuditStore == null) observabilityFacade.recordJobStart(jobEntity);

        var recording =
            new AttemptHistory.Services(jobStore, observabilityFacade, writes, claimAuditStore);
        int attemptNumber = jobEntity.getAttempts() + 1;
        try {
          if (claimAuditStore == null) {
            history().beginUntracked(recording, jobId, attemptNumber, nodeId);
          } else {
            attempt.enableClaimAudit();
            try (var permit = attempt.enterFreshFinalization()) {
              if (permit == null) return null;
              if (!history()
                  .beginTracked(
                      recording,
                      new AttemptHistory.Claim(jobId, claimSeq, nodeId, attemptNumber, effective()),
                      this::retryTransientStoreOperation,
                      this::handleCanceledDuringExecution)) return null;
            }
            if (attempt.isRevoked()) return null;
            observabilityFacade.recordJobStart(jobEntity);
          }
        } catch (Throwable executionRecordError) {
          // The body has not started, so an unavailable store must not cost an attempt. A watchdog
          // that owns the timeout ends the job itself; a release here could hide that timeout.
          if (AttemptCompletions.isTransientStoreFailure(executionRecordError)
              && (attempt == null || attempt.holdTimeoutForWorker())) {
            log.warnf(
                executionRecordError,
                "Job %s could not record its start; giving it back without charging an attempt",
                jobId);
            runFreshFinalization(
                () ->
                    releaseWithoutCharge(
                        jobId,
                        sanitizeError(executionRecordError),
                        effective().instant().plus(UNSTARTED_BACKOFF),
                        executionRecordError));
            return null;
          }
          // The execution-history write is durable state, not a metric. When it fails before the
          // payload runs, fail the job through normal failure handling so it reaches a terminal
          // state (or a policy-driven retry) instead of stranding in RUNNING until this node stops.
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
        try {
          JobPayloadInputValidator.requireResolvedTaskArguments(dispatchPayload);
        } catch (IllegalStateException unbound) {
          runFreshFinalization(() -> admission().unboundPayload(jobEntity, unbound));
          return null;
        }
        dispatchPayload = payloadInvoker.materializeArguments(dispatchPayload, payloadSerializer);

        JobPayload invocationPayload = dispatchPayload;
        // While a callback or a recurring method is still missing, a retry must not wait anew.
        forgetMissingTarget = missing.isEmpty() && jobEntity.getTargetMissingSince() != null;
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
                      clearMissingTarget();
                      return runPayload(invocationPayload);
                    }
                  });
        }

        runFreshFinalization(
            () -> {
              // The timeout covers the body, not the wait for the success write.
              if (attempt != null && (continuation == null || continuation.delay() == null)) {
                attempt.holdTimeoutForWorker();
              }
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
        if (beforePermit && AttemptOutcome.mayPassLater(t)) {
          giveBackUnstarted(jobId, t);
        } else {
          runFreshFinalization(() -> handleFailureSafely(t));
        }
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
        WorkflowScheduler.forgetConditions();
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

  AttemptHistory history() {
    if (attempt != null) return attempt.history;
    synchronized (this) {
      if (unmonitoredHistory == null) unmonitoredHistory = new AttemptHistory(null);
      return unmonitoredHistory;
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

  private enum StateFlush {
    WORKER,
    WATCHDOG,
    SHUTDOWN,
    AFTER_COMMIT
  }

  void flushStateQuietly() {
    flushWritersQuietly(StateFlush.WORKER);
  }

  private boolean ownsState(StateFlush source) {
    if (attempt.isUserCancelRequested()) return false;
    // Shutdown can drain a revoked claim while the watchdog task is queued.
    return !attempt.isSuperseded()
        || ((source == StateFlush.WATCHDOG || source == StateFlush.SHUTDOWN)
            && attempt.outcome().isWatchdogTimeoutOwner());
  }

  private void flushWritersQuietly(StateFlush source) {
    if (attempt == null || !ownsState(source)) return;
    // Each writer checks for pending state under its I/O lock.
    if (source != StateFlush.SHUTDOWN) {
      boolean first = attempt.beginFinalStateFlush();
      if (!first && source != StateFlush.WATCHDOG) return;
    }
    if (checkpointWriter != null && !flushWriter("checkpoint", checkpointWriter, source)) return;
    if (source != StateFlush.SHUTDOWN && progressWriter != null && ownsState(source))
      flushWriter("progress", progressWriter, source);
  }

  // A rejected claim also fences the other writer.
  private boolean flushWriter(String kind, FlushableState writer, StateFlush source) {
    for (int tries = 1; ; tries++) {
      // Some drivers close the connection on an interrupted thread.
      boolean interrupted = Thread.interrupted();
      try {
        writer.flushFinal();
        return true;
      } catch (AttemptSupersededException rejected) {
        return false;
      } catch (Throwable failure) {
        if (source == StateFlush.WORKER
            && !interrupted
            && tries < TRANSIENT_STORE_TRIES
            && AttemptCompletions.isTransientStoreFailure(failure)
            && waitForStateRetry(100L * tries)) continue;
        if (!ownsState(source)) return false;
        if (attempt.firstStateLoss(kind)) {
          log.warnf(failure, "Final %s flush failed for job %s", kind, getJobId());
          observabilityFacade.recordFinalStateWriteLost(kind);
        }
        return true;
      } finally {
        if (interrupted) Thread.currentThread().interrupt();
      }
    }
  }

  private boolean waitForStateRetry(long delayMs) {
    if (!canRetryState()) return false;
    try {
      retrySleeper.sleep(delayMs);
      return canRetryState();
    } catch (InterruptedException interrupted) {
      workerInterrupted = true;
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private boolean canRetryState() {
    return !workerInterrupted
        && !bodyThrewInterrupt
        && !Thread.currentThread().isInterrupted()
        && ownsState(StateFlush.WORKER)
        && attempt.finalizationOpen();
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
   * stalled. After any other load failure (a missing row, a store error) the caller gives the claim
   * back without charging an attempt.
   */
  static boolean isPoison(Throwable t) {
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable c = t; c != null && visited.add(c); c = c.getCause()) {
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
  public static UnsupportedEnvelopeVersionException findUpgradePending(Throwable t) {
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
    giveBackUnstarted(jobId, ex);
  }

  /**
   * Gives a job back whose stored data this node cannot read, so that a node running another
   * version can take it. Ends the job once nobody could read it for too long. It does not check for
   * a revoked attempt, because the watchdog cannot read the job either and so cannot end it.
   */
  private void endOrGiveBackUnreadable(UUID jobId, Throwable cause) {
    IllegalStateException wrapped =
        new IllegalStateException("The stored data of this job cannot be read", cause);
    UUID master = null;
    try {
      JobMetadata job = jobStore.findMetadataById(jobId).orElseThrow();
      master = job.getRecurringMasterId();
      if (!missingTargetGrace.isZero()) {
        Instant since = withinGraceSince(job, jobStore.getDatabaseTime());
        if (since != null) {
          if (job.getTargetMissingSince() == null) {
            log.errorf(
                wrapped,
                "Job %s cannot be read. Giving it back for up to %s",
                jobId,
                missingTargetGrace);
          } else {
            log.debugf(wrapped, "Giving unreadable job %s back again", jobId);
          }
          giveBackUnstarted(jobId, wrapped, since);
          return;
        }
      }
    } catch (Throwable failure) {
      if (EngineScheduler.outOfMemory(failure) != null
          || !AttemptCompletions.cannotDecode(failure)) {
        log.errorf(
            failure, "Cannot check how long job %s has been unreadable. Giving it back", jobId);
        giveBackUnstarted(jobId, failure);
        EngineScheduler.rethrowOutOfMemory(failure);
        return;
      }
      wrapped.addSuppressed(failure);
    }
    admission().unreadableClaim(jobId, wrapped, master);
  }

  private @Nullable Instant withinGraceSince(JobMetadata job, Instant now) {
    Instant since = Objects.requireNonNullElse(job.getTargetMissingSince(), now);
    return Duration.between(since, now).compareTo(missingTargetGrace) < 0 ? since : null;
  }

  /**
   * Gives the job back when this node lacks code it names, so that a node running another version
   * of the application can take it. Returns false once the code has been missing for too long. The
   * job then starts as usual and fails with the reason. If only a workflow condition is missing,
   * the completion handles it.
   */
  private boolean gaveBackMissingTarget(UUID jobId, JobEntity jobEntity, TargetLookup missing) {
    if (missingTargetGrace.isZero()) return false;
    Instant now = jobStore.getDatabaseTime();
    // The watchdog took the job over and ends it as a timeout. Its write can still be queued, so a
    // release here could win and hide the timeout.
    if (attempt != null && attempt.isRevoked()) return true;
    Instant since = withinGraceSince(jobEntity, now);
    if (since == null) return false;
    observabilityFacade.recordTargetMissing(jobEntity);
    String reason = missing.failure().getMessage();
    if (validationFacade.shouldWarnMissingTarget(reason)) {
      log.warnf(
          "Job %s handed back for another node: %s (first missing at %s, limit %s)",
          jobId, reason, since, missingTargetGrace);
    }
    giveBackUnstarted(jobId, missing.failure(), since);
    return true;
  }

  /** Called when the body is about to run. A circuit breaker can refuse the job until then. */
  private void clearMissingTarget() {
    if (!forgetMissingTarget) return;
    forgetMissingTarget = false;
    UUID jobId = getJobId();
    try {
      retryTransientStoreOperation(() -> jobStore.clearMissingTarget(jobId, expectedClaimSeq()));
    } catch (RuntimeException failure) {
      log.warnf(
          failure,
          "Could not clear the time since when the code of job %s was missing; a later wait for"
              + " another node may be shorter",
          jobId);
    }
  }

  /**
   * Gives back the claim of a job that has not started, without charging an attempt. It never
   * throws, so it cannot hide the failure that stopped the job. claimAttempts comes from the claim,
   * or from the job on the entity path (buffered-entity resubmission, claim == null), so a non-zero
   * persisted count is preserved.
   */
  private void giveBackUnstarted(UUID jobId, Throwable cause) {
    giveBackUnstarted(jobId, cause, null);
  }

  private void giveBackUnstarted(UUID jobId, Throwable cause, @Nullable Instant missingSince) {
    try {
      String reason = sanitizeError(cause);
      Duration delay =
          missingSince == null
              ? UNSTARTED_BACKOFF
              : UNSTARTED_BACKOFF.plusSeconds(ThreadLocalRandom.current().nextInt(11));
      Instant scheduledTime = effective().instant().plus(delay);
      int attempts = claimAttempts;
      long claimSeq = expectedClaimSeq();
      BooleanSupplier writeOverride =
          missingSince == null
              ? null
              : () ->
                  jobStore.releaseClaimForMissingTarget(
                      jobId, reason, scheduledTime, attempts, claimSeq, missingSince);
      claimRelease(
              new AttemptRelease.Request(
                  jobId, reason, scheduledTime, attempts, claimSeq, writeOverride))
          .beforeBody();
    } catch (Throwable failure) {
      log.errorf(
          failure, "Job %s could not be given back and stays RUNNING until this node stops", jobId);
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
    Instant now = effective().instant();
    Instant newScheduledTime;
    try {
      newScheduledTime = now.plusMillis(resilienceStrategy.getRetryDelay(serviceName).toMillis());
    } catch (Throwable failure) {
      // The strategy can be application code. The claim must be given back whatever it does.
      log.warnf(
          failure,
          "Job %s has no usable retry delay for service %s; using %s",
          jobEntity.getId(),
          serviceName,
          UNSTARTED_BACKOFF);
      newScheduledTime = now.plus(UNSTARTED_BACKOFF);
    }

    releaseWithoutCharge(
        jobEntity.getId(),
        "Circuit breaker OPEN for service: " + serviceName,
        newScheduledTime,
        rejection);
  }

  /** A start row whose reply was lost is closed together with the release. */
  private void releaseWithoutCharge(
      UUID jobId, String reason, Instant scheduled, Throwable failure) {
    var release =
        history()
            .noChargeRelease(
                jobId,
                reason,
                scheduled,
                claimAttempts,
                expectedClaimSeq(),
                failure.getClass().getName(),
                () -> sanitizeError(failure));
    claimRelease(release.request()).withoutCharge(release.accepted());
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
    history().cancel(job, start, effective().instant());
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

  void settleUntilLanded(
      BooleanSupplier write, Runnable accepted, Consumer<TerminalDelivery> rejected) {
    workerOutcome()
        .settleUntilLanded(
            "completion for job " + getJobId(),
            writes,
            write,
            delivery -> accepted.run(),
            rejected);
  }

  void finishCancellationAfterTerminalMiss() {
    AttemptOutcome.finishTimeoutMiss(jobStore, attempt, Miss.WRITE_MISSED);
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
            owner -> {
              if (job.getJobType() == JobExecutionType.BATCH_CHILD)
                job.setExecutionDurationMs(
                    executionStart == null
                        ? 0L
                        : Math.max(
                            0L,
                            Duration.between(executionStart, effective().instant()).toMillis()));
              return new AttemptFailure(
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
                  history(),
                  new FailureEffects());
            });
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
    public void flushState() {
      flushStateQuietly();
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

  ReleaseOutcome releaseContinuation(
      Instant scheduled, Runnable rejected, Runnable accepted, Runnable dropped) {
    long claimSeq = expectedClaimSeq();
    int attempts = claimAttempts;
    var write = history().continuationReleaseWrite(scheduled, attempts);
    if (write == null) {
      return rescheduleWithoutChargingAttempt(
          job.getId(), null, scheduled, attempts, claimSeq, rejected, accepted, dropped);
    }
    var request =
        new AttemptRelease.Request(job.getId(), null, scheduled, attempts, claimSeq, write);
    return claimRelease(request).apply(rejected, accepted, dropped);
  }

  void waitForCounterRetry() throws InterruptedException {
    counterRetrySleeper.sleep(
        ThreadLocalRandom.current()
            .nextInt(TRANSIENT_BACKOFF_MIN_MS, TRANSIENT_BACKOFF_MAX_MS + 1));
  }

  void discardExecution() {
    history().discard();
  }

  void endContinuationSpan(Instant start) {
    currentScope.success(Duration.between(start, effective().instant()).toMillis());
  }

  void publishContinuation(long next, Instant scheduled, Duration delay) {
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(scheduled);
    job.setLastError(null);
    history().succeed();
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
        // Before the transaction, so that the job's queue row is not locked while the body runs.
        clearMissingTarget();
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
    }
    // Shutdown revokes a worker past its body without interrupting it. Look again after the sleep.
    return new TerminalRetryWait(interrupted, terminalRetryRevoked());
  }

  long nextTerminalRetryDelay(long delayMs) {
    return delayMs >= terminalRetryMaxDelayMs / 2 ? terminalRetryMaxDelayMs : delayMs * 2;
  }

  /**
   * The time from when the job was last due to the start of this run, or null when the due time is
   * not known. A waiting job is due once its signal arrives. Never negative, because node clocks
   * can differ.
   */
  private @Nullable Long queueWaitMs(Instant start) {
    Instant due = job.getScheduledTime();
    if (due == null) {
      return null;
    }
    Instant signaled = job.getSignalDeliveredAt();
    if (signaled != null && signaled.isAfter(due)) {
      due = signaled;
    }
    return Math.max(0L, Duration.between(due, start).toMillis());
  }

  void handleSupersededSuccess() {
    markAttemptSuperseded();
    log.infof("Job %s already in terminal state, skipping success handling", job.getId());
    discardExecution();
  }

  void publishTransactionalSuccess(Instant start, AttemptSuccess.TransactionResult outcome) {
    lifecycleFacade.runFollowups(outcome.completion());
    // SQL success removes the running claim, so the store rejects this last progress write.
    runFreshFinalization(() -> flushWritersQuietly(StateFlush.AFTER_COMMIT));
    long executionMs = Duration.between(start, outcome.end()).toMillis();
    publishSuccess(
        start,
        outcome.end(),
        executionMs,
        queueWaitMs(start),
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
    Long queueMs = queueWaitMs(start);

    SerializedJobResult serializedResult = serializeResult(jobResult);
    if (serializedResult == null) return;
    success.returned(start, endTime, executionMs, queueMs, serializedResult, claimAttempts);
  }

  /**
   * Waits for a store or key service that is away. A value that cannot be serialized still throws.
   * Returns null when the attempt no longer owns the job.
   */
  private @Nullable SerializedJobResult serializeResult(Object jobResult) {
    long delay = terminalRetryBaseDelay();
    int failures = 0;
    while (true) {
      try {
        return Objects.requireNonNull(
            resultPersistenceStrategy.serialize(job.getId(), jobResult),
            "The result persistence strategy returned null");
      } catch (RuntimeException failure) {
        if (attempt == null || !AttemptOutcome.mayPassLater(failure)) throw failure;
        log.warnf("Job %s result serialization will retry: %s", job.getId(), failure);
        if (++failures == 2) observabilityFacade.recordSuccessFinalizationStuck(job);
        if (waitForTerminalRetry(delay).revoked() || claimEnded()) return null;
        delay = nextTerminalRetryDelay(delay);
      }
    }
  }

  /**
   * Finishes this attempt as canceled or superseded when its claim is gone. Returns false while the
   * store cannot say which of the two it was, so the caller asks again.
   */
  boolean claimEnded() {
    try {
      if (AttemptWrites.errorsAsExceptions(() -> attempt.isCurrent(jobStore))) return false;
    } catch (RuntimeException failure) {
      log.debugf(failure, "Job %s claim could not be checked", job.getId());
      return false;
    }
    return finishLostClaim();
  }

  /** Does the same for a claim that is known to be gone. */
  boolean finishLostClaim() {
    Miss miss;
    try {
      miss =
          AttemptWrites.errorsAsExceptions(
              () -> AttemptOutcome.classifyMiss(jobStore, job.getId(), expectedClaimSeq()));
    } catch (RuntimeException failure) {
      log.debugf(failure, "Job %s claim could not be checked", job.getId());
      return false;
    }
    if (miss == Miss.CANCELED) handleCanceledDuringExecution(cancelStart());
    else handleSupersededSuccess();
    return true;
  }

  void publishOrdinarySuccess(
      Instant start,
      Instant end,
      long executionMs,
      @Nullable Long queueMs,
      SerializedJobResult result) {
    publishSuccess(start, end, executionMs, queueMs, result.json(), result.type());
    log.debugf("Job %s succeeded in %s ms", job.getId(), executionMs);
  }

  private void publishSuccess(
      Instant start,
      Instant end,
      long executionMs,
      @Nullable Long queueWaitMs,
      String resultJson,
      String resultType) {
    observabilityFacade.recordJobSuccess(job, executionMs);
    currentScope.success(executionMs);
    history().succeed();
    job.setStatus(JobStatus.SUCCEEDED);
    job.setJobResult(resultJson);
    job.setResultType(resultType);
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(end);
    job.setExecutionDurationMs(executionMs);
    job.setQueueWaitMs(queueWaitMs);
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
