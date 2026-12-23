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
package run.ratchet.ri.core;

import com.cronutils.model.Cron;
import com.cronutils.model.time.ExecutionTime;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import java.io.Serializable;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.jboss.logging.Logger;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobSubmitter;
import run.ratchet.api.JobType;
import run.ratchet.api.KeyRange;
import run.ratchet.api.KeyRule;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.SerializableFunction;
import run.ratchet.api.SerializablePredicate;
import run.ratchet.api.WorkflowBranch;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.event.BatchChunkFailureEvent;
import run.ratchet.api.event.JobSignalWaitingEvent;
import run.ratchet.api.exception.DuplicateBusinessKeyException;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.PayloadTooLargeException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.api.internal.JobBuilderState;
import run.ratchet.ri.core.internal.AfterCommitActions;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.EngineScheduler;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.RecurringFireTime;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.payload.ResultArgument;
import run.ratchet.ri.payload.StoredArguments;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.CallerPrincipalResolution;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.CallerPrincipalResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.JobInvocationResolver;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.dto.PartitionGenerationWrite;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.PartitionEntity;
import run.ratchet.store.entity.PartitionOutcome;
import run.ratchet.store.entity.PartitionSetEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

/** CDI-managed persistence boundary for scheduler builders. */
@ApplicationScoped
public class DefaultJobCreationService
    implements JobSubmitter, BatchSubmitter, StreamingBatchSubmitter, RecurringJobSubmitter {

  @FunctionalInterface
  public interface StartGate {
    void requireStarted();
  }

  private StartGate startGate = () -> {};

  /** CDI supplies the gate when it creates this service, even before the startup event. */
  @Inject
  public void configureStartGate(@Nullable StartGate gate) {
    if (gate != null) startGate = gate;
  }

  private void requireStarted() {
    startGate.requireStarted();
  }

  private BooleanSupplier argumentResolverAvailable = () -> false;
  private PartitionService partitionService;
  private WorkflowScheduler workflowScheduler;
  private Predicate<UUID> cancelJob;

  /** Connects the same system cancellation path used by recovery. */
  public void configureCancellation(WorkflowScheduler workflows, Predicate<UUID> cancelJob) {
    this.workflowScheduler = workflows;
    this.cancelJob = cancelJob;
  }

  /** Connects partition generation support. */
  @Inject
  public void configurePartitions(PartitionService service) {
    this.partitionService = service;
  }

  /**
   * Tells submission whether a {@link PreExecutionArgResolver} may repair a job's arguments before
   * a worker restores them. Submission asks each time, because looking the resolver up earlier
   * could create a cycle when it uses the scheduler.
   */
  public void configureArgumentResolver(BooleanSupplier available) {
    this.argumentResolverAvailable = available;
  }

  private static final Logger log = Logger.getLogger(DefaultJobCreationService.class);
  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private final JobCrudStore jobCrudStore;
  private final JobBulkStore jobBulkStore;
  private final BatchStore batchStore;
  private final BatchService batchService;
  private final TagStore tagStore;
  private final WorkflowConditionStore workflowConditionStore;
  private final RecurringJobStore recurringJobStore;
  private final JobWakeupService wakeupService;
  private final RecurringScheduler recurringScheduler;
  private final JobInvocationResolver jobInvocationResolver;
  private final JobPayloadInputValidator payloadValidator;
  private final CallerPrincipalProvider callerPrincipalProvider;
  private final CallerPrincipalResolver callerPrincipalResolver;
  private final TracingCollector tracingCollector;
  private final JobAuthorizationPolicy authorizationPolicy;
  private final ClassPolicy classPolicy;
  private final JobPayloadInvoker payloadInvoker;
  private volatile Boolean transactionalCompletionAvailable;
  private final InternalEventPublisher eventPublisher;
  private final ErrorSanitizer errorSanitizer;
  private final MetricsCollector metricsCollector;
  private final Clock clock;
  private final boolean signalCapabilityAvailable;
  private final ResourcePermitStore resourcePermitStore;

  private final AfterCommitRegistrar afterCommitRegistrar;
  private final BatchCompletionTransaction conflictResolutionTransaction;

  protected DefaultJobCreationService() {
    this.jobCrudStore = null;
    this.jobBulkStore = null;
    this.batchStore = null;
    this.batchService = null;
    this.tagStore = null;
    this.workflowConditionStore = null;
    this.recurringJobStore = null;
    this.wakeupService = null;
    this.recurringScheduler = null;
    this.jobInvocationResolver = null;
    this.payloadValidator = null;
    this.callerPrincipalProvider = null;
    this.callerPrincipalResolver = null;
    this.tracingCollector = null;
    this.authorizationPolicy = null;
    this.classPolicy = null;
    this.payloadInvoker = null;
    this.eventPublisher = null;
    this.errorSanitizer = null;
    this.metricsCollector = null;
    this.clock = null;
    this.afterCommitRegistrar = null;
    this.conflictResolutionTransaction = null;
    this.signalCapabilityAvailable = false;
    this.resourcePermitStore = null;
  }

  @Inject
  public DefaultJobCreationService(
      BatchService batchService,
      JobCrudStore jobCrudStore,
      JobBulkStore jobBulkStore,
      Instance<BatchStore> batchStore,
      TagStore tagStore,
      Instance<WorkflowConditionStore> workflowConditionStore,
      Instance<RecurringJobStore> recurringJobStore,
      Instance<SignalStore> signalStore,
      Instance<ResourcePermitStore> resourcePermitStore,
      Instance<TransactionalCompletionStore> transactionalCompletionStore,
      Instance<PreExecutionArgResolver> argResolver,
      WorkflowScheduler workflows,
      Instance<DefaultJobSchedulerService> scheduler,
      JobWakeupService wakeupService,
      RecurringScheduler recurringScheduler,
      JobInvocationResolver jobInvocationResolver,
      JobPayloadInputValidator payloadValidator,
      CallerPrincipalProvider callerPrincipalProvider,
      TracingCollector tracingCollector,
      JobAuthorizationPolicy authorizationPolicy,
      ClassPolicy classPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock,
      RatchetOptions options,
      AfterCommitRegistrar afterCommitRegistrar,
      ErrorSanitizer errorSanitizer,
      BatchCompletionTransaction conflictResolutionTransaction) {
    this(
        batchService,
        jobCrudStore,
        jobBulkStore,
        batchStore.isResolvable() ? batchStore.get() : null,
        tagStore,
        workflowConditionStore.isResolvable() ? workflowConditionStore.get() : null,
        recurringJobStore.isResolvable() ? recurringJobStore.get() : null,
        wakeupService,
        recurringScheduler,
        jobInvocationResolver,
        payloadValidator,
        callerPrincipalProvider,
        tracingCollector,
        authorizationPolicy,
        classPolicy,
        eventPublisher,
        metricsCollector,
        clock,
        signalStore.isResolvable(),
        resourcePermitStore.isResolvable() ? resourcePermitStore.get() : null,
        options != null ? options.callerPrincipalResolver() : null,
        afterCommitRegistrar,
        errorSanitizer,
        conflictResolutionTransaction);
    this.transactionalCompletionAvailable = transactionalCompletionStore.isResolvable();
    configureArgumentResolver(argResolver::isResolvable);
    configureCancellation(workflows, id -> scheduler.get().cancelJobAsSystem(id));
  }

  public DefaultJobCreationService(
      BatchService batchService,
      JobCrudStore jobCrudStore,
      JobBulkStore jobBulkStore,
      BatchStore batchStore,
      TagStore tagStore,
      WorkflowConditionStore workflowConditionStore,
      RecurringJobStore recurringJobStore,
      JobWakeupService wakeupService,
      RecurringScheduler recurringScheduler,
      JobInvocationResolver jobInvocationResolver,
      JobPayloadInputValidator payloadValidator,
      CallerPrincipalProvider callerPrincipalProvider,
      TracingCollector tracingCollector,
      JobAuthorizationPolicy authorizationPolicy,
      ClassPolicy classPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock,
      boolean signalCapabilityAvailable,
      ResourcePermitStore resourcePermitStore,
      CallerPrincipalResolver callerPrincipalResolver,
      AfterCommitRegistrar afterCommitRegistrar,
      ErrorSanitizer errorSanitizer) {
    this(
        batchService,
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        wakeupService,
        recurringScheduler,
        jobInvocationResolver,
        payloadValidator,
        callerPrincipalProvider,
        tracingCollector,
        authorizationPolicy,
        classPolicy,
        eventPublisher,
        metricsCollector,
        clock,
        signalCapabilityAvailable,
        resourcePermitStore,
        callerPrincipalResolver,
        afterCommitRegistrar,
        errorSanitizer,
        null);
  }

  /** Creates the service with the container-managed helper used for conflict-resolution reads. */
  public DefaultJobCreationService(
      BatchService batchService,
      JobCrudStore jobCrudStore,
      JobBulkStore jobBulkStore,
      BatchStore batchStore,
      TagStore tagStore,
      WorkflowConditionStore workflowConditionStore,
      RecurringJobStore recurringJobStore,
      JobWakeupService wakeupService,
      RecurringScheduler recurringScheduler,
      JobInvocationResolver jobInvocationResolver,
      JobPayloadInputValidator payloadValidator,
      CallerPrincipalProvider callerPrincipalProvider,
      TracingCollector tracingCollector,
      JobAuthorizationPolicy authorizationPolicy,
      ClassPolicy classPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock,
      boolean signalCapabilityAvailable,
      ResourcePermitStore resourcePermitStore,
      CallerPrincipalResolver callerPrincipalResolver,
      AfterCommitRegistrar afterCommitRegistrar,
      ErrorSanitizer errorSanitizer,
      BatchCompletionTransaction conflictResolutionTransaction) {
    this.jobCrudStore = jobCrudStore;
    this.jobBulkStore = jobBulkStore;
    this.batchStore = batchStore;
    this.batchService = batchService;
    this.tagStore = tagStore;
    this.workflowConditionStore = workflowConditionStore;
    this.recurringJobStore = recurringJobStore;
    this.wakeupService = wakeupService;
    this.recurringScheduler = recurringScheduler;
    this.jobInvocationResolver = jobInvocationResolver;
    this.payloadValidator = payloadValidator;
    this.callerPrincipalProvider = callerPrincipalProvider;
    this.callerPrincipalResolver = callerPrincipalResolver;
    this.tracingCollector = tracingCollector;
    this.authorizationPolicy = authorizationPolicy;
    this.classPolicy = classPolicy;
    this.payloadInvoker = new JobPayloadInvoker(null, classPolicy);
    this.eventPublisher = eventPublisher;
    this.errorSanitizer = errorSanitizer;
    this.metricsCollector = metricsCollector;
    this.clock = clock;
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.conflictResolutionTransaction = conflictResolutionTransaction;
    this.signalCapabilityAvailable = signalCapabilityAvailable;
    this.resourcePermitStore = resourcePermitStore;
  }

  /**
   * A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @implSpec Transaction attribute: REQUIRED. A caller transaction is joined; otherwise the
   *     container starts one for the submission. Its own duplicate business and idempotency keys
   *     leave the caller's transaction usable. An idempotency race resolves the original handle in
   *     a new transaction when the conflict-resolution helper is available. If that lookup fails
   *     after a business-key conflict, submission throws RatchetTransientStoreException and the
   *     caller's transaction becomes rollback-only. A missing resource limit is thrown before any
   *     write and leaves the caller's transaction usable. A missing limit raised by other work
   *     inside the submission, such as a nested submit from a stream, is rethrown as {@link
   *     IllegalStateException} with the original as its cause, so the transaction rolls back.
   */
  @Override
  @Transactional(
      dontRollbackOn = {
        DuplicateBusinessKeyException.class,
        DuplicateIdempotencyKeyException.class,
        ResourceNotConfiguredException.class
      })
  public JobHandle submit(JobBuilder builder) {
    requireStarted();
    JOB_PAYLOAD_CONVERTER.beginPreparationScope();
    try {
      return submitPrepared(builder);
    } catch (OwnSubmissionCheckFailure own) {
      throw ownSubmissionFailure(own);
    } catch (DuplicateBusinessKeyException | DuplicateIdempotencyKeyException nested) {
      throw nestedDuplicateFailure(nested);
    } catch (ResourceNotConfiguredException nested) {
      throw nestedLimitFailure(nested);
    } finally {
      JOB_PAYLOAD_CONVERTER.endPreparationScope();
    }
  }

  private JobHandle submitPrepared(JobBuilder builder) {
    JobBuilderState state = (JobBuilderState) builder;
    String idempotencyKey = state.idempotencyKey();
    Optional<UUID> existingByKey = jobCrudStore.findOriginalJobIdByIdempotencyKey(idempotencyKey);
    if (existingByKey.isPresent()) {
      UUID existingId = existingByKey.get();
      log.debugf(
          "Duplicate idempotency key '%s', returning existing job %s", idempotencyKey, existingId);
      return () -> existingId;
    }

    String businessKey = state.businessKey();
    if (businessKey != null) {
      Optional<BusinessKeyHolder> holder = jobCrudStore.findBusinessKeyHolder(businessKey);
      if (holder.isPresent()) {
        return resolveBusinessKeyHolder(holder.get(), businessKey, idempotencyKey);
      }
    }

    String resourceName = builder.resourceName();
    requireResourcePermitCapability(resourceName, "Job declares resource");
    requireResourceLimit(resourceName);

    JobPayload payload = payload(builder.task());
    List<JobPayload> chainPayloads = new ArrayList<>();
    JobPayload previous = payload;
    for (var task : state.chainTasks()) {
      previous = followUpPayload(task, previous);
      chainPayloads.add(previous);
    }
    List<BranchPayloads> branches =
        prepareWorkflowBranches(builder.workflowBranches(), null, payload);

    String signalKey = state.awaitSignalKey();
    boolean isSignalWaiting = signalKey != null;
    if (isSignalWaiting && !signalCapabilityAvailable) {
      // Refuse to persist a WAITING job that could never be delivered or timed out, since signal
      // delivery and the timeout scanner both require the SignalStore capability.
      throw new UnsupportedOperationException(
          "Signal-waiting job creation requires a store advertising the SignalStore capability");
    }
    Duration signalTimeout = isSignalWaiting ? state.awaitSignalTimeout() : null;
    Instant now = effective().instant();

    JobOptions opts = builder.opts();
    String callerPrincipal = resolveCallerPrincipal();
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setStatus(isSignalWaiting ? JobStatus.WAITING : JobStatus.PENDING);
    job.setPriority(opts.priority());
    // Nontransactional stores expose the parent before its dependants and conditions exist.
    boolean hasChildren = !chainPayloads.isEmpty() || !branches.isEmpty();
    Instant scheduledTime = now.plus(state.delay());
    job.setScheduledTime(hasChildren ? ChainScheduler.CHAIN_LOCK_TIME : scheduledTime);
    job.setPayload(payload);
    if (isSignalWaiting) {
      job.setSignalKey(signalKey);
      job.setSignalTimeout(now.plus(signalTimeout));
    }
    job.setIdempotencyKey(idempotencyKey);
    job.setBusinessKey(businessKey);
    job.setResourceName(resourceName);
    job.setExecutionTarget(state.executionTarget());
    // Per-job opt-in from withEncryptedPayload(). The store write derives the actual
    // encrypted-or-not decision (global switch OR this flag) and the encryption_key_id column.
    job.setEncryptedPayload(state.encryptedPayload());
    if (builder.onSuccess() != null) {
      job.setOnSuccessPayload(runtimePayload(builder.onSuccess()));
    }
    if (state.onFailure() != null) {
      job.setOnFailurePayload(runtimePayload(state.onFailure()));
    }
    stampCallerPrincipal(job, callerPrincipal);
    captureTraceContext(job);
    applyOptions(job, opts);
    if (!builder.params().isEmpty()) {
      job.setParams(builder.params());
    }
    checkCreateAuthorization(job);

    JobEntity saved;
    try {
      saved = createJob(job);
    } catch (DuplicateIdempotencyKeyException e) {
      return resolveIdempotencyConflict(idempotencyKey, e);
    } catch (BusinessKeyReservationConflictException e) {
      if (state.hasExplicitIdempotencyKey()) {
        Optional<UUID> original;
        try {
          original = findOriginalInFreshTransaction(idempotencyKey);
        } catch (RuntimeException lookupFailure) {
          // The holder's idempotency key is unknown, so neither duplicate exception applies.
          // A fresh submission can resolve it.
          RatchetTransientStoreException failure =
              lookupFailure instanceof RatchetTransientStoreException transientFailure
                  ? transientFailure
                  : new RatchetTransientStoreException(
                      "Could not resolve the business key conflict for '" + businessKey + "'",
                      lookupFailure);
          failure.addSuppressed(e);
          throw failure;
        }
        if (original.isPresent()) {
          UUID originalId = original.get();
          return () -> originalId;
        }
      }
      throw new OwnSubmissionCheckFailure(
          new DuplicateBusinessKeyException(
              businessKey, "Active job already exists with business key '" + businessKey + "'", e));
    }
    UUID jobId = saved.getId();

    try {
      List<String> tags = builder.tags();
      if (!tags.isEmpty()) {
        tagStore.insertTags(jobId, tags);
      }

      if (!chainPayloads.isEmpty()) {
        createChainSteps(
            jobId,
            chainPayloads,
            opts,
            state.executionTarget(),
            state.encryptedPayload(),
            callerPrincipal);
      }

      if (!branches.isEmpty()) {
        workflowBranches(
                jobId,
                branches,
                opts,
                state.executionTarget(),
                saved.isEncryptedPayload(),
                callerPrincipal)
            .forEachOrdered(this::persistWorkflowBranch);
      }
      if (hasChildren) {
        releaseParent(saved, scheduledTime);
      }
    } catch (RuntimeException | Error failure) {
      EngineScheduler.rethrowOutOfMemory(failure);
      try {
        if (hasChildren) {
          workflowScheduler.cancelChain(saved);
        }
        cancelJob.test(jobId);
      } catch (RuntimeException | Error cleanup) {
        EngineScheduler.rethrowOutOfMemory(cleanup);
        if (cleanup != failure) {
          failure.addSuppressed(cleanup);
        }
      }
      throw failure;
    }

    // Publish after the last write: a failed registration throws, and a store whose writes do not
    // join the transaction (MongoDB) would keep a job without its tags, steps or branches.
    if (isSignalWaiting && eventPublisher != null) {
      publishSignalWaitingEvent(saved, signalKey, signalTimeout);
    }
    if (isSignalWaiting && metricsCollector != null) {
      metricsCollector.signalWaiting(jobId, saved.getPublicJobType(), signalKey);
    }

    // A negative delay is already due, so it must not wait for the next idle poll.
    boolean alreadyDue = state.delay().compareTo(Duration.ZERO) <= 0;
    boolean shouldWakeup =
        builder.isImmediate() || opts.priority() == JobPriority.CRITICAL || alreadyDue;
    if (shouldWakeup) {
      wakeupService.notify(opts.priority(), true, state.executionTarget());
    }

    log.debugf("Job submitted (id=%s, type=SINGLE, delay=%s)", jobId, state.delay());
    return () -> jobId;
  }

  private Optional<UUID> findOriginalInFreshTransaction(String key) {
    // A fresh transaction sees the winner outside a MySQL REPEATABLE READ snapshot.
    return conflictResolutionTransaction != null
        ? conflictResolutionTransaction.complete(
            () -> jobCrudStore.findOriginalJobIdByIdempotencyKey(key))
        : jobCrudStore.findOriginalJobIdByIdempotencyKey(key);
  }

  private JobHandle resolveIdempotencyConflict(
      String key, DuplicateIdempotencyKeyException conflict) {
    Optional<UUID> original;
    try {
      original = findOriginalInFreshTransaction(key);
    } catch (RuntimeException lookupFailure) {
      conflict.addSuppressed(lookupFailure);
      throw new OwnSubmissionCheckFailure(conflict);
    }
    UUID originalId = original.orElseThrow(() -> new OwnSubmissionCheckFailure(conflict));
    return () -> originalId;
  }

  private JobHandle resolveBusinessKeyHolder(
      BusinessKeyHolder holder, String businessKey, String idempotencyKey) {
    UUID holderId = holder.id();
    // A racer can commit after the first lookup. A permanent unique idempotency key maps to
    // the holder exactly when both submissions use the same key.
    if (jobCrudStore
        .findOriginalJobIdByIdempotencyKey(idempotencyKey)
        .filter(holderId::equals)
        .isPresent()) {
      log.debugf(
          "Duplicate idempotency key '%s', returning existing job %s", idempotencyKey, holderId);
      return () -> holderId;
    }
    // A key held by a canceled job is this submission's own duplicate, like an active holder.
    throw new OwnSubmissionCheckFailure(
        new DuplicateBusinessKeyException(
            businessKey, businessKeyConflictMessage(businessKey, holder)));
  }

  private static String businessKeyConflictMessage(String businessKey, BusinessKeyHolder holder) {
    if (holder.status() == JobStatus.CANCELED) {
      return "Business key '"
          + businessKey
          + "' is held by canceled job "
          + holder.id()
          + " until its running body ends";
    }
    return "Active job already exists with business key '"
        + businessKey
        + "' (jobId="
        + holder.id()
        + ")";
  }

  /**
   * A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @implSpec Transaction attribute: REQUIRED. A caller transaction is joined; otherwise the
   *     container starts one for the batch submission. A batch-parent idempotency race returns the
   *     original handle without marking the caller transaction rollback-only. A missing resource
   *     limit is thrown before any write and leaves the caller's transaction usable. A missing
   *     limit raised by other work inside the submission, such as a nested submit from a stream, is
   *     rethrown as {@link IllegalStateException} with the original as its cause, so the
   *     transaction rolls back.
   */
  @Override
  @Transactional(
      dontRollbackOn = {
        DuplicateIdempotencyKeyException.class,
        ResourceNotConfiguredException.class
      })
  public JobHandle submit(DefaultBatchBuilder builder) {
    requireStarted();
    JOB_PAYLOAD_CONVERTER.beginPreparationScope();
    try {
      return submitPrepared(builder);
    } catch (OwnSubmissionCheckFailure own) {
      throw ownSubmissionFailure(own);
    } catch (DuplicateBusinessKeyException | DuplicateIdempotencyKeyException nested) {
      throw nestedDuplicateFailure(nested);
    } catch (ResourceNotConfiguredException nested) {
      throw nestedLimitFailure(nested);
    } finally {
      JOB_PAYLOAD_CONVERTER.endPreparationScope();
    }
  }

  private JobHandle submitPrepared(DefaultBatchBuilder builder) {
    String idempotencyKey = builder.idempotencyKey();
    if (idempotencyKey != null) {
      Optional<UUID> existingByKey = jobCrudStore.findOriginalJobIdByIdempotencyKey(idempotencyKey);
      if (existingByKey.isPresent()) {
        UUID existingId = existingByKey.get();
        log.debugf(
            "Duplicate idempotency key '%s', returning existing job %s",
            idempotencyKey, existingId);
        return () -> existingId;
      }
    }
    requireBatchCapability();
    requireResourcePermitCapability(builder.childResourceName(), "Batch declares child resource");
    requireResourceLimit(builder.childResourceName());
    if (builder.partitionKey() != null) return submitPartitions(builder);
    if (builder.reducer() != null) {
      builder.reducer().validate(classPolicy, PayloadSerializerHolder.get());
      validateReducingChildren(builder);
    }
    List<JobPayload> childPayloads =
        builder.children().stream()
            .map(child -> validateRunnable(JobPayloadFactory.requireTaskArguments(child.payload())))
            .toList();
    JobPayload progressPayload =
        builder.progressHook() == null ? null : progressPayload(builder.progressHook());
    List<BranchPayloads> branches =
        prepareWorkflowBranches(
            builder.workflowBranches(),
            builder.reducer() == null ? null : builder.reducer().successBranch());
    String callerPrincipal = resolveCallerPrincipal();
    JobEntity parent = newBatchParent(callerPrincipal, idempotencyKey);
    UUID parentId = UuidV7Factory.create();
    parent.setId(parentId);
    parent.setExecutionTarget(builder.executionTarget());
    checkCreateAuthorization(parent);

    BatchEntity batch = new BatchEntity();
    batch.setId(parentId);
    if (builder.reducer() != null) {
      batch.setReducer(
          PayloadEncryptor.encryptJsonColumn(
              builder.reducer().json(PayloadSerializerHolder.get()),
              EncryptionHolder.encryptionActiveFor(parent.isEncryptedPayload()),
              EncryptionTarget.rowBound(ProtectedSurface.BATCH_REDUCER, parentId)));
    }
    batch.setTotalItems(builder.children().size());
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    if (builder.progressHook() != null) {
      batch.setProgressHook(progressPayload);
    }

    List<JobEntity> childJobs = new ArrayList<>(builder.children().size());
    for (JobPayload childPayload : childPayloads) {
      JobEntity childJob = new JobEntity();
      childJob.setJobType(JobExecutionType.BATCH_CHILD);
      childJob.setStatus(JobStatus.PENDING);
      childJob.setPriority(JobPriority.NORMAL);
      childJob.setScheduledTime(effective().instant());
      childJob.setPayload(childPayload);
      childJob.setIdempotencyKey(UUID.randomUUID().toString());
      childJob.setDependsOn(parentId);
      childJob.setExecutionTarget(builder.executionTarget());
      childJob.setResourceName(builder.childResourceName());
      applyOptions(childJob, builder.childOptions());
      stampCallerPrincipal(childJob, callerPrincipal);
      checkCreateAuthorization(childJob);
      childJobs.add(childJob);
    }
    List<PreparedWorkflowBranch> callbacks =
        workflowBranches(
                parentId,
                branches,
                builder.callbackOptions(),
                builder.executionTarget(),
                parent.isEncryptedPayload(),
                callerPrincipal)
            .toList();

    boolean stored;
    try {
      stored = createBatch(parent, batch, callbacks, childJobs);
      if (!stored) {
        createJob(parent);
      }
    } catch (DuplicateIdempotencyKeyException e) {
      return resolveIdempotencyConflict(parent.getIdempotencyKey(), e);
    }
    if (!stored) {
      saveBatch(batch);
      callbacks.forEach(this::persistWorkflowBranch);
      if (!childJobs.isEmpty()) {
        bulkInsertJobs(childJobs);
      }
    }

    if (childJobs.isEmpty()) {
      if (batchService.completeEmptyBatch(parentId, batch)) {
        wakeupService.notify(JobPriority.NORMAL, true, builder.executionTarget());
      }
      log.infof(
          "Batch '%s' submitted with 0 children — completed immediately (id=%s)",
          builder.name(), parentId);
      return () -> parentId;
    }

    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_PARENT,
        JobPriority.NORMAL,
        Duration.ZERO,
        builder.executionTarget());

    log.infof(
        "Batch '%s' submitted with %s children (id=%s)",
        builder.name(), builder.children().size(), parentId);
    return () -> parentId;
  }

  @Override
  public int maxPartitions() {
    return partitionService == null ? Integer.MAX_VALUE : partitionService.maxPartitions();
  }

  private JobHandle submitPartitions(DefaultBatchBuilder builder) {
    PartitionStore partitions = partitionService == null ? null : partitionService.store();
    if (partitions == null)
      throw new UnsupportedOperationException(
          "Partitioned batches require a store advertising the PartitionStore capability");
    if (builder.reducer() != null)
      throw new IllegalStateException("Partitions cannot reduce results");
    if (!builder.reopened().isEmpty() && builder.idempotencyKey() == null)
      throw new IllegalStateException("Reopening partitions requires an idempotency key");
    if (builder.partitions().size() > partitionService.maxPartitions())
      throw new IllegalArgumentException("Too many partitions");
    if (builder.name() == null || builder.name().isBlank() || builder.name().length() > 255)
      throw new IllegalArgumentException("Partition set name must contain 1 to 255 characters");
    requireWorkflowConditionCapability(builder.workflowBranches());
    String caller = resolveCallerPrincipal();
    Instant now = effective().instant();
    UUID parentId = UuidV7Factory.create();
    PartitionSetEntity set = partitions.findPartitionSet(builder.partitionKey()).orElse(null);
    Integer expectedVersion = null;
    List<PartitionEntity> rows = new ArrayList<>();
    if (set == null) {
      if (!builder.reopened().isEmpty())
        throw new IllegalArgumentException("Cannot reopen a new partition set");
      set = new PartitionSetEntity();
      set.setSetId(UuidV7Factory.create());
      set.setSetKey(builder.partitionKey());
      set.setName(builder.name());
      set.setPartitionCount(builder.partitions().size());
      set.setLatestGeneration(1);
      set.setSealedGeneration(0);
      set.setCreatedAt(now);
      set.setOwnerPrincipal(caller);
      for (int index = 0; index < builder.partitions().size(); index++) {
        KeyRange range = builder.partitions().get(index);
        PartitionEntity row = new PartitionEntity();
        row.setSetId(set.getSetId());
        row.setPartitionIndex(index);
        row.setRangeFrom(range.from());
        row.setRangeTo(range.to());
        rows.add(row);
      }
    } else {
      if (authorizationPolicy != null)
        authorizationPolicy.checkRetry(set.getLatestBatchId(), set.getOwnerPrincipal(), caller);
      List<PartitionEntity> stored = new ArrayList<>();
      int after = -1;
      while (true) {
        List<PartitionEntity> page = partitions.findPartitions(set.getSetId(), after, 500);
        if (page.isEmpty()) break;
        stored.addAll(page);
        after = page.get(page.size() - 1).getPartitionIndex();
      }
      if (stored.size() != builder.partitions().size())
        throw new IllegalArgumentException("Partition ranges changed");
      for (int index = 0; index < stored.size(); index++) {
        var row = stored.get(index);
        var range = builder.partitions().get(index);
        if (row.getPartitionIndex() != index
            || row.getRangeFrom() != range.from()
            || row.getRangeTo() != range.to())
          throw new IllegalArgumentException("Partition ranges changed");
      }
      if (set.getSealedGeneration() < set.getLatestGeneration()) {
        var snapshot = partitionService.sealForSubmission(set);
        set = snapshot.set();
        if (set.getSealedGeneration() < set.getLatestGeneration()) {
          if (!builder.reopened().isEmpty())
            throw new IllegalStateException(
                "the previous generation of partition set '"
                    + builder.partitionKey()
                    + "' is still running");
          UUID latest = set.getLatestBatchId();
          return () -> latest;
        }
        // Use the fresh transaction's rows even under MySQL REPEATABLE READ.
        stored.clear();
        stored.addAll(snapshot.rows());
      }
      for (var row : stored) {
        boolean reopen = builder.reopened().contains(row.getPartitionIndex());
        if (row.getOutcome() != PartitionOutcome.SUCCEEDED || reopen) {
          if (reopen) row.setCheckpoint(null);
          rows.add(row);
        }
      }
      if (rows.isEmpty()) {
        UUID latest = set.getLatestBatchId();
        return () -> latest;
      }
      expectedVersion = set.getVersion();
      set.setLatestGeneration(set.getLatestGeneration() + 1);
    }
    set.setLatestBatchId(parentId);
    set.setGenerationStartedAt(now);
    set.setUpdatedAt(now);
    for (var row : rows) {
      row.setGeneration(set.getLatestGeneration());
      row.setChildJobId(UuidV7Factory.create());
      row.setOutcome(null);
      row.setLastError(null);
    }
    JobEntity parent = newBatchParent(caller, builder.idempotencyKey());
    parent.setId(parentId);
    parent.setExecutionTarget(builder.executionTarget());
    checkCreateAuthorization(parent);
    BatchEntity batch = new BatchEntity();
    batch.setId(parentId);
    batch.setPartitionSetId(set.getSetId());
    batch.setGeneration(set.getLatestGeneration());
    batch.setTotalItems(rows.size());
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    if (builder.progressHook() != null)
      batch.setProgressHook(progressPayload(builder.progressHook()));
    requireBulkStore();
    List<JobEntity> children = new ArrayList<>();
    for (var row : rows) {
      JobEntity child = new JobEntity();
      child.setId(row.getChildJobId());
      child.setJobType(JobExecutionType.BATCH_CHILD);
      child.setStatus(JobStatus.PENDING);
      child.setPriority(JobPriority.NORMAL);
      child.setScheduledTime(now);
      child.setPayload(
          validateRunnable(
              builder.partitionPayload(new KeyRange(row.getRangeFrom(), row.getRangeTo()))));
      child.setIdempotencyKey(UUID.randomUUID().toString());
      child.setDependsOn(parentId);
      child.setExecutionTarget(builder.executionTarget());
      child.setResourceName(builder.childResourceName());
      applyOptions(child, builder.childOptions());
      stampCallerPrincipal(child, caller);
      checkCreateAuthorization(child);
      children.add(child);
    }
    List<BranchPayloads> branchPayloads = prepareWorkflowBranches(builder.workflowBranches(), null);
    List<PreparedWorkflowBranch> branches =
        workflowBranches(
                parentId,
                branchPayloads,
                builder.callbackOptions(),
                builder.executionTarget(),
                parent.isEncryptedPayload(),
                caller)
            .toList();
    try {
      if (!partitions.createOrAdvance(
          new PartitionGenerationWrite(set, expectedVersion, rows, parent, batch)))
        throw new IllegalStateException(
            "Partition set '" + builder.partitionKey() + "' was submitted concurrently; retry");
    } catch (DuplicateIdempotencyKeyException e) {
      return resolveIdempotencyConflict(parent.getIdempotencyKey(), e);
    }
    try {
      for (PreparedWorkflowBranch branch : branches) {
        persistWorkflowBranch(branch);
      }
      bulkInsertJobs(children);
    } catch (RuntimeException | Error failure) {
      try {
        partitionService.cancelGeneration(parentId);
      } catch (RuntimeException | Error cancellationFailure) {
        if (cancellationFailure != failure) {
          failure.addSuppressed(cancellationFailure);
        }
      }
      throw failure;
    }
    // Once all children exist, the sweep's count < totalItems check cannot fire.
    // Every callback was written before the children, so cancellation finds them all.
    // A failure from here on leaves the complete generation running. If the parent was
    // canceled, the sweep runs the same cleanup before it seals the generation.
    if (jobCrudStore.getJobStatus(parentId) == JobStatus.CANCELED) {
      batchService.cancelBatch(parent);
      log.warnf("Canceled late partition writes for parent %s in set %s", parentId, set.getSetId());
    }
    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_PARENT,
        JobPriority.NORMAL,
        Duration.ZERO,
        builder.executionTarget());
    return () -> parentId;
  }

  /**
   * A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @implSpec Transaction attribute: REQUIRED. A caller transaction is joined; otherwise the
   *     container starts one for the streaming batch submission. An idempotency race returns the
   *     original handle and closes the stream without marking the caller transaction rollback-only.
   *     A missing resource limit is thrown before any write and leaves the caller's transaction
   *     usable. If closing the stream fails after that check, the submit throws {@link
   *     IllegalStateException} with the missing-limit exception as its cause and the close failure
   *     suppressed on it, and the transaction rolls back, because the close handler may have
   *     written. A missing limit raised by other work inside the submission, such as a nested
   *     submit from a stream, is rethrown as {@link IllegalStateException} with the original as its
   *     cause, so the transaction rolls back. An own duplicate key with suppressed stream-close
   *     failures is also rethrown as IllegalStateException, because the close handler may have
   *     written. Other failures roll back the transaction, including checked exceptions thrown by
   *     the stream. On stores whose writes do not join the transaction, a failure after the parent
   *     is stored cancels the parent and children unless the batch is sealed and all children have
   *     finished.
   */
  @Override
  @Transactional(
      rollbackOn = Exception.class,
      dontRollbackOn = {
        DuplicateIdempotencyKeyException.class,
        ResourceNotConfiguredException.class
      })
  // The internal builder crosses a public interface method that must retain transaction advice.
  @SuppressWarnings("ClassEscapesDefinedScope")
  public <T extends Serializable> JobHandle submit(DefaultStreamingBatchBuilder<T> builder) {
    try {
      requireStarted();
    } catch (RuntimeException | Error failure) {
      // The builder transfers ownership of its stream even when startup fails.
      try (Stream<T> stream = builder.stream()) {
        throw failure;
      }
    }
    JOB_PAYLOAD_CONVERTER.beginPreparationScope();
    // Closed after the clean-up of a failed submission, so recovery does not run beside it.
    try (StreamingSubmission submission = new StreamingSubmission()) {
      return submitPrepared(builder, submission);
    } catch (OwnSubmissionCheckFailure own) {
      throw ownSubmissionFailure(own);
    } catch (DuplicateBusinessKeyException | DuplicateIdempotencyKeyException nested) {
      throw nestedDuplicateFailure(nested);
    } catch (ResourceNotConfiguredException nested) {
      throw nestedLimitFailure(nested);
    } finally {
      JOB_PAYLOAD_CONVERTER.endPreparationScope();
    }
  }

  private <T extends Serializable> JobHandle submitPrepared(
      DefaultStreamingBatchBuilder<T> builder, StreamingSubmission submission) {
    // start() owns the caller's stream and closes it on every path, including a failed check, a
    // duplicate key and a failed insert. A null stream (fromStream() never called) is skipped. If
    // the submit failed, a close() failure is added to it as suppressed; after a normal return, a
    // close() failure propagates, as with any try-with-resources. A close failure after a failed
    // own key or limit check turns the failure into an IllegalStateException so the transaction
    // rolls back.
    try (Stream<T> stream = builder.stream()) {
      requireBatchCapability();
      requireResourcePermitCapability(builder.childResourceName(), "Batch declares child resource");
      builder.validateReady();
      return submitStream(builder, submission);
    } catch (Throwable failure) {
      EngineScheduler.rethrowOutOfMemory(failure);
      try {
        cleanUpFailedSubmission(submission);
      } catch (Throwable cleanup) {
        EngineScheduler.rethrowOutOfMemory(cleanup);
        if (cleanup != failure) {
          failure.addSuppressed(cleanup);
        }
      }
      throw failure;
    }
  }

  private static final class StreamingSubmission implements AutoCloseable {
    // A duplicate returns an existing handle. Only a parent we created belongs to this submission.
    private JobEntity parent;
    private SubmissionLease lease;
    private boolean sealing;

    @Override
    public void close() {
      if (lease != null) {
        lease.close();
      }
    }
  }

  private <T extends Serializable> JobHandle submitStream(
      DefaultStreamingBatchBuilder<T> builder, StreamingSubmission submission) {
    String idempotencyKey = builder.idempotencyKey();
    if (idempotencyKey != null) {
      Optional<UUID> existingByKey = jobCrudStore.findOriginalJobIdByIdempotencyKey(idempotencyKey);
      if (existingByKey.isPresent()) {
        UUID existingId = existingByKey.get();
        log.debugf(
            "Duplicate idempotency key '%s', returning existing job %s",
            idempotencyKey, existingId);
        return () -> existingId;
      }
    }

    requireResourceLimit(builder.childResourceName());
    List<JobPayload> stagedChildren = null;
    if (builder.reducer() != null) {
      builder.reducer().validate(classPolicy, PayloadSerializerHolder.get());
      validateReducingChildren(builder);
      stagedChildren = prepareReducingInvocationStream(builder);
    }
    var stagedIterator = stagedChildren == null ? null : stagedChildren.iterator();
    Function<T, JobPayload> childPayloadFactory =
        stagedIterator == null
            ? item -> streamingPayload(builder, item)
            : item -> stagedIterator.next();
    List<BranchPayloads> branches =
        prepareWorkflowBranches(
            builder.workflowBranches(),
            builder.reducer() == null ? null : builder.reducer().successBranch());
    JobPayload progressPayload =
        builder.batchProgressHook() == null ? null : progressPayload(builder.batchProgressHook());
    var iterator = builder.stream().iterator();
    List<T> firstItems = builder.newChunk();
    JobPayload firstPayload = null;
    if (iterator.hasNext()) {
      T first = iterator.next();
      firstItems.add(first);
      firstPayload = childPayloadFactory.apply(first);
    }
    String callerPrincipal = resolveCallerPrincipal();
    JobEntity parent = newBatchParent(callerPrincipal, idempotencyKey);
    UUID parentId = UuidV7Factory.create();
    parent.setId(parentId);
    parent.setExecutionTarget(builder.executionTarget());
    checkCreateAuthorization(parent);

    int totalItems = 0;
    int chunksInserted = 0;
    List<T> chunk = firstItems;
    BatchEntity batch = new BatchEntity();
    batch.setId(parentId);
    if (builder.reducer() != null) {
      batch.setReducer(
          PayloadEncryptor.encryptJsonColumn(
              builder.reducer().json(PayloadSerializerHolder.get()),
              EncryptionHolder.encryptionActiveFor(parent.isEncryptedPayload()),
              EncryptionTarget.rowBound(ProtectedSurface.BATCH_REDUCER, parentId)));
    }
    batch.setTotalItems(BatchEntity.OPEN_TOTAL_ITEMS);
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    if (builder.batchProgressHook() != null) {
      batch.setProgressHook(progressPayload);
    }
    List<PreparedWorkflowBranch> callbacks =
        workflowBranches(
                parentId,
                branches,
                builder.callbackOptions(),
                builder.executionTarget(),
                parent.isEncryptedPayload(),
                callerPrincipal)
            .toList();

    if (!submissionWritesRollBackTogether()) {
      // Recovery cancels an open batch without a lease. The row can now appear with the parent.
      submission.lease = batchService.leaseSubmission(parentId);
    }
    boolean stored;
    try {
      stored = createBatch(parent, batch, callbacks, List.of());
      submission.parent = stored ? parent : createJob(parent);
    } catch (DuplicateIdempotencyKeyException e) {
      // Payloads are validated before the parent exists, so a lost race may already have read
      // items. The caller's stream is still closed when submission returns.
      return resolveIdempotencyConflict(parent.getIdempotencyKey(), e);
    }
    if (!stored) {
      saveBatch(batch);
      callbacks.forEach(this::persistWorkflowBranch);
    }

    while (!chunk.isEmpty() || iterator.hasNext()) {
      while (chunk.size() < builder.chunkSize() && iterator.hasNext()) {
        chunk.add(iterator.next());
      }
      if (!chunk.isEmpty()) {
        if (parentCanceled(parentId)) {
          break;
        }
        if (chunk.size() >= BatchEntity.ABANDONED_TOTAL_ITEMS - totalItems) {
          throw new IllegalStateException(
              "Streaming batch "
                  + parentId
                  + " exceeds the limit of "
                  + (BatchEntity.ABANDONED_TOTAL_ITEMS - 1)
                  + " items");
        }
        totalItems +=
            createChildChunk(
                parentId,
                builder,
                chunk,
                chunksInserted,
                callerPrincipal,
                firstPayload,
                childPayloadFactory);
        firstPayload = null;
        chunksInserted++;
        builder.invokeLocalProgressHook(parentId, totalItems, chunksInserted);
        chunk.clear();
      }
    }

    submission.sealing = true;
    if (!batchStore.updateBatchTotalItems(parentId, totalItems)) {
      if (batchStore
          .findBatchById(parentId)
          .filter(b -> b.getTotalItems() == BatchEntity.ABANDONED_TOTAL_ITEMS)
          .isPresent()) {
        throw new IllegalStateException(
            "Recovery canceled streaming batch "
                + parentId
                + " because its submission had not renewed its lease in time (5 minutes). Submit"
                + " the items that did not run as a new batch.");
      }
      throw new IllegalStateException(
          "Could not store the size of streaming batch " + parentId + ": it is no longer open");
    }
    if (parentCanceled(parentId)) {
      // Cancellation may have missed children inserted while it ran.
      batchService.cancelBatch(submission.parent);
      log.infof("Canceled late writes for streaming batch %s", parentId);
      return () -> parentId;
    }

    if (totalItems == 0) {
      batch.setTotalItems(totalItems);
      if (batchService.completeEmptyBatch(parentId, batch)) {
        wakeupService.notify(JobPriority.NORMAL, true, builder.executionTarget());
      }
      log.infof(
          "Streaming batch '%s' submitted with 0 items — completed immediately (id=%s)",
          builder.name(), parentId);
      return () -> parentId;
    }

    // Only children visible before commit can all finish before the seal.
    if (!submissionWritesRollBackTogether()) {
      AfterCommitActions.runOrWarn(
          afterCommitRegistrar, "streaming batch completion", () -> checkSealedBatch(parentId));
    }
    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_PARENT,
        JobPriority.NORMAL,
        Duration.ZERO,
        builder.executionTarget());

    log.infof(
        "Streaming batch '%s' submitted with %s items (id=%s)",
        builder.name(), totalItems, parentId);
    return () -> parentId;
  }

  private boolean parentCanceled(UUID parentId) {
    return jobCrudStore.getJobStatus(parentId) == JobStatus.CANCELED;
  }

  private boolean submissionWritesRollBackTogether() {
    // CDI supplies the answer from bean metadata. Calling capability() in the shared constructor
    // would create the store before the first submission can check the start gate.
    Boolean available = transactionalCompletionAvailable;
    if (available == null) {
      available =
          jobCrudStore instanceof JobStore store
              && store.capability(TransactionalCompletionStore.class).isPresent();
      transactionalCompletionAvailable = available;
    }
    return available;
  }

  private void checkSealedBatch(UUID parentId) {
    boolean completed;
    try {
      completed = batchService.completeIfFinished(parentId);
    } catch (RuntimeException ex) {
      log.warnf(ex, "Batch %s completion deferred to recovery", parentId);
      return;
    }
    if (completed) {
      wakeupService.notify(JobPriority.NORMAL, true, null);
    }
  }

  private void cleanUpFailedSubmission(StreamingSubmission submission) {
    if (submission.parent == null || submissionWritesRollBackTogether()) {
      return;
    }
    UUID parentId = submission.parent.getId();
    if (submission.sealing && finishedSealedBatch(parentId)) {
      checkSealedBatch(parentId);
      log.warnf("Kept finished streaming batch %s although start() failed", parentId);
      return;
    }
    if (!cancelJob.test(parentId) && parentCanceled(parentId)) {
      // Someone else canceled it and may have missed children inserted while that ran.
      batchService.cancelBatch(submission.parent);
    }
  }

  private boolean finishedSealedBatch(UUID batchId) {
    return batchStore
        .findBatchById(batchId)
        .filter(batch -> !batch.isOpen())
        .filter(b -> b.getCompletedItems() + b.getFailedItems() >= b.getTotalItems())
        .isPresent();
  }

  /**
   * @implSpec Transaction attribute: REQUIRED. A caller transaction is joined; otherwise the
   *     container starts one for the recurring submission. If the declared resource has no limit,
   *     submission throws {@link ResourceNotConfiguredException} before any write and leaves the
   *     caller's transaction usable. If other work inside the submission throws that exception, it
   *     is rethrown as an {@link IllegalStateException} with the original exception as its cause so
   *     the transaction rolls back.
   */
  @Override
  @Transactional(dontRollbackOn = ResourceNotConfiguredException.class)
  // The internal builder crosses a public interface method that must retain transaction advice.
  @SuppressWarnings("ClassEscapesDefinedScope")
  public JobHandle submit(DefaultRecurringJobBuilder builder) {
    requireStarted();
    JOB_PAYLOAD_CONVERTER.beginPreparationScope();
    try {
      return submitPrepared(builder);
    } catch (OwnSubmissionCheckFailure own) {
      throw ownSubmissionFailure(own);
    } catch (ResourceNotConfiguredException nested) {
      throw nestedLimitFailure(nested);
    } finally {
      JOB_PAYLOAD_CONVERTER.endPreparationScope();
    }
  }

  private JobHandle submitPrepared(DefaultRecurringJobBuilder builder) {
    if (recurringJobStore == null) {
      throw new UnsupportedOperationException(
          "Recurring job submission requires a store advertising the RecurringJobStore capability");
    }
    if (builder.overlapPolicy() == RecurringOverlapPolicy.SKIP
        && !recurringJobStore.supportsOverlapPolicy(builder.overlapPolicy())) {
      throw new UnsupportedOperationException(
          "Recurring job uses overlap policy SKIP but the store does not support it");
    }
    String resourceName = builder.resourceName();
    requireResourcePermitCapability(resourceName, "Recurring job declares resource");
    requireResourceLimit(resourceName);
    Cron cron = RecurringScheduler.PARSER.parse(builder.cronExpr());
    cron.validate();

    ExecutionTime executionTime = ExecutionTime.forCron(cron);
    Instant base = effective().instant();
    Instant nextFire =
        RecurringFireTime.nextExecution(executionTime, base, builder.zone())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "Cron expression '"
                            + builder.cronExpr()
                            + "' has no future execution time"));

    JobOptions options = builder.options();
    UUID id = UuidV7Factory.create();
    JobPayload validatedPayload = payload(builder.task());
    String callerPrincipal = resolveCallerPrincipal();
    // Authorization is type-aware: build a transient JobEntity for the policy gate (it inspects
    // job_type, priority, business key, target class). The transient entity is discarded — only
    // the new RecurringJobStore writes happen.
    JobEntity gate = new JobEntity();
    gate.setId(id);
    gate.setJobType(JobExecutionType.RECURRING);
    gate.setStatus(JobStatus.PENDING);
    gate.setPriority(options.priority());
    gate.setPayload(validatedPayload);
    gate.setBusinessKey(builder.businessKey());
    gate.setIdempotencyKey(UUID.randomUUID().toString());
    gate.setCronExpr(builder.cronExpr());
    gate.setZoneId(builder.zone().getId());
    gate.setNextFire(nextFire);
    gate.setExecutionTarget(builder.executionTarget());
    gate.setCallerPrincipal(callerPrincipal);
    applyOptions(gate, options);
    checkCreateAuthorization(gate);

    RecurringJobDefinition definition =
        new RecurringJobDefinition(
            id,
            builder.cronExpr(),
            builder.zone().getId(),
            nextFire,
            /* paused */ false,
            /* pausedAt */ null,
            options.priority().persistedCode(),
            options.maxRetries(),
            options.backoffPolicy(),
            (int) options.backoffParam().toMillis(),
            options.timeoutSec(),
            validatedPayload,
            /* onSuccessPayload */ null,
            /* onFailurePayload */ null,
            builder.businessKey(),
            resourceName,
            builder.executionTarget(),
            base,
            callerPrincipal,
            builder.encryptedPayload(),
            builder.misfirePolicy(),
            builder.overlapPolicy());

    RecurringJobDefinition saved;
    try {
      saved = createOrReconcileRecurring(definition, builder.tags());
    } finally {
      discardPreparedPayloads(definition);
    }

    log.infof(
        "Recurring job submitted (id=%s, cron=%s, zone=%s, nextFire=%s)",
        saved.id(), saved.cronExpr(), saved.zoneId(), saved.nextFire());

    recurringScheduler.kick();
    return saved::id;
  }

  private RecurringJobDefinition createOrReconcileRecurring(
      RecurringJobDefinition candidate, List<String> tags) {
    Optional<RecurringJobDefinition> existing = findRecurringByBusinessKey(candidate.businessKey());
    if (existing.isPresent()) {
      return reconcileRecurring(existing.get(), candidate, tags);
    }

    try {
      recurringJobStore.createRecurring(candidate, tags);
      return candidate;
    } catch (RatchetTransientStoreException e) {
      Optional<RecurringJobDefinition> raced = findRecurringByBusinessKey(candidate.businessKey());
      if (raced.isPresent()) {
        return reconcileRecurring(raced.get(), candidate, tags);
      }
      throw e;
    }
  }

  private Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    if (businessKey == null) {
      return Optional.empty();
    }
    return recurringJobStore.findRecurringByBusinessKey(businessKey);
  }

  private RecurringJobDefinition reconcileRecurring(
      RecurringJobDefinition existing, RecurringJobDefinition candidate, List<String> tags) {
    boolean preserveTarget =
        Objects.equals(
            KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(existing.executionTarget()),
            candidate.executionTarget());
    RecurringJobDefinition replacement;
    while (true) {
      boolean scheduleChanged =
          !Objects.equals(existing.cronExpr(), candidate.cronExpr())
              || !Objects.equals(existing.zoneId(), candidate.zoneId());
      replacement =
          reconciledDefinition(
              existing,
              candidate,
              preserveTarget ? existing.executionTarget() : candidate.executionTarget(),
              scheduleChanged ? candidate.nextFire() : existing.nextFire());
      if (!recurringDefinitionsMatch(existing, replacement)) {
        break;
      }
      UUID id = existing.id();
      var stored =
          recurringJobStore
              .replaceRecurringTags(existing, tags)
              .orElseThrow(() -> recurringMasterDisappeared(id));
      if (stored.sameTemplate(replacement)) {
        return stored;
      }
      existing = stored;
    }
    // The store writes nextFire only when the stored schedule differs at update time. Another
    // registration may have changed it since the read, so pass the next fire of the new schedule.
    // A fire time read with the old schedule may already have run.
    RecurringJobDefinition write =
        reconciledDefinition(
            existing, candidate, replacement.executionTarget(), candidate.nextFire());
    boolean updated =
        preserveTarget
            ? recurringJobStore.updateRecurringPreservingExecutionTarget(existing.id(), write, tags)
            : recurringJobStore.updateRecurring(existing.id(), write, tags);
    if (!updated) {
      throw recurringMasterDisappeared(existing.id());
    }
    return replacement;
  }

  private static IllegalStateException recurringMasterDisappeared(UUID id) {
    return new IllegalStateException(
        "Recurring master " + id + " disappeared during business-key reconciliation");
  }

  private static RecurringJobDefinition reconciledDefinition(
      RecurringJobDefinition existing,
      RecurringJobDefinition candidate,
      String executionTarget,
      Instant nextFire) {
    return new RecurringJobDefinition(
        existing.id(),
        candidate.cronExpr(),
        candidate.zoneId(),
        nextFire,
        existing.paused(),
        existing.pausedAt(),
        candidate.priority(),
        candidate.maxRetries(),
        candidate.backoffPolicy(),
        candidate.backoffParamMs(),
        candidate.timeoutSec(),
        candidate.payload(),
        candidate.onSuccessPayload(),
        candidate.onFailurePayload(),
        existing.businessKey(),
        candidate.resourceName(),
        executionTarget,
        existing.createdAt(),
        existing.callerPrincipal(),
        candidate.encryptedPayload(),
        candidate.misfirePolicy(),
        candidate.overlapPolicy());
  }

  private static boolean recurringDefinitionsMatch(
      RecurringJobDefinition existing, RecurringJobDefinition replacement) {
    return Objects.equals(existing.nextFire(), replacement.nextFire())
        && existing.sameTemplate(replacement);
  }

  private static final class OwnSubmissionCheckFailure extends RuntimeException {
    private final RuntimeException failure;

    private OwnSubmissionCheckFailure(RuntimeException failure) {
      super(null, failure, true, false);
      this.failure = failure;
    }
  }

  private static RuntimeException ownSubmissionFailure(OwnSubmissionCheckFailure own) {
    Throwable[] suppressed = own.getSuppressed();
    for (Throwable failure : suppressed) {
      own.failure.addSuppressed(failure);
    }
    if (suppressed.length == 0) {
      return own.failure;
    }
    return new IllegalStateException(
        (own.failure instanceof ResourceNotConfiguredException limit
                ? "Resource '" + limit.resourceName() + "' has no limit"
                : "The submission's own key check found a duplicate key")
            + ", and closing the submission's stream also failed (see the exceptions suppressed on"
            + " the cause). Code that ran while the stream closed may have written, so the"
            + " submission's transaction rolls back.",
        own.failure);
  }

  private static IllegalStateException nestedDuplicateFailure(RuntimeException nested) {
    return new IllegalStateException(
        "A duplicate key came from work inside this submission, not from its own key check, so"
            + " the submission's transaction rolls back.",
        nested);
  }

  private static IllegalStateException nestedLimitFailure(ResourceNotConfiguredException nested) {
    return new IllegalStateException(
        "Resource '"
            + nested.resourceName()
            + "' has no limit. The failure came from work inside this submission, not from its own"
            + " limit check, so the submission's transaction rolls back.",
        nested);
  }

  private void requireResourceLimit(String resourceName) {
    if (resourceName != null && resourcePermitStore.findResourceLimit(resourceName).isEmpty()) {
      throw new OwnSubmissionCheckFailure(new ResourceNotConfiguredException(resourceName));
    }
  }

  private void requireResourcePermitCapability(String resourceName, String subject) {
    if (resourceName != null && !resourceName.isBlank() && resourcePermitStore == null) {
      // The caller asked for concurrency gating on a named resource, but the store cannot enforce
      // it. Reject the submission rather than silently running the job with unbounded concurrency.
      throw new UnsupportedOperationException(
          subject
              + " '"
              + resourceName
              + "' but the store does not advertise the ResourcePermitStore capability; resource"
              + " concurrency gating cannot be enforced");
    }
  }

  private void requireBatchCapability() {
    if (batchStore == null) {
      throw new UnsupportedOperationException(
          "Batch submission requires a store advertising the BatchStore capability");
    }
  }

  private String resolveCallerPrincipal() {
    return CallerPrincipalResolution.resolve(callerPrincipalResolver, callerPrincipalProvider)
        .orElse(null);
  }

  private void applyOptions(JobEntity job, JobOptions opts) {
    job.setMaxRetries(opts.maxRetries());
    job.setBackoffPolicy(opts.backoffPolicy());
    job.setBackoffParamMs((int) opts.backoffParam().toMillis());
    job.setTimeoutSec(opts.timeoutSec());
  }

  private JobEntity newBatchParent(String callerPrincipal, String idempotencyKey) {
    JobEntity parent = new JobEntity();
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setStatus(JobStatus.PENDING);
    parent.setPriority(JobPriority.NORMAL);
    parent.setScheduledTime(effective().instant());
    parent.setPayload(validate(JobPayloadFactory.noop(), false));
    parent.setIdempotencyKey(
        idempotencyKey != null ? idempotencyKey : UUID.randomUUID().toString());
    stampCallerPrincipal(parent, callerPrincipal);
    return parent;
  }

  private void releaseParent(JobEntity saved, Instant scheduledTime) {
    for (int attempt = 1; ; attempt++) {
      // Tag writes and concurrent pause or signal delivery can advance the version.
      JobEntity parent = jobCrudStore.findByIdLatest(saved.getId()).orElse(null);
      if (parent != null && ChainScheduler.RECOVERY_LOCK_TIME.equals(parent.getScheduledTime())) {
        throw new IllegalStateException(
            "Submission took longer than the recovery grace period and was cancelled");
      }
      if (parent == null || parent.getStatus().isTerminal()) {
        // cancelChain walks findDependants by id, even after the root has been archived.
        workflowScheduler.cancelChain(parent == null ? saved : parent);
        return;
      }
      if (!ChainScheduler.CHAIN_LOCK_TIME.equals(parent.getScheduledTime())) {
        return;
      }
      parent.setScheduledTime(scheduledTime);
      try {
        jobCrudStore.save(parent);
        return;
      } catch (RatchetOptimisticLockException conflict) {
        EngineScheduler.rethrowOutOfMemory(conflict);
        if (attempt == 3) {
          throw conflict;
        }
      }
    }
  }

  private void createChainSteps(
      UUID predecessorId,
      List<JobPayload> chainPayloads,
      JobOptions opts,
      String executionTarget,
      boolean parentEncrypted,
      String callerPrincipal) {
    UUID prevId = predecessorId;
    for (JobPayload chainPayload : chainPayloads) {
      JobEntity step = new JobEntity();
      step.setJobType(JobExecutionType.CHAIN_STEP);
      step.setStatus(JobStatus.PENDING);
      step.setPriority(opts.priority());
      step.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
      step.setPayload(chainPayload);
      // A chain step inherits its parent's encryption opt-in: the row mapper encrypts the step's
      // own
      // payload args off this flag, exactly as it does for the parent job, so an opted-in
      // .then(...)
      // chain never persists plaintext args.
      step.setEncryptedPayload(parentEncrypted);
      step.setIdempotencyKey(UUID.randomUUID().toString());
      step.setDependsOn(prevId);
      step.setExecutionTarget(executionTarget);
      applyOptions(step, opts);
      stampCallerPrincipal(step, callerPrincipal);
      captureTraceContext(step);
      checkCreateAuthorization(step);

      JobEntity savedStep = createJob(step);
      prevId = savedStep.getId();
    }
  }

  /**
   * Routes one chunk to the matching child constructor. Invocation-mode chunks emit a best-effort
   * {@link BatchChunkFailureEvent} before the failure propagates to submission cleanup.
   */
  private <T extends Serializable> int createChildChunk(
      UUID parentId,
      DefaultStreamingBatchBuilder<T> builder,
      List<T> chunk,
      int chunkIndex,
      String callerPrincipal,
      JobPayload firstPayload,
      Function<T, JobPayload> childPayloadFactory) {
    try {
      return createStreamingChildJobs(
          parentId, builder, chunk, callerPrincipal, firstPayload, childPayloadFactory);
    } catch (RuntimeException e) {
      if (builder instanceof InvocationStreamingState<?> && eventPublisher != null) {
        eventPublisher.publish(
            new BatchChunkFailureEvent(
                parentId,
                null,
                null,
                JobType.BATCH,
                JobPriority.NORMAL,
                null,
                chunkIndex,
                chunk.size(),
                sanitizeError(e)));
      }
      throw e;
    }
  }

  private <T extends Serializable> JobPayload streamingPayload(
      DefaultStreamingBatchBuilder<T> builder, T item) {
    JobPayload prepared =
        builder instanceof InvocationStreamingState<T> state
            ? validateRunnable(
                JobPayloadFactory.requireTaskArguments(
                    JobPayloadFactory.fromInvocation(state.invocationFactory().apply(item))))
            : payload(builder.processingAction(), List.of(item));
    if (builder.reducer() != null) builder.reducer().validateChild(prepared, classPolicy);
    return prepared;
  }

  private String sanitizeError(Throwable failure) {
    if (errorSanitizer != null) {
      try {
        String sanitized = errorSanitizer.sanitize(failure);
        if (sanitized != null) {
          return sanitized;
        }
      } catch (Throwable sanitizerError) {
        // Fall back to the exception class name without exposing the raw message.
      }
    }
    return failure.getClass().getName();
  }

  private <T extends Serializable> int createStreamingChildJobs(
      UUID parentId,
      DefaultStreamingBatchBuilder<T> builder,
      List<T> items,
      String callerPrincipal,
      JobPayload firstPayload,
      Function<T, JobPayload> payloadFactory) {
    List<JobEntity> children = new ArrayList<>(items.size());
    for (int index = 0; index < items.size(); index++) {
      T item = items.get(index);
      JobEntity child = new JobEntity();
      child.setJobType(JobExecutionType.BATCH_CHILD);
      child.setStatus(JobStatus.PENDING);
      child.setPriority(JobPriority.NORMAL);
      child.setScheduledTime(effective().instant());
      JobPayload partialPayload =
          index == 0 && firstPayload != null ? firstPayload : payloadFactory.apply(item);
      child.setPayload(partialPayload);
      child.setIdempotencyKey(UUID.randomUUID().toString());
      child.setDependsOn(parentId);
      child.setExecutionTarget(builder.executionTarget());
      child.setResourceName(builder.childResourceName());
      applyOptions(child, builder.childOptions());
      stampCallerPrincipal(child, callerPrincipal);
      checkCreateAuthorization(child);
      children.add(child);
    }
    bulkInsertJobs(children);
    return children.size();
  }

  private JobBulkStore bulkStore() {
    requireBulkStore();
    return jobBulkStore;
  }

  private void requireBulkStore() {
    if (jobBulkStore == null) {
      throw new IllegalStateException(
          "Batch submission requires a JobBulkStore; use the CDI constructor or pass a store that"
              + " implements JobBulkStore.");
    }
  }

  private record BranchPayloads(WorkflowBranch branch, JobPayload payload, JobPayload expression) {}

  private List<BranchPayloads> prepareWorkflowBranches(
      List<WorkflowBranch> branches, WorkflowBranch resultSlotBranch) {
    return prepareWorkflowBranches(branches, resultSlotBranch, null);
  }

  private List<BranchPayloads> prepareWorkflowBranches(
      List<WorkflowBranch> branches, WorkflowBranch resultSlotBranch, JobPayload root) {
    requireWorkflowConditionCapability(branches);
    List<BranchPayloads> prepared = new ArrayList<>(branches.size());
    for (WorkflowBranch branch : branches) {
      JobPayload task =
          root != null && branch.condition().type() == ConditionType.SUCCESS
              ? followUpPayload(branch.task(), root)
              : payload(
                  branch.task(),
                  branch == resultSlotBranch
                      && branch.condition().type() == ConditionType.BATCH_SUCCESS);
      Serializable expression = branch.condition().expression();
      JobPayload condition =
          expression instanceof JobInvocation invocation
              ? validate(JobPayloadFactory.fromInvocation(invocation), true)
              : expression instanceof SerializablePredicate<?>
                      || expression instanceof SerializableFunction<?, ?>
                  ? validate(JobPayloadFactory.deferredConditionPayload(expression), true)
                  : null;
      prepared.add(new BranchPayloads(branch, task, condition));
    }
    return prepared;
  }

  private Stream<PreparedWorkflowBranch> workflowBranches(
      UUID parentId,
      List<BranchPayloads> branches,
      JobOptions options,
      String executionTarget,
      boolean parentEncrypted,
      String callerPrincipal) {
    return IntStream.range(0, branches.size())
        .mapToObj(
            order ->
                prepareWorkflowBranch(
                    parentId,
                    branches.get(order),
                    order,
                    options,
                    executionTarget,
                    parentEncrypted,
                    callerPrincipal));
  }

  private PreparedWorkflowBranch prepareWorkflowBranch(
      UUID parentId,
      BranchPayloads prepared,
      int definitionOrder,
      JobOptions options,
      String executionTarget,
      boolean parentEncrypted,
      String callerPrincipal) {
    WorkflowBranch branch = prepared.branch();
    JobEntity branchJob = new JobEntity();
    branchJob.setId(UuidV7Factory.create());
    branchJob.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    branchJob.setStatus(JobStatus.PENDING);
    branchJob.setPriority(options.priority());
    applyOptions(branchJob, options);
    branchJob.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    branchJob.setPayload(prepared.payload());
    branchJob.setEncryptedPayload(parentEncrypted);
    branchJob.setIdempotencyKey(UUID.randomUUID().toString());
    branchJob.setDependsOn(parentId);
    branchJob.setExecutionTarget(executionTarget);
    stampCallerPrincipal(branchJob, callerPrincipal);
    checkCreateAuthorization(branchJob);

    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setParentJobId(parentId);
    condition.setChildJobId(branchJob.getId());
    condition.setConditionType(branch.condition().type());
    condition.setConditionPriority(branch.condition().priority());
    condition.setDefinitionOrder(definitionOrder);
    if (branch.condition().expression() != null) {
      Serializable expr = branch.condition().expression();
      if (expr instanceof SerializablePredicate<?>
          || expr instanceof SerializableFunction<?, ?>
          || expr instanceof JobInvocation) {
        JobPayload p = prepared.expression();
        // The predicate belongs to the parent job, binds the parent id, and follows the parent's
        // encryption opt-in: an opted-in workflow encrypts its predicate even when the global
        // switch is off.
        try {
          condition.setConditionExpression(
              PayloadEncryptor.encryptArgs(
                  JOB_PAYLOAD_CONVERTER.convertToDatabaseColumn(p),
                  EncryptionHolder.encryptionActiveFor(parentEncrypted),
                  EncryptionTarget.predicate(parentId)));
        } finally {
          JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(p);
        }
      } else {
        condition.setConditionExpression(expr.toString());
      }
    }
    return new PreparedWorkflowBranch(branchJob, condition);
  }

  private record PreparedWorkflowBranch(JobEntity job, WorkflowConditionEntity condition) {}

  private void persistWorkflowBranch(PreparedWorkflowBranch branch) {
    createJob(branch.job());
    workflowConditionStore.saveCondition(branch.condition());
  }

  private void requireWorkflowConditionCapability(List<WorkflowBranch> branches) {
    if (workflowConditionStore == null && !branches.isEmpty()) {
      throw new UnsupportedOperationException(
          "Workflow branch scheduling requires a store advertising the WorkflowConditionStore"
              + " capability");
    }
  }

  private JobPayload followUpPayload(Serializable task, JobPayload previous) {
    if (!(task instanceof DefaultJobBuilder.ResultTask result)) return payload(task);
    JobPayload next = null;
    try {
      next = resolvePayload(result.callback());
      next = validateRunnable(next);
      ResultArgument.validate(previous, next, classPolicy);
      return next;
    } catch (IllegalArgumentException | SecurityException failure) {
      if (failure instanceof PayloadTooLargeException tooLarge) throw tooLarge;
      if (next != null) discardPreparedPayload(next);
      String edge = previous.method() + " -> " + (next == null ? "follow-up" : next.method());
      String message = edge + ": " + failure.getMessage();
      if (failure instanceof SecurityException) throw new SecurityException(message, failure);
      throw new IllegalArgumentException(message, failure);
    }
  }

  private JobPayload payload(Serializable callback) {
    return payload(callback, false);
  }

  private JobPayload payload(Serializable callback, boolean allowResultSlot) {
    JobPayload payload = resolvePayload(callback);
    if (allowResultSlot && List.of(0).equals(payload.runtimeArgIndexes()))
      return validateRunnable(payload);
    return validateRunnable(JobPayloadFactory.requireTaskArguments(payload));
  }

  @SuppressWarnings("unchecked")
  private <T extends Serializable> List<JobPayload> prepareReducingInvocationStream(
      DefaultStreamingBatchBuilder<T> builder) {
    if (!(builder instanceof InvocationStreamingState<?>)) return null;
    InvocationStreamingState<T> state = (InvocationStreamingState<T>) builder;
    // A trusted factory may choose a different target per item. Stage its invocations once so
    // every declared result type is validated before any row is written, including on MongoDB.
    List<T> items = state.stream().toList();
    List<JobPayload> payloads = new ArrayList<>(items.size());
    for (T item : items) {
      JobPayload prepared =
          validateRunnable(
              JobPayloadFactory.requireTaskArguments(
                  JobPayloadFactory.fromInvocation(state.invocationFactory().apply(item))));
      state.reducer().validateChild(prepared, classPolicy);
      payloads.add(prepared);
    }
    state.fromStream(items.stream());
    return payloads;
  }

  private void validateReducingChildren(DefaultBatchBuilder builder) {
    for (DefaultBatchBuilder.ChildSpec child : builder.children()) {
      builder.reducer().validateChild(child.payload(), classPolicy);
    }
  }

  private void validateReducingChildren(DefaultStreamingBatchBuilder<?> builder) {
    if (builder instanceof InvocationStreamingState<?>) return;
    builder.reducer().validateChild(resolvePayload(builder.processingAction()), classPolicy);
  }

  private JobPayload runtimePayload(Serializable callback) {
    return validate(resolvePayload(callback), true);
  }

  private JobPayload progressPayload(Serializable hook) {
    JobPayload payload = resolvePayload(hook);
    // Hooks without runtime slots receive the stored arguments directly.
    return validate(payload, payload.runtimeArgIndexes() != null);
  }

  private JobPayload resolvePayload(Serializable callback) {
    // Pre-resolved invocations (from InvocationSubmissionService facades) skip lambda resolution;
    // they still run through the same validation and class-policy gate below.
    if (callback instanceof InvocationAdapter adapter) {
      return JobPayloadFactory.fromInvocation(adapter.invocation());
    }
    return JobPayloadFactory.fromInvocation(jobInvocationResolver.resolve(callback));
  }

  private JobPayload payload(Serializable callback, List<Object> runtimeArguments) {
    return validateRunnable(
        JobPayloadFactory.requireTaskArguments(
            JobPayloadFactory.fromInvocation(
                jobInvocationResolver.resolve(callback, runtimeArguments))));
  }

  private JobPayload validateRunnable(JobPayload payload) {
    JobPayload validated = validate(payload, !argumentResolverAvailable.getAsBoolean());
    try {
      payloadInvoker.validateTransactionalSubmission(validated, submissionWritesRollBackTogether());
      return validated;
    } catch (RuntimeException failure) {
      JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(validated);
      throw failure;
    }
  }

  private JobPayload validate(JobPayload payload, boolean restored) {
    // Persist-time ClassPolicy gate: mirrors WorkflowConditionEvaluator and JobSecurityValidator
    // at execution time. Closes the TOCTOU window between persistence and execution — a malicious
    // lambda's target class is rejected before reaching the database, not after a worker dequeues
    // it. Framework coordination payloads (the batch-parent noop) target an internal placeholder,
    // never run user code, and so are not subject to the application allowlist — gating them would
    // break batch submission for any app that allowlists only its own packages. @Recurring
    // annotation payloads similarly target a framework dispatch shim; the shim validates the real
    // annotated bean class against ClassPolicy before dispatching.
    if (classPolicy != null
        && payload != null
        && payload.target() != null
        && !JobPayloadFactory.isCoordinationPlaceholder(payload)
        && !JobPayloadFactory.isRecurringDispatchShim(payload)
        && !classPolicy.isAllowed(payload.target())) {
      JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(payload);
      throw new SecurityException(
          "Class " + payload.target() + " is not allowed for job execution.");
    }
    payload = JobPayloadFactory.evaluateArguments(payload);
    payloadValidator.validateAtCreation(payload);
    if (restored && classPolicy != null) {
      try {
        StoredArguments.requireRestorable(payload, classPolicy);
      } catch (RuntimeException failure) {
        JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(payload);
        throw failure;
      }
    }
    return payload;
  }

  private JobEntity createJob(JobEntity job) {
    try {
      return jobCrudStore.create(job);
    } finally {
      discardPreparedPayloads(job);
    }
  }

  private void bulkInsertJobs(List<JobEntity> jobs) {
    try {
      bulkStore().bulkInsert(jobs);
    } finally {
      jobs.forEach(DefaultJobCreationService::discardPreparedPayloads);
    }
  }

  private boolean createBatch(
      JobEntity parent,
      BatchEntity batch,
      List<PreparedWorkflowBranch> callbacks,
      List<JobEntity> children) {
    BatchCreation creation =
        new BatchCreation(
            parent,
            batch,
            callbacks.stream().map(PreparedWorkflowBranch::job).toList(),
            callbacks.stream().map(PreparedWorkflowBranch::condition).toList(),
            children);
    if (!batchStore.createBatch(creation)) {
      return false;
    }
    discardPreparedPayloads(parent);
    discardPreparedPayload(batch.getProgressHook());
    creation.callbacks().forEach(DefaultJobCreationService::discardPreparedPayloads);
    children.forEach(DefaultJobCreationService::discardPreparedPayloads);
    return true;
  }

  private void saveBatch(BatchEntity batch) {
    try {
      batchStore.saveBatch(batch);
    } finally {
      discardPreparedPayload(batch.getProgressHook());
    }
  }

  private static void discardPreparedPayloads(JobEntity job) {
    discardPreparedPayload(job.getPayload());
    discardPreparedPayload(job.getOnSuccessPayload());
    discardPreparedPayload(job.getOnFailurePayload());
  }

  private static void discardPreparedPayloads(RecurringJobDefinition definition) {
    discardPreparedPayload(definition.payload());
    discardPreparedPayload(definition.onSuccessPayload());
    discardPreparedPayload(definition.onFailurePayload());
  }

  private static void discardPreparedPayload(JobPayload payload) {
    JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(payload);
  }

  private void stampCallerPrincipal(JobEntity job, String callerPrincipal) {
    if (callerPrincipal != null) {
      job.setCallerPrincipal(callerPrincipal);
    }
  }

  private void checkCreateAuthorization(JobEntity job) {
    if (authorizationPolicy == null) {
      return;
    }
    // Pre-assign a UUIDv7 so the policy receives a stable identifier. @PrePersist would
    // normally assign it during save(); since checkCreate fires before save, we assign here.
    // UuidV7EntityListener's null-check ensures the pre-assigned value is not overwritten.
    if (job.getId() == null) {
      job.setId(UuidV7Factory.create());
    }
    authorizationPolicy.checkCreate(job.getId(), job.getCallerPrincipal());
  }

  private void publishSignalWaitingEvent(
      JobEntity saved, String signalKey, Duration signalTimeout) {
    JobSignalWaitingEvent event =
        new JobSignalWaitingEvent(
            saved.getId(),
            saved.getBusinessKey(),
            saved.getRecurringMasterId(),
            saved.getPublicJobType(),
            saved.getPriority(),
            null,
            signalKey,
            signalTimeout);
    AfterCommitActions.runOrFail(
        afterCommitRegistrar,
        event.getClass().getSimpleName(),
        () -> eventPublisher.publish(event));
  }

  /**
   * Captures the active trace context from the submitting thread and stores it on the job entity.
   *
   * <p>The stored map is passed back to {@link TracingCollector#jobExecutionStarted} at execution
   * time so the executing span can be parented to the original caller's trace.
   *
   * <p>Called for single-job roots and chain steps (both created on the submitting thread, so the
   * caller's span is still active). Batch children and recurring jobs are excluded: batch children
   * are created in tight loops where per-item context capture adds overhead without proportional
   * signal, and recurring jobs fire on a future cron schedule where the scheduling-time span is
   * long-closed by execution time.
   *
   * <p>An entry without a key or a value carries nothing to propagate, so it is dropped before the
   * context is stored.
   */
  private void captureTraceContext(JobEntity job) {
    if (tracingCollector == null) {
      return;
    }
    Map<String, String> captured = tracingCollector.captureCurrentContext();
    if (captured == null) {
      return;
    }
    Map<String, String> ctx = new LinkedHashMap<>();
    captured.forEach(
        (key, value) -> {
          if (key != null && value != null) {
            ctx.put(key, value);
          }
        });
    if (!ctx.isEmpty()) {
      job.setTraceContext(ctx);
    }
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
