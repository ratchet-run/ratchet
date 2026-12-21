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

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.jboss.logging.Logger;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.event.AbstractJobSchedulerEvent;
import run.ratchet.api.event.BatchCompletedEvent;
import run.ratchet.api.event.BatchCompletingEvent;
import run.ratchet.api.event.JobCompletedEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.internal.AfterCommitActions;
import run.ratchet.ri.core.internal.AttemptCompletions;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.DurableTerminalEvents.PreparedDlqEvents;
import run.ratchet.ri.core.internal.ExecutorClassLoader;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.ManagedInvocation;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.core.internal.WarnThrottle;
import run.ratchet.ri.core.internal.WorkflowCompletionPlan;
import run.ratchet.ri.core.internal.WorkflowCompletionPlan.UndecidedRoute;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.ArgumentCoercion;
import run.ratchet.ri.payload.ArgumentMaterializer;
import run.ratchet.ri.payload.MethodDescriptors;
import run.ratchet.ri.payload.RuntimeArguments;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

/**
 * Tracks batch progress, executes progress hooks, and handles batch completion. Uses atomic
 * operations for concurrent child-job updates and ensures exactly-once completion processing.
 */
@ApplicationScoped
@Transactional
public class BatchService {

  private static final Logger log = Logger.getLogger(BatchService.class);

  private final ConcurrentHashMap<String, Method> hookMethodCache = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Class<?>> classCache = new ConcurrentHashMap<>();
  private final BatchStore batchStore;
  private final JobCrudStore jobCrudStore;
  private final JobBatchStatusStore jobBatchStatusStore;
  private final JobTerminalStore jobTerminalStore;
  private final MetricsCollector metricsCollector;
  private final InternalEventPublisher eventPublisher;
  private final DurableTerminalEvents durableEvents;

  private final DeadLetterService deadLetterService;
  private final WorkflowScheduler workflowScheduler;
  private final ClassPolicy classPolicy;
  private final BeanResolver beanResolver;
  private final PayloadSerializer payloadSerializer;
  private final Clock clock;
  private final AfterCommitRegistrar afterCommitRegistrar;
  private final BatchCompletionTransaction batchCompletionTransaction;
  private final WarnThrottle missingWarnings = new WarnThrottle(System::nanoTime);

  private JobStore store;
  private Duration missingTargetGrace = Duration.ZERO;
  private ExecutorProvider foldExecutor;
  private SingletonLeaseService submissionLeases;
  private Predicate<UUID> cancelSubmission;
  private PollerScheduler foldPoller;
  private ErrorSanitizer foldErrorSanitizer = new DefaultErrorSanitizer();
  private Duration foldTimeout = Duration.ofMinutes(5);
  private long maxResultBytes = 65536L;
  private final ConcurrentHashMap<UUID, CounterSnapshot> foldMismatches = new ConcurrentHashMap<>();

  /**
   * Connects the leases of streaming submissions and the recovery that respects them. Without this
   * call neither runs.
   */
  public void configureSubmissionLeases(SingletonLeaseService leases, Predicate<UUID> cancelJob) {
    submissionLeases = leases;
    cancelSubmission = cancelJob;
  }

  /**
   * Protects a streaming submission from recovery until the lease is closed. Returns null when the
   * store has no locks, because recovery does not run then.
   */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public @Nullable SubmissionLease leaseSubmission(UUID batchId) {
    if (submissionLeases == null || !submissionLeases.hasLockStore()) return null;
    var executor = foldExecutor.getScheduledExecutor();
    SingletonLease lease =
        trySubmissionLease(batchId)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Could not acquire submission lease for batch " + batchId));
    return new SubmissionLease(batchId, lease, executor);
  }

  private Optional<SingletonLease> trySubmissionLease(UUID id) {
    return submissionLeases.tryAcquireUnique("batch-submit-" + id, SubmissionLease.TTL);
  }

  /** Configures asynchronous folds and the wait for a node that has the workflow conditions. */
  @Inject
  public void configureFold(
      ExecutorProvider executor,
      RatchetOptions options,
      PollerScheduler poller,
      ErrorSanitizer errorSanitizer,
      JobStore store) {
    this.store = store;
    this.missingTargetGrace = Duration.ofSeconds(options.execution().missingTargetGraceSeconds());
    this.foldExecutor = executor;
    this.foldPoller = poller;
    this.foldErrorSanitizer = errorSanitizer;
    this.foldTimeout = options.maintenance().batchFoldTimeout();
    this.maxResultBytes = options.payload().maxResultBytes();
  }

  protected BatchService() {
    this.durableEvents = null;
    this.batchStore = null;
    this.jobCrudStore = null;
    this.jobBatchStatusStore = null;
    this.jobTerminalStore = null;
    this.metricsCollector = null;
    this.eventPublisher = null;
    this.deadLetterService = null;
    this.workflowScheduler = null;
    this.classPolicy = null;
    this.beanResolver = null;
    this.payloadSerializer = null;
    this.clock = null;
    this.afterCommitRegistrar = null;
    this.batchCompletionTransaction = null;
  }

  @Inject
  public BatchService(
      Instance<BatchStore> batchStore,
      JobCrudStore jobCrudStore,
      JobBatchStatusStore jobBatchStatusStore,
      JobTerminalStore jobTerminalStore,
      MetricsCollector metricsCollector,
      InternalEventPublisher eventPublisher,
      DeadLetterService deadLetterService,
      WorkflowScheduler workflowScheduler,
      ClassPolicy classPolicy,
      BeanResolver beanResolver,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar,
      BatchCompletionTransaction batchCompletionTransaction,
      PayloadSerializer payloadSerializer,
      DurableTerminalEvents durableEvents,
      SingletonLeaseService leases,
      Instance<DefaultJobSchedulerService> scheduler) {
    this(
        batchStore.isResolvable() ? batchStore.get() : null,
        jobCrudStore,
        jobBatchStatusStore,
        jobTerminalStore,
        metricsCollector,
        eventPublisher,
        deadLetterService,
        workflowScheduler,
        classPolicy,
        beanResolver,
        clock,
        afterCommitRegistrar,
        batchCompletionTransaction,
        payloadSerializer,
        durableEvents);
    configureSubmissionLeases(leases, id -> scheduler.get().cancelJobAsSystem(id));
  }

  public BatchService(
      BatchStore batchStore,
      JobCrudStore jobCrudStore,
      JobBatchStatusStore jobBatchStatusStore,
      JobTerminalStore jobTerminalStore,
      MetricsCollector metricsCollector,
      InternalEventPublisher eventPublisher,
      DeadLetterService deadLetterService,
      WorkflowScheduler workflowScheduler,
      ClassPolicy classPolicy,
      BeanResolver beanResolver,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar,
      BatchCompletionTransaction batchCompletionTransaction,
      PayloadSerializer payloadSerializer) {
    this(
        batchStore,
        jobCrudStore,
        jobBatchStatusStore,
        jobTerminalStore,
        metricsCollector,
        eventPublisher,
        deadLetterService,
        workflowScheduler,
        classPolicy,
        beanResolver,
        clock,
        afterCommitRegistrar,
        batchCompletionTransaction,
        payloadSerializer,
        null);
  }

  public BatchService(
      BatchStore batchStore,
      JobCrudStore jobCrudStore,
      JobBatchStatusStore jobBatchStatusStore,
      JobTerminalStore jobTerminalStore,
      MetricsCollector metricsCollector,
      InternalEventPublisher eventPublisher,
      DeadLetterService deadLetterService,
      WorkflowScheduler workflowScheduler,
      ClassPolicy classPolicy,
      BeanResolver beanResolver,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar,
      BatchCompletionTransaction batchCompletionTransaction,
      PayloadSerializer payloadSerializer,
      DurableTerminalEvents durableEvents) {
    this.batchStore = batchStore;
    this.jobCrudStore = jobCrudStore;
    this.jobBatchStatusStore = jobBatchStatusStore;
    this.jobTerminalStore = jobTerminalStore;
    this.metricsCollector = metricsCollector;
    this.eventPublisher = eventPublisher;
    this.deadLetterService = deadLetterService;
    this.workflowScheduler = workflowScheduler;
    this.classPolicy = classPolicy;
    this.beanResolver = beanResolver;
    this.clock = clock;
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.batchCompletionTransaction = batchCompletionTransaction;
    this.payloadSerializer = payloadSerializer;
    this.durableEvents = durableEvents;
  }

  @PreDestroy
  public void clearCaches() {
    hookMethodCache.clear();
    classCache.clear();
    foldMismatches.clear();
  }

  public boolean markChildFailed(JobEntity child) {
    return update(child, false);
  }

  public boolean markChildSucceeded(JobEntity child) {
    return update(child, true);
  }

  /**
   * Recovers batches left in an inconsistent state. Called periodically by {@link
   * BatchRecoveryTimer}.
   *
   * @return the number of batches recovered
   */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public int recoverStuckBatches() {
    if (batchStore == null) {
      // No BatchStore capability: batch fan-out is unavailable, so there are no batches to recover.
      return 0;
    }
    int repaired = 0;
    for (UUID batchId : batchStore.findCancelledOpenBatchIds(100)) {
      try {
        if (batchCompletionTransaction.complete(
            () -> {
              JobMetadata parent = jobCrudStore.findMetadataById(batchId).orElse(null);
              if (parent == null || parent.getStatus() != JobStatus.CANCELED) {
                return false;
              }
              cancelBatch(parent);
              return true;
            })) {
          repaired++;
        }
      } catch (RuntimeException ex) {
        log.warnf(ex, "Failed to repair cancelled batch %s", batchId);
      }
    }
    repaired += recoverUnsealedBatches();
    List<UUID> recoverableIds = batchStore.findRecoverableBatchIds(100);
    if (recoverableIds.isEmpty()) {
      return repaired;
    }

    Map<UUID, BatchEntity> batchMap =
        batchStore.findBatchesByIds(recoverableIds).stream()
            .collect(Collectors.toMap(BatchEntity::getId, Function.identity()));

    int recovered = repaired;
    Map<UUID, JobMetadata> parentMap =
        jobCrudStore.findMetadataByIds(recoverableIds).stream()
            .collect(Collectors.toMap(JobMetadata::getId, Function.identity()));
    for (UUID batchId : recoverableIds) {
      BatchEntity batch = batchMap.get(batchId);
      JobMetadata parent = parentMap.get(batchId);
      if (batch != null && parent != null) {
        try {
          if (batchCompletionTransaction.complete(
              () -> recoverCompletedBatch(batchId, batch, parent))) {
            recovered++;
          }
        } catch (RuntimeException ex) {
          log.warnf(ex, "Failed to recover completed batch %s", batchId);
        }
      }
    }
    return recovered;
  }

  /** Cancels streaming batches whose submission stopped before it stored the size. */
  private int recoverUnsealedBatches() {
    // Without a lock store every lease is granted, so a live submission would look dead.
    if (submissionLeases == null || !submissionLeases.hasLockStore()) return 0;
    int recovered = 0;
    UUID after = null;
    while (true) {
      List<UUID> page = batchStore.findUnsealedBatchIds(after, 100);
      if (page.isEmpty()) return recovered;
      for (UUID id : page) {
        after = id;
        try {
          if (recoverUnsealedBatch(id)) recovered++;
        } catch (RuntimeException ex) {
          log.warnf(ex, "Failed to recover unsealed batch %s", id);
        }
      }
    }
  }

  private boolean recoverUnsealedBatch(UUID id) {
    BatchEntity batch = batchStore.findBatchById(id).orElse(null);
    if (batch == null || !batch.isOpen()) return false;
    if (batch.getTotalItems() == BatchEntity.OPEN_TOTAL_ITEMS) {
      try (SingletonLease lease = trySubmissionLease(id).orElse(null)) {
        if (lease == null || !batchStore.closeOpenBatch(id)) return false;
      }
    }
    // Already abandoned: an earlier recovery stopped after the close, so finish its cancel.
    if (!cancelSubmission.test(id)) return false;
    log.warnf(
        "Canceled streaming batch %s because its submission stopped before all items were written"
            + " (%d items completed, %d failed)",
        id, batch.getCompletedItems(), batch.getFailedItems());
    return true;
  }

  /** Cancels children that became runnable while the parent cancellation was in flight. */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public int sweepCancelledBatch(UUID batchId) {
    if (batchStore == null) {
      return 0;
    }
    int count = batchCompletionTransaction.complete(() -> batchStore.cancelBatchChildren(batchId));
    if (count > 0) {
      log.infof(
          "Cancelled %d children of batch %s that became runnable during its cancellation",
          count, batchId);
    }
    return count;
  }

  /**
   * Finishes child and callback cancellation after the parent transition, then closes the batch.
   */
  public void cancelBatch(JobMetadata parent) {
    if (batchStore == null) {
      return;
    }
    int children = batchStore.cancelBatchChildren(parent.getId());
    int callbacks = workflowScheduler.cancelBatchCallbacks(parent);
    batchStore.closeBatch(parent.getId());
    log.infof(
        "Cancelled batch %s: %d children cancelled, %d callbacks cancelled",
        parent.getId(), children, callbacks);
  }

  /**
   * Completes an empty batch during submission, joining the caller's transaction so the newly
   * inserted parent, batch, and workflow branches are visible. Events publish after commit.
   *
   * @return whether completion made workflow work available
   */
  public boolean completeEmptyBatch(UUID parentId, BatchEntity batch) {
    if (batch.getReducer() == null) return processBatchCompletion(parentId, batch);
    JobMetadata parent = jobCrudStore.findMetadataById(parentId).orElseThrow();
    try {
      BatchReducer.Stored stored = storedReducer(batch);
      var type = BatchResultTypes.parse(stored.type(), classPolicy);
      Object identity =
          payloadSerializer.deserialize(payloadSerializer.serialize(stored.identity()), type);
      FoldOutcome outcome =
          new FoldOutcome(
              identity,
              payloadSerializer.serialize(identity, maxResultBytes),
              type.getTypeName(),
              null,
              snapshot(batch));
      return processBatchCompletion(parentId, batch, parent, outcome).scheduledNext();
    } catch (RuntimeException ex) {
      throw new IllegalArgumentException("Cannot complete empty reducing batch", ex);
    }
  }

  /** Checks committed counters and completes a batch whose last child has ended. */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public boolean completeIfFinished(UUID batchId) {
    if (batchStore == null) {
      return false;
    }
    return batchCompletionTransaction.complete(
        () -> {
          BatchEntity batch = batchStore.findBatchById(batchId).orElse(null);
          if (batch == null
              || batch.getCompletedItems() + batch.getFailedItems() < batch.getTotalItems()) {
            return false;
          }
          JobMetadata parent = jobCrudStore.findMetadataById(batchId).orElse(null);
          return parent != null && recoverCompletedBatch(batchId, batch, parent);
        });
  }

  public boolean recoverCompletedBatch(UUID batchId, BatchEntity batch, JobMetadata parent) {
    if (readyForFold(batch) && parent.getStatus() == JobStatus.PENDING) {
      scheduleFold(batchId);
      return false;
    }
    return processBatchCompletion(batchId, batch, parent).committed();
  }

  private Method resolveHookMethod(Class<?> clazz, JobPayload payload)
      throws NoSuchMethodException {
    String cacheKey = clazz.getName() + "#" + payload.method() + ":" + payload.methodDescriptor();
    Method cached = hookMethodCache.get(cacheKey);
    if (cached != null) {
      return cached;
    }

    for (Method m : clazz.getMethods()) {
      if (m.getName().equals(payload.method())
          && MethodDescriptors.of(m).equals(payload.methodDescriptor())) {
        hookMethodCache.put(cacheKey, m);
        return m;
      }
    }
    throw new NoSuchMethodException(
        "Progress hook method "
            + payload.method()
            + " with descriptor "
            + payload.methodDescriptor()
            + " not found in "
            + clazz.getName());
  }

  @SuppressWarnings("java:S112") // Generic exception from reflective method invocation
  private void executeProgressHook(JobPayload payload, BatchContext ctx) throws Exception {
    String targetName = payload.target();
    if (!classPolicy.isAllowed(targetName)) {
      throw new SecurityException(
          "Progress hook target class not allowed by ClassPolicy: " + targetName);
    }

    Class<?> cls = loadProgressHookClass(targetName);
    Method method = resolveHookMethod(cls, payload);

    Object[] args;
    if (payload.runtimeArgIndexes() != null) {
      JobPayload materialized =
          ArgumentMaterializer.materialize(
              payload, method.getGenericParameterTypes(), payloadSerializer, classPolicy);
      args =
          RuntimeArguments.bind(materialized, List.of(ctx), "Batch progress hook").args().toArray();
    } else {
      args = payload.args().isEmpty() ? new Object[] {ctx} : payload.args().toArray();
    }
    args = ArgumentCoercion.coerce(method.getParameterTypes(), args);
    if (payload.isStatic()) {
      method.invoke(null, args);
      return;
    }

    try (BeanResolver.ManagedBean bean = beanResolver.acquire(cls)) {
      Object instance = bean.instance();
      ManagedInvocation.exposedMethod(method, instance).invoke(instance, args);
    }
  }

  private Class<?> loadProgressHookClass(String targetName) {
    Class<?> cached = classCache.get(targetName);
    if (cached != null) {
      return cached;
    }
    Class<?> loaded;
    try {
      loaded = Class.forName(targetName, true, Thread.currentThread().getContextClassLoader());
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException("Progress hook target class not found: " + targetName, e);
    }
    Class<?> existing = classCache.putIfAbsent(targetName, loaded);
    return existing == null ? loaded : existing;
  }

  private boolean processBatchCompletion(UUID parentId, BatchEntity batch) {
    return jobCrudStore
        .findMetadataById(parentId)
        .map(parent -> processBatchCompletion(parentId, batch, parent).scheduledNext())
        .orElse(false);
  }

  private record BatchCompletionResult(boolean committed, boolean scheduledNext) {}

  private BatchCompletionResult processBatchCompletion(
      UUID parentId, BatchEntity batch, JobMetadata parent) {
    return processBatchCompletion(
        parentId,
        batch,
        parent,
        batch.getReducer() != null && batch.getFailedItems() > 0
            ? new FoldOutcome(null, null, null, batchFailureMessage(batch), snapshot(batch))
            : null);
  }

  private BatchCompletionResult processBatchCompletion(
      UUID parentId, BatchEntity batch, JobMetadata parent, FoldOutcome outcome) {
    // A paused or already finished parent completes nothing. Check this first: recovery and
    // resume reach here for a paused reducing batch without a fold outcome.
    if (parent.getStatus() != JobStatus.PENDING) {
      return new BatchCompletionResult(false, false);
    }
    if (batch.getReducer() != null && outcome == null) {
      throw new IllegalStateException("A reducing batch requires a fold outcome");
    }
    if (outcome != null) {
      BatchEntity current = batchStore.findBatchById(parentId).orElse(null);
      if (current == null
          || !outcome.counters().equals(snapshot(current))
          || Boolean.TRUE.equals(current.getCompletionProcessed()))
        return new BatchCompletionResult(false, false);
    }
    boolean succeeded =
        batch.getFailedItems() == 0 && (outcome == null || outcome.failure() == null);
    Instant nowTs = effective().instant();
    // The parent never executes, so its duration is the time since the batch was created. Node
    // clocks can differ, and an event rejects a negative duration.
    long durationMs =
        batch.getTotalItems() == 0
            ? 0L
            : Math.max(0L, Duration.between(parent.getCreatedAt(), nowTs).toMillis());
    JobEntity completed = PostExecutionHandler.completionSnapshot(parent, parent.getStatus());
    completed.setStatus(succeeded ? JobStatus.SUCCEEDED : JobStatus.FAILED);
    completed.setExecutionStartTime(nowTs);
    completed.setExecutionEndTime(nowTs);
    completed.setExecutionDurationMs(0L);
    // The batch job never waits for a worker. A zero would lower the queue wait percentile.
    completed.setQueueWaitMs(null);
    if (!succeeded) {
      completed.setAttempts(0);
      completed.setLastError(
          outcome != null && outcome.failure() != null
              ? outcome.failure()
              : batchFailureMessage(batch));
    }
    if (succeeded && outcome != null) {
      completed.setJobResult(
          PayloadEncryptor.encryptJsonColumn(
              outcome.json(),
              EncryptionHolder.encryptionActiveFor(parent.isEncryptedPayload()),
              EncryptionTarget.rowBound(ProtectedSurface.RESULT, parentId)));
      completed.setResultType(outcome.type());
    }
    WorkflowCompletionPlan workflow =
        outcome != null && succeeded
            ? workflowScheduler.planCompletion(completed, false, outcome.value())
            : workflowScheduler.planCompletion(completed, false);
    UndecidedRoute route = workflow.undecided();
    if (route != null
        && route.missingCode() != null
        && waitsForMissingCode(parent, route.missingCode())) {
      // Return instead of throwing: this transaction has to commit the stored time, and it can be
      // the submission of an empty batch. The batch stays open.
      return new BatchCompletionResult(false, false);
    }
    DurableTerminalEvents durable = durableEvents;
    boolean durableEnabled = durable != null && durable.enabled();
    List<AbstractJobSchedulerEvent> terminalEvents = List.of();
    PreparedDlqEvents preparedDlq = null;
    if (durableEnabled) {
      if (succeeded)
        terminalEvents =
            List.of(
                new JobCompletedEvent(
                    completed.getId(),
                    completed.getBusinessKey(),
                    completed.getRecurringMasterId(),
                    completed.getPublicJobType(),
                    completed.getPriority(),
                    completed.getPickedBy(),
                    nowTs,
                    durationMs));
      else {
        preparedDlq =
            durable.prepareDlqEvents(
                List.of(
                    new JobFailedEvent(
                        completed.getId(),
                        completed.getBusinessKey(),
                        completed.getRecurringMasterId(),
                        completed.getPublicJobType(),
                        completed.getPriority(),
                        completed.getPickedBy(),
                        nowTs,
                        completed.getLastError(),
                        completed.getAttempts())),
                deadLetterService.prepareDlqEvent(completed, null));
        terminalEvents = preparedDlq.events();
      }
      if (preparedDlq == null) terminalEvents = durable.prepare(terminalEvents);
    }
    JobCompletionPlan plan =
        PostExecutionHandler.completionPlan(
            completed,
            JobStatus.PENDING,
            new JobCompletionPlan.BatchCompletion(
                batch.getTotalItems(), batch.getCompletedItems(), batch.getFailedItems()),
            workflow,
            null);
    if (durableEnabled) plan = durable.withEvents(plan, terminalEvents);
    JobCompletionResult committed = jobTerminalStore.commitCompletion(plan);
    if (!committed.committed()) {
      return new BatchCompletionResult(false, false);
    }

    if (succeeded) {
      Runnable count = () -> recordCompletionMetric(completed, durationMs);
      // A durable commit stands even if the caller's transaction rolls back.
      if (committed.durable()) count.run();
      else AfterCommitActions.runOrWarn(afterCommitRegistrar, "batch completion metric", count);
    }

    foldMismatches.remove(parentId);
    if (durableEnabled) {
      List<AbstractJobSchedulerEvent> prepared = terminalEvents;
      PreparedDlqEvents dlqEvents = preparedDlq;
      AfterCommitActions.runOrWarn(
          afterCommitRegistrar,
          "batch events",
          () -> {
            publishBatchEnvelope(batch, completed);
            if (succeeded) durable.publishNow(prepared);
            else deadLetterService.recordPreparedDlqTransitionAfterCommit(completed, dlqEvents);
          });
    } else publishBatchEvents(batch, completed, succeeded, durationMs);
    workflowScheduler.publishCompletion(workflow);

    log.infof(
        "Batch %s completed: %d total, %d succeeded, %d failed",
        parentId, batch.getTotalItems(), batch.getCompletedItems(), batch.getFailedItems());

    return new BatchCompletionResult(true, workflow.newWorkAvailable());
  }

  /**
   * Leaves a finished batch open when this node lacks the code of a workflow condition, so that
   * batch recovery on a node with another version of the application can complete it. Returns false
   * once the code has been missing for too long.
   */
  private boolean waitsForMissingCode(JobMetadata parent, String missingCode) {
    if (missingTargetGrace.isZero()) return false;
    Instant now = store.getDatabaseTime();
    Instant since = parent.getTargetMissingSince();
    if (since == null) {
      // A miss means that another node has completed or canceled the batch.
      if (!store.markMissingTarget(parent.getId(), now)) return true;
      since = now;
    } else if (Duration.between(since, now).compareTo(missingTargetGrace) >= 0) {
      return false;
    }
    try {
      metricsCollector.jobTargetMissing(parent.getId(), parent.getPublicJobType());
    } catch (Throwable failure) {
      log.warnf(failure, "MetricsCollector.jobTargetMissing threw for batch %s", parent.getId());
    }
    if (missingWarnings.allow(missingCode)) {
      log.warnf(
          "Batch %s left open for another node: %s (first missing at %s, limit %s)",
          parent.getId(), missingCode, since, missingTargetGrace);
    }
    return true;
  }

  /** A collector that throws must not undo the completion or stop its events. */
  private void recordCompletionMetric(JobMetadata parent, long durationMs) {
    try {
      metricsCollector.jobCompleted(parent.getId(), parent.getPublicJobType(), durationMs);
    } catch (Throwable t) {
      log.warnf(
          t,
          "MetricsCollector.jobCompleted threw for batch %s; its completion is not counted",
          parent.getId());
    }
  }

  private void publishBatchEvents(
      BatchEntity batch, JobEntity parent, boolean succeeded, long durationMs) {
    Runnable publish = () -> publishBatchEventsNow(batch, parent, succeeded, durationMs);
    AfterCommitActions.runOrWarn(afterCommitRegistrar, "batch events", publish);
  }

  private void publishBatchEventsNow(
      BatchEntity batch, JobEntity parent, boolean succeeded, long durationMs) {
    publishBatchEnvelope(batch, parent);
    if (succeeded) {
      eventPublisher.publish(
          new JobCompletedEvent(
              parent.getId(),
              parent.getBusinessKey(),
              parent.getRecurringMasterId(),
              parent.getPublicJobType(),
              parent.getPriority(),
              parent.getPickedBy(),
              durationMs));
      return;
    }
    String errorMessage = parent.getLastError();
    Instant timestamp = effective().instant();
    eventPublisher.publish(
        new JobFailedEvent(
            parent.getId(),
            parent.getBusinessKey(),
            parent.getRecurringMasterId(),
            parent.getPublicJobType(),
            parent.getPriority(),
            parent.getPickedBy(),
            timestamp,
            errorMessage,
            parent.getAttempts()));
    // This method runs from BatchService's after-commit callback. Keep the REQUIRES_NEW DLQ
    // delegation here, after JobFailedEvent, so the synthetic parent's durable FAILED transition
    // is committed before the centralized JobDlqEvent path begins.
    deadLetterService.recordDlqTransition(parent, null);
  }

  private void publishBatchEnvelope(BatchEntity batch, JobMetadata parent) {
    eventPublisher.publish(
        new BatchCompletingEvent(
            batch.getId(),
            parent.getBusinessKey(),
            parent.getRecurringMasterId(),
            parent.getPublicJobType(),
            parent.getPriority(),
            parent.getPickedBy(),
            batch.getTotalItems(),
            batch.getCompletedItems(),
            batch.getFailedItems()));
    eventPublisher.publish(
        new BatchCompletedEvent(
            batch.getId(),
            parent.getBusinessKey(),
            parent.getRecurringMasterId(),
            parent.getPublicJobType(),
            parent.getPriority(),
            parent.getPickedBy(),
            batch.getTotalItems(),
            batch.getCompletedItems(),
            batch.getFailedItems()));
  }

  private static String batchFailureMessage(BatchEntity batch) {
    return "Batch completed with " + batch.getFailedItems() + " failed children";
  }

  private static int progressTotal(int totalItems) {
    return totalItems >= BatchEntity.ABANDONED_TOTAL_ITEMS
        ? BatchContext.UNKNOWN_TOTAL
        : totalItems;
  }

  private void trigger(BatchEntity batch) {
    JobPayload hookPayload = batch.getProgressHook();
    if (hookPayload == null) {
      return;
    }

    BatchContext ctx =
        new BatchContext(
            batch.getId(),
            progressTotal(batch.getTotalItems()),
            batch.getCompletedItems(),
            batch.getFailedItems());

    try {
      executeProgressHook(hookPayload, ctx);
    } catch (Exception ex) {
      log.warnf(ex, "Progress hook for batch %s threw exception", batch.getId());
    }
  }

  private void triggerWithProgress(JobPayload hookPayload, BatchProgress progress) {
    if (hookPayload == null) {
      return;
    }

    BatchContext ctx =
        new BatchContext(
            progress.batchId(),
            progressTotal(progress.totalItems()),
            progress.completedItems(),
            progress.failedItems());

    try {
      executeProgressHook(hookPayload, ctx);
    } catch (Exception ex) {
      log.warnf(ex, "Progress hook for batch %s threw exception", progress.batchId());
    }
  }

  private boolean update(JobEntity child, boolean jobSuccessful) {
    UUID parentId = child.getDependsOn();
    if (parentId == null) {
      return false;
    }

    if (jobSuccessful && child.getExecutionDurationMs() != null) {
      batchStore.addChildExecutionTime(parentId, child.getExecutionDurationMs());
    }

    BatchProgress progress;
    if (jobSuccessful) {
      progress = batchStore.incrementCompletedAtomic(parentId);
    } else {
      progress = batchStore.incrementFailedAtomic(parentId);
    }

    if (progress == null) {
      log.warnf("Batch %s not found during update", parentId);
      return false;
    }

    return afterChildCompletion(progress);
  }

  /** Processes a counter snapshot already committed with its child's terminal transition. */
  // JTA may still associate the completed transaction with an afterCompletion callback thread.
  // Suspend it before reading counters or committing the synthetic parent's completion.
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public boolean afterChildCompletion(BatchProgress progress) {
    // Application callbacks may outlive shutdown. Start the store transaction after they return.
    triggerWithProgress(progress.progressHook(), progress);
    return batchCompletionTransaction.complete(() -> afterChildCompletionNow(progress));
  }

  private boolean afterChildCompletionNow(BatchProgress progress) {
    BatchEntity current = completionSnapshot(progress.batchId(), progress);
    if (current.getCompletedItems() + current.getFailedItems() >= current.getTotalItems()) {
      if (readyForFold(current)) {
        scheduleFold(progress.batchId());
        return false;
      }
      return processBatchCompletion(progress.batchId(), current);
    }
    return false;
  }

  private BatchEntity completionSnapshot(UUID parentId, BatchProgress progress) {
    return batchStore
        .findBatchById(parentId)
        .orElseGet(
            () -> {
              log.warnf(
                  "Batch %s not found after completion marker was set; using progress snapshot",
                  parentId);
              return batchFromProgress(progress);
            });
  }

  private BatchEntity batchFromProgress(BatchProgress progress) {
    BatchEntity batch = new BatchEntity();
    batch.setId(progress.batchId());
    batch.setTotalItems(progress.totalItems());
    batch.setCompletedItems(progress.completedItems());
    batch.setFailedItems(progress.failedItems());
    batch.setProgressHook(progress.progressHook());
    return batch;
  }

  private static boolean readyForFold(BatchEntity batch) {
    return batch.getReducer() != null
        && batch.getFailedItems() == 0
        && batch.getCompletedItems() == batch.getTotalItems()
        && !Boolean.TRUE.equals(batch.getCompletionProcessed());
  }

  /** Submits a fold after the caller's counter transaction has committed. */
  public void scheduleFold(UUID batchId) {
    Runnable submit =
        ExecutorClassLoader.preserveContext(
            () -> {
              try {
                foldExecutor
                    .getJobExecutor()
                    .submit(ExecutorClassLoader.preserveContext(() -> fold(batchId)));
              } catch (RejectedExecutionException ex) {
                log.warnf(ex, "Batch fold %s rejected; recovery will retry", batchId);
              }
            });
    AfterCommitActions.runOrWarn(afterCommitRegistrar, "batch fold", submit);
  }

  private Method resolveCombinerMethod(JobPayload payload) throws NoSuchMethodException {
    if (!BatchResultTypes.jdkCombiner(payload) && !classPolicy.isAllowed(payload.target())) {
      throw new SecurityException(
          "Batch combiner target denied by ClassPolicy: " + payload.target());
    }
    return resolveHookMethod(loadProgressHookClass(payload.target()), payload);
  }

  private BatchReducer.Stored storedReducer(BatchEntity batch) {
    String json =
        PayloadEncryptor.decryptJsonColumn(
            batch.getReducer(),
            EncryptionTarget.rowBound(ProtectedSurface.BATCH_REDUCER, batch.getId()));
    return payloadSerializer.deserialize(json, BatchReducer.Stored.class);
  }

  /** Runs on the job executor with no transaction spanning user code. */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public void fold(UUID batchId) {
    try {
      foldIfReady(batchId);
    } finally {
      WorkflowScheduler.forgetConditions();
    }
  }

  private void foldIfReady(UUID batchId) {
    BatchEntity batch;
    JobMetadata parent;
    Instant claimedAt;
    try {
      batch = batchStore.findBatchById(batchId).orElse(null);
      parent = jobCrudStore.findMetadataById(batchId).orElse(null);
      if (batch == null
          || parent == null
          || parent.getStatus() != JobStatus.PENDING
          || !readyForFold(batch)) return;
      // Ask before the claim: a node that cannot complete the batch must not hold the fold.
      Optional<TargetLookup> missing = workflowScheduler.findMissingConditionTarget(batchId);
      if (missing.isPresent() && waitsForMissingCode(parent, missing.get().failure().getMessage()))
        return;
      Instant now = effective().instant().truncatedTo(ChronoUnit.MILLIS);
      if (!batchCompletionTransaction.complete(
          () -> batchStore.claimFold(batchId, now, now.minus(foldTimeout)))) return;
      claimedAt = now;
    } catch (RuntimeException ex) {
      log.warnf(ex, "Cannot claim batch fold %s; recovery will retry", batchId);
      return;
    }
    FoldOutcome outcome;
    try {
      BatchReducer.Stored stored = storedReducer(batch);
      var resultType = BatchResultTypes.parse(stored.type(), classPolicy);
      Method method = resolveCombinerMethod(stored.combiner());
      Object acc =
          payloadSerializer.deserialize(payloadSerializer.serialize(stored.identity()), resultType);
      int read = 0;
      UUID cursor = null;
      while (true) {
        var children = batchStore.findSucceededChildResults(batchId, cursor, 500);
        if (children.isEmpty()) break;
        for (var child : children) {
          String json =
              PayloadEncryptor.decryptJsonColumn(
                  child.jobResult(),
                  EncryptionTarget.rowBound(ProtectedSurface.RESULT, child.jobId()));
          if (json == null || SerializedJobResult.isTruncatedType(child.resultType())) {
            throw new IllegalArgumentException(
                "Missing or truncated partial result for child " + child.jobId());
          }
          Object partial = payloadSerializer.deserialize(json, resultType);
          if (partial == null)
            throw new IllegalArgumentException("Null partial result for child " + child.jobId());
          JobPayload bound =
              RuntimeArguments.bind(stored.combiner(), List.of(acc, partial), "Batch combiner");
          Object[] args =
              ArgumentCoercion.coerce(method.getParameterTypes(), bound.args().toArray());
          if (stored.combiner().isStatic()) acc = method.invoke(null, args);
          else
            try (BeanResolver.ManagedBean bean =
                beanResolver.acquire(loadProgressHookClass(stored.combiner().target()))) {
              Object instance = bean.instance();
              acc = ManagedInvocation.exposedMethod(method, instance).invoke(instance, args);
            }
          if (acc == null) throw new IllegalArgumentException("Batch combiner returned null");
          read++;
          cursor = child.jobId();
        }
        claimedAt = renewFoldClaim(batchId, claimedAt);
        if (claimedAt == null) {
          log.warnf("Batch %s fold lost its claim to another fold; stopping", batchId);
          return;
        }
      }
      if (read != batch.getCompletedItems()) {
        CounterSnapshot counters = snapshot(batch);
        CounterSnapshot previous = foldMismatches.put(batchId, counters);
        if (!counters.equals(previous)) {
          log.warnf(
              "Batch %s fold read %d partials, expected %d; recovery will retry",
              batchId, read, batch.getCompletedItems());
          return;
        }
        throw new IllegalStateException(
            "Repeated partial-result count mismatch for batch " + batchId);
      }
      foldMismatches.remove(batchId);
      outcome =
          new FoldOutcome(
              acc,
              payloadSerializer.serialize(acc, maxResultBytes),
              resultType.getTypeName(),
              null,
              snapshot(batch));
    } catch (Exception | LinkageError | AssertionError | StackOverflowError ex) {
      // Errors from deserialization or class loading (NoClassDefFoundError and the like) fail the
      // fold like exceptions do; otherwise the claim expires and the fold retries forever.
      Throwable cause = ex;
      while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
      if (!(ex instanceof InvocationTargetException) && deferrable(ex)) {
        log.warnf(ex, "Batch %s fold deferred", batchId);
        return;
      }
      outcome =
          new FoldOutcome(
              null,
              null,
              null,
              "Batch fold failed: " + foldErrorSanitizer.sanitize(cause),
              snapshot(batch));
    }
    FoldOutcome completed = outcome;
    try {
      boolean newWork =
          batchCompletionTransaction.complete(
              () -> {
                JobMetadata currentParent = jobCrudStore.findMetadataById(batchId).orElse(null);
                return currentParent != null
                    && processBatchCompletion(batchId, batch, currentParent, completed)
                        .scheduledNext();
              });
      if (newWork && foldPoller != null) foldPoller.wakeup();
    } catch (RuntimeException ex) {
      log.warnf(ex, "Batch %s fold completion deferred", batchId);
    }
  }

  /**
   * Extends this fold's claim once half the fold timeout has passed, so recovery does not start a
   * second fold of a long batch. {@code claimFold} matches only while the stored claim is not newer
   * than ours, which makes it a compare-and-set on our own claim time. It fails when another fold
   * took over or completion committed.
   *
   * @return the claim time to keep, or null when the claim is lost
   */
  private Instant renewFoldClaim(UUID batchId, Instant claimedAt) {
    Instant now = effective().instant().truncatedTo(ChronoUnit.MILLIS);
    if (now.isBefore(claimedAt.plus(foldTimeout.dividedBy(2)))) return claimedAt;
    return batchCompletionTransaction.complete(
            () -> batchStore.claimFold(batchId, now, claimedAt.plusMillis(1)))
        ? now
        : null;
  }

  private static boolean deferrable(Throwable failure) {
    if (AttemptCompletions.isTransientStoreFailure(failure)) return true;
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof KeyProviderUnavailableException
          || cause instanceof UnsupportedEnvelopeVersionException) return true;
      if (cause.getCause() == cause) break;
    }
    return false;
  }

  private static CounterSnapshot snapshot(BatchEntity batch) {
    return new CounterSnapshot(
        batch.getTotalItems(), batch.getCompletedItems(), batch.getFailedItems());
  }

  private record CounterSnapshot(int total, int completed, int failed) {}

  private record FoldOutcome(
      Object value, String json, String type, String failure, CounterSnapshot counters) {}

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
