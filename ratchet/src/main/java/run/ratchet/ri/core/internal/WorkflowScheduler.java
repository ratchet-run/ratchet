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
import jakarta.transaction.Transactional;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.event.ChainCompletedEvent;
import run.ratchet.api.event.ChainFailedEvent;
import run.ratchet.api.event.ChainStartedEvent;
import run.ratchet.api.event.WorkflowBranchTriggeredEvent;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.PayloadTooLargeException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.CompletionReads;
import run.ratchet.ri.core.ConditionCodeUnavailableException;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.core.internal.WorkflowCompletionPlan.UndecidedRoute;
import run.ratchet.ri.payload.RuntimeArguments;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.StoredDataFailure;

/**
 * Extends {@link ChainScheduler} with conditional branching. Falls back to linear chaining when no
 * workflow conditions are defined.
 *
 * <p>Internal RI service. Public methods inherit the class-level Jakarta Transactions {@code
 * REQUIRED} behavior so workflow branch mutations commit or roll back with the caller's scheduler
 * operation.
 */
@ApplicationScoped
@Transactional
public class WorkflowScheduler extends ChainScheduler {

  private static final Logger log = Logger.getLogger(WorkflowScheduler.class);
  private static final ThreadLocal<CheckedConditions> CHECKED_CONDITIONS = new ThreadLocal<>();

  private final WorkflowConditionStore conditionStore;
  private final WorkflowConditionEvaluator conditionEvaluator;
  private final Clock clock;

  protected WorkflowScheduler() {
    super();
    this.conditionStore = null;
    this.conditionEvaluator = null;
    this.clock = null;
  }

  @Inject
  public WorkflowScheduler(
      JobCrudStore jobCrudStore,
      JobTerminalStore jobTerminalStore,
      JobBatchStatusStore jobBatchStatusStore,
      RatchetOptions options,
      Instance<WorkflowConditionStore> conditionStore,
      WorkflowConditionEvaluator conditionEvaluator,
      Clock clock,
      InternalEventPublisher eventPublisher,
      AfterCommitRegistrar afterCommitRegistrar) {
    this(
        jobCrudStore,
        jobTerminalStore,
        jobBatchStatusStore,
        options,
        conditionStore.isResolvable() ? conditionStore.get() : null,
        conditionEvaluator,
        clock,
        eventPublisher,
        afterCommitRegistrar);
  }

  public WorkflowScheduler(
      JobCrudStore jobCrudStore,
      JobTerminalStore jobTerminalStore,
      JobBatchStatusStore jobBatchStatusStore,
      RatchetOptions options,
      WorkflowConditionStore conditionStore,
      WorkflowConditionEvaluator conditionEvaluator,
      Clock clock,
      InternalEventPublisher eventPublisher,
      AfterCommitRegistrar afterCommitRegistrar) {
    super(
        jobCrudStore,
        jobTerminalStore,
        jobBatchStatusStore,
        options,
        clock,
        eventPublisher,
        afterCommitRegistrar);
    this.conditionStore = conditionStore;
    this.conditionEvaluator = conditionEvaluator;
    this.clock = clock;
  }

  /**
   * {@inheritDoc}
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}, inherited from the class-level {@link
   * Transactional}.
   */
  @Override
  public void cancelChain(JobMetadata parentJob) {
    super.cancelChain(parentJob);

    List<WorkflowConditionEntity> conditions =
        conditionStore == null
            ? List.of()
            : conditionStore.findConditionsByParentJobId(parentJob.getId());
    Map<UUID, JobMetadata> childJobs = loadChildJobs(conditions);

    AtomicInteger canceledCount = new AtomicInteger(0);
    for (WorkflowConditionEntity condition : conditions) {
      JobMetadata childJob = childJobs.get(condition.getChildJobId());
      if (childJob == null
          || (childJob.getStatus() != JobStatus.PENDING
              && childJob.getStatus() != JobStatus.WAITING)) {
        continue;
      }
      if (cancelDependant(childJob)) {
        canceledCount.incrementAndGet();
        log.infof(
            "Canceled workflow branch job %s due to parent job %s failure",
            childJob.getId(), parentJob.getId());
      }
    }

    if (canceledCount.get() > 0) {
      log.infof(
          "Canceled %s workflow branch jobs for failed parent job %s",
          canceledCount, parentJob.getId());
    }
  }

  /** Cancels batch callback branches and their unstarted descendants. */
  public int cancelBatchCallbacks(JobMetadata parent) {
    List<WorkflowConditionEntity> conditions =
        conditionStore == null
            ? List.of()
            : conditionStore.findConditionsByParentJobId(parent.getId());
    Map<UUID, JobMetadata> children = loadChildJobs(conditions);
    int count = 0;
    for (JobMetadata child : children.values()) {
      if ((child.getStatus() == JobStatus.PENDING || child.getStatus() == JobStatus.WAITING)
          && cancelDependant(child)) {
        count++;
      }
    }
    cancelChain(parent);
    return count;
  }

  private String describeCondition(WorkflowConditionEntity condition) {
    if (condition.getConditionExpression() != null
        && !condition.getConditionExpression().isBlank()) {
      return condition.getConditionExpression();
    }
    return condition.getConditionType().name();
  }

  private Map<UUID, JobMetadata> loadChildJobs(List<WorkflowConditionEntity> conditions) {
    return loadChildJobs(conditions, CompletionReads.plain(jobCrudStore, conditionStore));
  }

  private Map<UUID, JobMetadata> loadChildJobs(
      List<WorkflowConditionEntity> conditions, CompletionReads reads) {
    List<UUID> childIds =
        conditions.stream().map(WorkflowConditionEntity::getChildJobId).distinct().toList();
    if (childIds.isEmpty()) {
      return Map.of();
    }
    return reads.findByIds(childIds).stream()
        .collect(Collectors.toMap(JobMetadata::getId, Function.identity(), (left, right) -> left));
  }

  private static boolean needsBinding(JobEntity child) {
    return child.getPayload() != null && child.getPayload().runtimeArgIndexes() != null;
  }

  /**
   * Returns the first class or method that the parent's conditions name and this node does not
   * have.
   *
   * <p>Call it before the parent's work starts. {@link #planCompletion} on the same thread then
   * uses the same rows, so a job without conditions costs one read, as it did without this check.
   * The rows cannot be stale: they are stored before the parent can be claimed and never change.
   * The caller must call {@link #forgetConditions} when the work ends.
   */
  public Optional<TargetLookup> findMissingConditionTarget(UUID parentJobId) {
    forgetConditions();
    if (conditionStore == null) return Optional.empty();
    List<WorkflowConditionEntity> rows;
    try {
      rows =
          List.copyOf(
              successConditions(CompletionReads.plain(jobCrudStore, conditionStore), parentJobId));
    } catch (RuntimeException failure) {
      // The completion reads the rows again and decides this case.
      if (AttemptCompletions.cannotDecode(failure)) return Optional.empty();
      throw failure;
    }
    CHECKED_CONDITIONS.set(new CheckedConditions(parentJobId, rows));
    for (WorkflowConditionEntity row : rows) {
      Optional<TargetLookup> missing = conditionEvaluator.findMissingTarget(row, parentJobId);
      if (missing.isPresent()) return missing;
    }
    return Optional.empty();
  }

  public static void forgetConditions() {
    CHECKED_CONDITIONS.remove();
  }

  private static List<WorkflowConditionEntity> successConditions(CompletionReads reads, UUID id) {
    try {
      return reads.findConditionsByParentJobId(id);
    } catch (RuntimeException failure) {
      if (AttemptCompletions.cannotDecode(failure)) throw failure;
      throw new RatchetTransientStoreException(
          "Cannot read workflow conditions for " + id, failure);
    }
  }

  /** Computes durable effects without changing any job or publishing pre-commit events. */
  public WorkflowCompletionPlan planCompletion(JobEntity parent, boolean cancelAll) {
    return planCompletion(
        parent, cancelAll, null, CompletionReads.plain(jobCrudStore, conditionStore));
  }

  public WorkflowCompletionPlan planCompletion(
      JobEntity parent, boolean cancelAll, Object combinedValue) {
    return planCompletion(
        parent,
        cancelAll,
        Collections.singletonList(combinedValue),
        CompletionReads.plain(jobCrudStore, conditionStore));
  }

  public WorkflowCompletionPlan planCompletion(
      JobEntity parent, boolean cancelAll, List<Object> combinedResult, CompletionReads reads) {
    Map<UUID, DependencyTransition> mutations = new LinkedHashMap<>();
    List<Object> events = new ArrayList<>();
    if (cancelAll) {
      planCanceledChain(parent, Set.of(), mutations, events, reads, null);
      return new WorkflowCompletionPlan(new ArrayList<>(mutations.values()), events, false);
    }
    CheckedConditions checked = CHECKED_CONDITIONS.get();
    List<WorkflowConditionEntity> conditions =
        checked != null && checked.parentId().equals(parent.getId())
            ? checked.rows()
            : parent.getStatus() == JobStatus.SUCCEEDED
                ? successConditions(reads, parent.getId())
                : reads.findConditionsByParentJobId(parent.getId());
    Map<UUID, JobMetadata> children = loadChildJobs(conditions, reads);
    Set<UUID> conditionalIds =
        conditions.stream().map(WorkflowConditionEntity::getChildJobId).collect(Collectors.toSet());
    UndecidedRoute undecided = null;
    WorkflowConditionEntity broken = null;
    WorkflowConditionEntity selected = null;
    for (WorkflowConditionEntity condition : conditions) {
      boolean matched;
      try {
        matched = conditionEvaluator.evaluate(condition, parent);
      } catch (KeyProviderUnavailableException
          | UnsupportedEnvelopeVersionException
          | RatchetTransientStoreException deferrable) {
        throw deferrable;
      } catch (ConditionCodeUnavailableException failure) {
        if (failure.missingCode() == null) {
          log.warnf(failure, "Condition %s cannot be evaluated", condition.getId());
        }
        broken = condition;
        undecided =
            new UndecidedRoute(
                "Cannot decide which workflow branch of job "
                    + parent.getId()
                    + " runs: the condition of branch "
                    + condition.getChildJobId()
                    + " cannot be loaded: "
                    + failure.getMessage(),
                failure.missingCode());
        break;
      } catch (RuntimeException permanentFailure) {
        log.warnf(permanentFailure, "Condition %s cannot be evaluated", condition.getId());
        continue;
      }
      JobMetadata child = children.get(condition.getChildJobId());
      if (matched && isUnstarted(child)) {
        selected = condition;
        mutations.put(
            child.getId(),
            release(parent, child, JobExecutionType.WORKFLOW_BRANCH, combinedResult, reads));
        events.add(
            new WorkflowBranchTriggeredEvent(
                parent.getId(),
                parent.getBusinessKey(),
                parent.getRecurringMasterId(),
                parent.getPublicJobType(),
                parent.getPriority(),
                parent.getPickedBy(),
                describeCondition(condition),
                child.getId()));
        break;
      }
    }
    String error = null;
    UUID selectedId = selected == null ? null : selected.getChildJobId();
    for (WorkflowConditionEntity condition : conditions) {
      JobMetadata child = children.get(condition.getChildJobId());
      if (condition == broken) error = undecided.error();
      if (!Objects.equals(selectedId, condition.getChildJobId()) && isUnstarted(child)) {
        mutations.put(
            child.getId(),
            transition(
                child, JobStatus.CANCELED, child.getScheduledTime(), child.getJobType(), error));
      }
    }
    boolean newWork = selected != null;
    if (parent.getStatus() == JobStatus.FAILED || parent.getStatus() == JobStatus.CANCELED) {
      planCanceledChain(parent, conditionalIds, mutations, events, reads, undecided);
    } else {
      if (undecided != null) events.add(chainFailure(parent, reads, undecided.error()));
      List<JobMetadata> linearChildren =
          findAllDependants(parent.getId(), reads).stream()
              .filter(child -> !conditionalIds.contains(child.getId()))
              .toList();
      if (undecided == null
          && linearChildren.isEmpty()
          && parent.getJobType() == JobExecutionType.CHAIN_STEP) {
        events.add(
            new ChainCompletedEvent(
                parent.getId(),
                parent.getBusinessKey(),
                parent.getRecurringMasterId(),
                parent.getPublicJobType(),
                parent.getPriority(),
                parent.getPickedBy(),
                findRootJobId(parent, reads)));
      }
      for (JobMetadata child : linearChildren) {
        if (isUnstarted(child) && CHAIN_LOCK_TIME.equals(child.getScheduledTime())) {
          mutations.put(
              child.getId(), release(parent, child, child.getJobType(), combinedResult, reads));
          newWork = true;
          if (child.getJobType() == JobExecutionType.CHAIN_STEP
              && parent.getJobType() != JobExecutionType.CHAIN_STEP) {
            events.add(
                new ChainStartedEvent(
                    child.getId(),
                    child.getBusinessKey(),
                    child.getRecurringMasterId(),
                    child.getPublicJobType(),
                    child.getPriority(),
                    child.getPickedBy(),
                    findRootJobId(parent, reads)));
          }
        }
      }
    }
    return new WorkflowCompletionPlan(
        new ArrayList<>(mutations.values()), events, newWork, undecided);
  }

  private DependencyTransition release(
      JobEntity parent,
      JobMetadata metadata,
      JobExecutionType type,
      List<Object> combinedResult,
      CompletionReads reads) {
    DependencyTransition change =
        transition(metadata, metadata.getStatus(), effective().instant(), type);
    if (parent.getStatus() != JobStatus.SUCCEEDED
        || (parent.getJobType() == JobExecutionType.BATCH_PARENT && combinedResult == null))
      return change;
    StoredJob stored = reads.findStoredJob(metadata.getId()).orElse(null);
    if (stored instanceof StoredJob.Undecodable unreadable) {
      RuntimeException cause = unreadable.cause();
      if (StoredDataFailure.classify(cause) == StoredDataFailure.NEWER_ENVELOPE) throw cause;
      return unbound(parent, metadata, change, "its stored data cannot be decoded: " + cause);
    }
    if (!(stored instanceof StoredJob.Decoded decoded)) return change;
    JobEntity child = decoded.job();
    if (!needsBinding(child)) return change;
    if (SerializedJobResult.isTruncatedType(parent.getResultType())) {
      return unbound(
          parent,
          child,
          change,
          "result not stored: larger than ratchet.jobs.max-result-bytes or refused by the"
              + " database");
    }
    // A singleton can carry a null batch result. Ordinary jobs use the completion snapshot.
    List<Object> values = combinedResult;
    if (values == null) {
      String json;
      try {
        json =
            PayloadEncryptor.decryptJsonColumn(
                parent.getJobResult(),
                EncryptionTarget.rowBound(ProtectedSurface.RESULT, parent.getId()));
      } catch (KeyNotFoundException | PayloadDecryptionException failure) {
        return unbound(parent, child, change, "result decryption failed: " + failure);
      }
      values =
          Collections.singletonList(
              json == null ? null : PayloadSerializerHolder.get().deserialize(json, Object.class));
    }
    JobPayload bound;
    try {
      bound = RuntimeArguments.bind(child.getPayload(), values, "Workflow result");
    } catch (IllegalStateException failure) {
      // Damaged argument positions in the follow-up must not hold up the earlier job.
      return unbound(parent, child, change, failure.getMessage());
    }
    JobPayload resolved =
        new JobPayload(
            bound.target(),
            bound.method(),
            bound.methodDescriptor(),
            bound.isStatic(),
            bound.args(),
            null);
    String json;
    try {
      // Batch results have their own limit, checked when the batch is reduced.
      json =
          combinedResult != null
              ? PayloadSerializerHolder.get().serialize(resolved)
              : PayloadSerializerHolder.get()
                  .serialize(resolved, options.payload().maxPayloadKb() * 1024L);
    } catch (PayloadTooLargeException failure) {
      return unbound(parent, child, change, failure.getMessage());
    }
    boolean active = EncryptionHolder.encryptionActiveFor(child.isEncryptedPayload());
    String payload =
        PayloadEncryptor.encryptArgs(
            json, active, EncryptionTarget.rowBound(ProtectedSurface.PAYLOAD_ARGS, child.getId()));
    return new DependencyTransition(
        change.jobId(),
        change.expectedStatus(),
        change.expectedVersion(),
        change.expectedScheduledTime(),
        change.status(),
        change.scheduledTime(),
        change.jobType(),
        payload,
        JobEncryption.keyId(active),
        null);
  }

  private static DependencyTransition unbound(
      JobMetadata parent, JobMetadata child, DependencyTransition change, String reason) {
    log.errorf("Cannot pass result of job %s to job %s: %s", parent.getId(), child.getId(), reason);
    return change;
  }

  private void planCanceledChain(
      JobMetadata parent,
      Set<UUID> skipped,
      Map<UUID, DependencyTransition> mutations,
      List<Object> events,
      CompletionReads reads,
      @Nullable UndecidedRoute undecided) {
    Deque<UUID> pending = new ArrayDeque<>();
    Set<UUID> visited = new HashSet<>();
    pending.push(parent.getId());
    boolean canceled = false;
    while (!pending.isEmpty()) {
      UUID id = pending.pop();
      if (!visited.add(id)) {
        continue;
      }
      for (JobMetadata child : findAllDependants(id, reads)) {
        if (id.equals(parent.getId()) && skipped.contains(child.getId())) {
          continue;
        }
        if (isUnstarted(child)) {
          mutations.put(
              child.getId(),
              transition(child, JobStatus.CANCELED, child.getScheduledTime(), child.getJobType()));
          canceled = true;
        }
        pending.push(child.getId());
      }
    }
    if (canceled || parent.getJobType() == JobExecutionType.CHAIN_STEP || undecided != null) {
      String reason =
          parent.getLastError() != null ? parent.getLastError() : parent.getStatus().name();
      events.add(
          chainFailure(
              parent, reads, undecided == null ? reason : reason + "; " + undecided.error()));
    }
  }

  private ChainFailedEvent chainFailure(JobMetadata parent, CompletionReads reads, String error) {
    return new ChainFailedEvent(
        parent.getId(),
        parent.getBusinessKey(),
        parent.getRecurringMasterId(),
        parent.getPublicJobType(),
        parent.getPriority(),
        parent.getPickedBy(),
        findRootJobId(parent, reads),
        error);
  }

  private record CheckedConditions(UUID parentId, List<WorkflowConditionEntity> rows) {}

  private static boolean isUnstarted(JobMetadata child) {
    return child != null
        && (child.getStatus() == JobStatus.PENDING || child.getStatus() == JobStatus.WAITING);
  }

  private static DependencyTransition transition(
      JobMetadata child, JobStatus status, Instant scheduledTime, JobExecutionType type) {
    return transition(child, status, scheduledTime, type, null);
  }

  private static DependencyTransition transition(
      JobMetadata child,
      JobStatus status,
      Instant scheduledTime,
      JobExecutionType type,
      @Nullable String error) {
    return new DependencyTransition(
        child.getId(),
        child.getStatus(),
        child.getVersion(),
        child.getScheduledTime(),
        status,
        scheduledTime,
        type,
        null,
        null,
        error);
  }

  public void publishTerminalEvent(Object event) {
    publishAfterCommit(event);
  }

  /** Publish the plan's notifications only after its store composite has committed. */
  public void publishCompletion(WorkflowCompletionPlan plan) {
    if (plan.undecided() != null) {
      AfterCommitActions.runOrWarn(
          afterCommitRegistrar, "workflow route", () -> log.error(plan.undecided().error()));
    }
    plan.events().forEach(this::publishAfterCommit);
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
