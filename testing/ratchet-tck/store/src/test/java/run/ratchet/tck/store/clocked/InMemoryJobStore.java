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
package run.ratchet.tck.store.clocked;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;

/**
 * Single-threaded in-memory {@link run.ratchet.store.spi.JobStore} implementation that supports the
 * public-API clocked TCK path: CRUD, claim, execution history, signal delivery, workflow condition
 * no-ops, tags, node liveness, locks, DLQ cleanup, and resource-permit no-ops.
 *
 * <p>All other SPI methods inherit {@link UnsupportedOperationException} stubs from {@link
 * ThrowingJobStoreBase}. If a future contract reaches a stubbed method, the failure surfaces with
 * the method name, making it obvious which SPI surface needs a real body.
 *
 * <p>The {@link Clock} dependency is what makes this store useful for the delayed-scheduling
 * contract: {@link #claimNextBatchOptimized} filters by {@code scheduledTime &lt;= clock.instant()}
 * rather than wall-clock {@code Instant.now()}, so a {@code SteppingTestClock} can
 * deterministically advance the eligibility horizon.
 */
// @Priority is what enables this alternative on some app servers even though
// testing/ratchet-testsuite/src/test/resources/beans-clocked.xml also lists it under
// <alternatives> (belt and suspenders, per that file's own comment: "Do NOT rely on @Priority
// alone"). A prior refactor moved this class here and silently dropped @Priority, which broke
// RiDelayedSchedulingIT across the whole app-server matrix. Keep both mechanisms in sync.
// This class ships only in ratchet-tck-store's tests classifier.
@ApplicationScoped
@Alternative
@Priority(Interceptor.Priority.APPLICATION + 100)
public class InMemoryJobStore extends ThrowingJobStoreBase {

  private record BusinessKeyHold(Long claimSeq, String nodeId, Instant expiresAt) {}

  private final Map<UUID, BusinessKeyHold> holds = new HashMap<>();
  private final Map<UUID, Long> canceledClaims = new HashMap<>();
  private final Map<UUID, JobStatus> storedStatuses = new HashMap<>();
  private final Map<UUID, JobEntity> jobs = new HashMap<>();
  private final Map<String, UUID> idempotencyKeys = new HashMap<>();
  private final Map<UUID, List<JobExecutionEntity>> executions = new HashMap<>();
  private final Map<UUID, Integer> crashCounts = new HashMap<>();
  private final Map<String, Instant> heartbeats = new HashMap<>();
  private final Clock clock;

  protected InMemoryJobStore() {
    this.clock = Clock.systemUTC();
  }

  @Inject
  public InMemoryJobStore(Clock clock) {
    this.clock = clock;
  }

  /** Resets all stored state. Called from clocked TCK runtimes. */
  public synchronized void reset() {
    jobs.clear();
    canceledClaims.clear();
    storedStatuses.clear();
    holds.clear();
    idempotencyKeys.clear();
    executions.clear();
    crashCounts.clear();
    heartbeats.clear();
  }

  // ----- JobCrudStore (real bodies) -----

  @Override
  public synchronized JobEntity create(JobEntity job) {
    if (job.getId() == null) {
      job.setId(UuidV7Factory.create());
    }
    if (job.getVersion() == null) {
      job.setVersion(0);
    }
    if (job.getIdempotencyKey() != null) {
      UUID previous = idempotencyKeys.putIfAbsent(job.getIdempotencyKey(), job.getId());
      if (previous != null && !previous.equals(job.getId()))
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey(), null);
    }
    JobStatus previous = storedStatuses.get(job.getId());
    if (job.getStatus() != JobStatus.CANCELED) canceledClaims.remove(job.getId());
    else if (previous != JobStatus.CANCELED) {
      if (previous == JobStatus.RUNNING) canceledClaims.put(job.getId(), job.getClaimSeq());
      else canceledClaims.remove(job.getId());
    }
    storedStatuses.put(job.getId(), job.getStatus());
    jobs.put(job.getId(), job);
    return job;
  }

  @Override
  public synchronized JobEntity save(JobEntity job) {
    if (job.getId() == null) {
      job.setId(UuidV7Factory.create());
    }
    if (job.getVersion() == null) {
      job.setVersion(0);
    }
    if (job.getIdempotencyKey() != null) {
      UUID previous = idempotencyKeys.putIfAbsent(job.getIdempotencyKey(), job.getId());
      if (previous != null && !previous.equals(job.getId()))
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey(), null);
    }
    JobStatus previous = storedStatuses.get(job.getId());
    if (job.getStatus() != JobStatus.CANCELED) canceledClaims.remove(job.getId());
    else if (previous != JobStatus.CANCELED) {
      if (previous == JobStatus.RUNNING) canceledClaims.put(job.getId(), job.getClaimSeq());
      else canceledClaims.remove(job.getId());
    }
    storedStatuses.put(job.getId(), job.getStatus());
    jobs.put(job.getId(), job);
    return job;
  }

  @Override
  public synchronized Optional<JobEntity> findById(UUID id) {
    return Optional.ofNullable(jobs.get(id));
  }

  @Override
  public synchronized Optional<JobEntity> findByIdLatest(UUID id) {
    return Optional.ofNullable(jobs.get(id));
  }

  @Override
  public synchronized Optional<UUID> findOriginalJobIdByIdempotencyKey(String key) {
    return Optional.ofNullable(idempotencyKeys.get(key));
  }

  @Override
  public synchronized Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    if (idempotencyKey == null) {
      return Optional.empty();
    }
    return jobs.values().stream()
        .filter(j -> idempotencyKey.equals(j.getIdempotencyKey()))
        .findFirst();
  }

  @Override
  public synchronized Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    if (businessKey == null) {
      return Optional.empty();
    }
    return jobs.values().stream()
        .filter(j -> businessKey.equals(j.getBusinessKey()))
        .filter(
            j ->
                j.getStatus() == JobStatus.PENDING
                    || j.getStatus() == JobStatus.RUNNING
                    || j.getStatus() == JobStatus.WAITING
                    || j.getStatus() == JobStatus.PAUSED
                    || holds.containsKey(j.getId()))
        .map(j -> new BusinessKeyHolder(j.getId(), j.getJobType().toPublicType(), j.getStatus()))
        .findFirst();
  }

  @Override
  public synchronized List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return Collections.emptyList();
  }

  @Override
  public synchronized boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return claimSeq > 0
        && getJobStatus(id) == JobStatus.CANCELED
        && Objects.equals(canceledClaims.get(id), claimSeq);
  }

  private void recordCancelClaim(JobEntity job, JobStatus target) {
    if (target == JobStatus.CANCELED && job.getStatus() == JobStatus.RUNNING) {
      canceledClaims.put(job.getId(), job.getClaimSeq());
    } else {
      canceledClaims.remove(job.getId());
    }
    storedStatuses.put(job.getId(), target);
  }

  @Override
  public synchronized JobStatus getJobStatus(UUID id) {
    JobEntity job = jobs.get(id);
    return job == null ? null : job.getStatus();
  }

  @Override
  public synchronized boolean cancelJob(UUID id) {
    JobEntity job = jobs.get(id);
    if (job == null) {
      return false;
    }
    JobStatus status = job.getStatus();
    if (status != JobStatus.PENDING && status != JobStatus.RUNNING && status != JobStatus.WAITING) {
      return false;
    }
    recordCancelClaim(job, JobStatus.CANCELED);
    job.setStatus(JobStatus.CANCELED);
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
    return true;
  }

  @Override
  public synchronized boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != expected) {
      return false;
    }
    recordCancelClaim(job, newStatus);
    job.setStatus(newStatus);
    if (error != null) {
      job.setLastError(error);
    }
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
    return true;
  }

  // ----- JobClaimStore (real bodies) -----

  @Override
  public synchronized Optional<ClaimState> currentClaim(UUID jobId) {
    JobEntity job = jobs.get(jobId);
    if (job == null
        || job.getStatus() == JobStatus.SUCCEEDED
        || job.getStatus() == JobStatus.FAILED
        || job.getStatus() == JobStatus.CANCELED) {
      return Optional.empty();
    }
    return Optional.of(
        new ClaimState(
            job.getStatus(),
            job.getClaimSeq() == null ? 0L : job.getClaimSeq(),
            job.getAttempts()));
  }

  @Override
  public synchronized int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    JobEntity job = jobs.get(id);
    if (job == null
        || (job.getStatus() != JobStatus.RUNNING && job.getStatus() != JobStatus.WAITING)
        || (expectedClaimSeq != null
            && !expectedClaimSeq.equals(job.getClaimSeq() == null ? 0L : job.getClaimSeq()))
        || (expectedAttempts != null && job.getAttempts() != expectedAttempts)) return -1;
    job.setAttempts(job.getAttempts() + 1);
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
    return job.getAttempts();
  }

  @Override
  public synchronized boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    JobEntity job = jobs.get(id);
    if (job == null
        || job.getStatus() != JobStatus.WAITING
        || job.getAttempts() != expectedAttempts
        || !Objects.equals(job.getVersion(), expectedVersion)) {
      return false;
    }
    JobEntity parent = job.getDependsOn() == null ? null : jobs.get(job.getDependsOn());
    boolean paused =
        job.getJobType() == JobExecutionType.BATCH_CHILD
            && parent != null
            && parent.getStatus() == JobStatus.PAUSED;
    JobStatus next = paused ? JobStatus.PAUSED : JobStatus.PENDING;
    recordCancelClaim(job, next);
    job.setStatus(next);
    job.setPausedFromStatus(paused ? JobStatus.PENDING : null);
    job.setScheduledTime(scheduledTime);
    job.setLastError(error);
    job.setAttempts(expectedAttempts + 1);
    job.setPickedBy(null);
    job.setPickedAt(null);
    job.setUpdatedAt(clock.instant());
    job.setVersion(expectedVersion + 1);
    return true;
  }

  @Override
  public synchronized List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType, int limit, String nodeId, NodeTagFilter tagFilter) {
    return claimNextBatchOptimized(jobType, limit, nodeId, tagFilter, ExecutionTargetFilter.any());
  }

  @Override
  public synchronized List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    var now = clock.instant();
    List<JobClaimDto> claimed = new ArrayList<>();
    for (JobEntity job : jobs.values()) {
      if (claimed.size() >= limit) {
        break;
      }
      if (job.getStatus() != JobStatus.PENDING) {
        continue;
      }
      if (job.getJobType() != jobType) {
        continue;
      }
      if (job.getScheduledTime() == null || job.getScheduledTime().isAfter(now)) {
        continue;
      }
      if (!matchesTagFilter(job, tagFilter)) {
        continue;
      }
      if (!executionTargetFilter.matches(job.getExecutionTarget())) {
        continue;
      }
      job.setClaimSeq((job.getClaimSeq() == null ? 0L : job.getClaimSeq()) + 1);
      recordCancelClaim(job, JobStatus.RUNNING);
      job.setStatus(JobStatus.RUNNING);
      job.setPickedBy(nodeId);
      job.setPickedAt(now);
      job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
      claimed.add(
          new JobClaimDto(
              job.getId(),
              job.getStatus(),
              job.getJobType(),
              job.getPriority(),
              job.getScheduledTime(),
              job.getVersion(),
              job.getTimeoutSec(),
              job.getPickedBy(),
              job.getPickedAt(),
              job.getBusinessKey(),
              job.getAttempts(),
              job.getMaxRetries(),
              job.getExecutionTarget(),
              job.getDependsOn(),
              job.getClaimSeq()));
    }
    return claimed;
  }

  @Override
  public synchronized List<JobEntity> claimNextBatch(
      int limit, String nodeId, NodeTagFilter tagFilter) {
    return Collections.emptyList();
  }

  private static boolean matchesTagFilter(JobEntity job, NodeTagFilter filter) {
    if (filter.isUnfiltered()) {
      return true;
    }
    List<String> tags = job.getTags() == null ? List.of() : job.getTags();
    // Match the SQL claim-store semantics: requireTags is an inclusive OR via IN (...), while
    // excludeTags rejects the job if any excluded tag is present.
    if (!filter.requireTags().isEmpty()) {
      boolean hasRequired = tags.stream().anyMatch(filter.requireTags()::contains);
      if (!hasRequired) {
        return false;
      }
    }
    if (!filter.excludeTags().isEmpty()) {
      boolean hasExcluded = tags.stream().anyMatch(filter.excludeTags()::contains);
      if (hasExcluded) {
        return false;
      }
    }
    return true;
  }

  // ----- JobTerminalStore (real bodies) -----

  @Override
  public synchronized JobCompletionResult commitCompletion(JobCompletionPlan plan) {
    JobEntity job = jobs.get(plan.jobId());
    if (job == null
        || job.getStatus() != plan.expectedStatus()
        || (plan.expectedAttempts() != null && job.getAttempts() != plan.expectedAttempts())
        || (plan.expectedWaitingVersion() != null
            && !plan.expectedWaitingVersion().equals(job.getVersion()))
        || (plan.expectedClaimSeq() != null
            && !Objects.equals(job.getClaimSeq(), plan.expectedClaimSeq()))) {
      return JobCompletionResult.notCommitted();
    }
    // Clocked contracts exercise ordinary jobs and signals; batch state is deliberately
    // unsupported.
    if (plan.batchId() != null || plan.completedBatch() != null) {
      throw new UnsupportedOperationException("Clocked store does not implement batch completion");
    }
    for (var change : plan.dependencies()) {
      JobEntity dependent = jobs.get(change.jobId());
      if (dependent == null
          || dependent.getStatus() != change.expectedStatus()
          || !Objects.equals(dependent.getVersion(), change.expectedVersion())
          || !Objects.equals(dependent.getScheduledTime(), change.expectedScheduledTime())) {
        throw new RatchetTransientStoreException("Dependency changed");
      }
    }
    // Validate every guard before mutating any entity; the monitor is this fixture's transaction.
    recordCancelClaim(job, plan.terminalStatus());
    job.setStatus(plan.terminalStatus());
    job.setAttempts(plan.attempts());
    job.setLastError(plan.errorMessage());
    job.setJobResult(plan.resultJson());
    job.setResultType(plan.resultType());
    job.setExecutionStartTime(plan.start());
    job.setExecutionEndTime(plan.end());
    job.setExecutionDurationMs(plan.durationMs());
    job.setQueueWaitMs(plan.queueWaitMs());
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
    for (var change : plan.dependencies()) {
      JobEntity dependent = jobs.get(change.jobId());
      recordCancelClaim(dependent, change.status());
      dependent.setStatus(change.status());
      if (change.status() != JobStatus.CANCELED) {
        dependent.setScheduledTime(change.scheduledTime());
        dependent.setJobType(change.jobType());
      }
      dependent.setVersion(dependent.getVersion() == null ? 1 : dependent.getVersion() + 1);
    }
    return JobCompletionResult.durable(null);
  }

  @Override
  public synchronized boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    JobEntity job = jobs.get(id);
    if (job == null) {
      return false;
    }
    recordCancelClaim(job, JobStatus.SUCCEEDED);
    job.setStatus(JobStatus.SUCCEEDED);
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(end);
    job.setExecutionDurationMs(durationMs);
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
    return true;
  }

  @Override
  public synchronized boolean markJobSucceeded(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    return markJobSucceededMinimal(id, start, end, durationMs, queueWaitMs);
  }

  // ----- JobAuditStore (real bodies) -----

  @Override
  public synchronized JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    if (execution.getId() == null) {
      execution.setId(UuidV7Factory.create());
    }
    UUID jobId = execution.getJobId();
    executions.computeIfAbsent(jobId, k -> new ArrayList<>()).add(execution);
    return execution;
  }

  @Override
  public synchronized Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    List<JobExecutionEntity> list = executions.get(jobId);
    if (list == null || list.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(list.get(list.size() - 1));
  }

  @Override
  public synchronized List<JobExecutionEntity> findExecutionsByJobId(
      UUID jobId, int limit, int offset) {
    List<JobExecutionEntity> list = executions.get(jobId);
    if (list == null || offset >= list.size()) {
      return Collections.emptyList();
    }
    return new ArrayList<>(list.subList(offset, Math.min(offset + limit, list.size())));
  }

  @Override
  public synchronized int countExecutionAttempts(UUID jobId) {
    List<JobExecutionEntity> list = executions.get(jobId);
    return list == null ? 0 : list.size();
  }

  // ----- SignalStore (real bodies for signal-aware API contracts) -----

  @Override
  public synchronized List<JobEntity> findTimedOutSignalJobs(Instant now, int limit) {
    if (limit <= 0) {
      throw new IllegalArgumentException("limit must be positive: " + limit);
    }
    return jobs.values().stream()
        .filter(j -> j.getStatus() == JobStatus.WAITING)
        .filter(j -> j.getSignalTimeout() != null && !j.getSignalTimeout().isAfter(now))
        .limit(limit)
        .map(InMemoryJobStore::signalTimeoutSnapshot)
        .toList();
  }

  private static JobEntity signalTimeoutSnapshot(JobEntity job) {
    JobEntity snapshot = new JobEntity();
    snapshot.setId(job.getId());
    snapshot.setStatus(job.getStatus());
    snapshot.setJobType(job.getJobType());
    snapshot.setPriority(job.getPriority());
    snapshot.setBusinessKey(job.getBusinessKey());
    snapshot.setDependsOn(job.getDependsOn());
    snapshot.setMaxRetries(job.getMaxRetries());
    snapshot.setAttempts(job.getAttempts());
    snapshot.setBackoffPolicy(job.getBackoffPolicy());
    snapshot.setBackoffParamMs(job.getBackoffParamMs());
    snapshot.setSignalKey(job.getSignalKey());
    snapshot.setSignalTimeout(job.getSignalTimeout());
    snapshot.setSignalPayload(job.getSignalPayload());
    snapshot.setSignalPayloadType(job.getSignalPayloadType());
    snapshot.setSignalOutcome(job.getSignalOutcome());
    snapshot.setSignalRejectionReason(job.getSignalRejectionReason());
    snapshot.setSignalDeliveredAt(job.getSignalDeliveredAt());
    snapshot.setSignalDeliveredBy(job.getSignalDeliveredBy());
    snapshot.setSignalDeliveryId(job.getSignalDeliveryId());
    snapshot.setRowVersion(job.getRowVersion());
    snapshot.setVersion(job.getVersion());
    return snapshot;
  }

  @Override
  public synchronized int deliverSignalById(
      UUID jobId,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    JobEntity job = jobs.get(jobId);
    if (job == null || job.getStatus() != JobStatus.WAITING) {
      return 0;
    }
    applySignalDelivery(
        job, payload, payloadType, outcome, rejectionReason, deliveredBy, deliveredAt, deliveryId);
    return 1;
  }

  @Override
  public synchronized int deliverSignalByKey(
      String signalKey,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    int delivered = 0;
    for (JobEntity job : jobs.values()) {
      if (job.getStatus() == JobStatus.WAITING && signalKey.equals(job.getSignalKey())) {
        applySignalDelivery(
            job,
            payload,
            payloadType,
            outcome,
            rejectionReason,
            deliveredBy,
            deliveredAt,
            deliveryId);
        delivered++;
      }
    }
    return delivered;
  }

  @Override
  public synchronized List<JobEntity> findJobsBySignalDeliveryId(String deliveryId) {
    return jobs.values().stream()
        .filter(j -> deliveryId != null && deliveryId.equals(j.getSignalDeliveryId()))
        .toList();
  }

  private void applySignalDelivery(
      JobEntity job,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    recordCancelClaim(job, JobStatus.PENDING);
    job.setStatus(JobStatus.PENDING);
    job.setSignalPayload(payload);
    job.setSignalPayloadType(payloadType);
    job.setSignalOutcome(outcome);
    job.setSignalRejectionReason(rejectionReason);
    job.setSignalDeliveredBy(deliveredBy);
    job.setSignalDeliveredAt(deliveredAt);
    job.setSignalDeliveryId(deliveryId);
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
  }

  // ----- WorkflowConditionStore (real bodies — empty list is the contract for non-workflow jobs)
  // -----

  @Override
  public synchronized List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return Collections.emptyList();
  }

  @Override
  public synchronized List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return Collections.emptyList();
  }

  @Override
  public synchronized long countConditionsByParentJobId(UUID parentJobId) {
    return 0L;
  }

  // ----- TagStore (no-op for tagless contract) -----

  @Override
  public synchronized void insertTags(UUID jobId, List<String> tags) {
    // No-op: AbstractDelayedSchedulingContract submits no tags.
  }

  // ----- NodeStore (no-op heartbeat infrastructure) -----

  @Override
  public synchronized void upsertHeartbeat(String nodeId, Instant ts) {
    heartbeats.put(nodeId, ts);
  }

  @Override
  public synchronized Optional<NodeEntity> findNodeById(String nodeId) {
    return Optional.empty();
  }

  @Override
  public synchronized List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    return Collections.emptyList();
  }

  @Override
  public synchronized List<NodeEntity> findAllNodes(int limit) {
    return Collections.emptyList();
  }

  @Override
  public synchronized int deleteInactiveNodesSince(Instant cutoff) {
    return 0;
  }

  @Override
  public synchronized int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    return 0;
  }

  @Override
  public synchronized Instant getDatabaseTime() {
    return clock.instant();
  }

  // ----- JobBulkStore (no-op so background orphan-recovery loops don't trip stubs) -----

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    return 0;
  }

  @Override
  public Optional<JobEntity> findOrphanCompletionSnapshot(UUID jobId) {
    return findById(jobId);
  }

  @Override
  public synchronized int deleteDlqOlderThan(Instant cutoff) {
    return 0;
  }

  // ----- LockStore (no-op leases — single-test, no contention) -----

  @Override
  public synchronized boolean tryLock(String name, Duration ttl, String nodeId) {
    return true;
  }

  @Override
  public synchronized void unlock(String name, String nodeId) {
    // No-op
  }

  @Override
  public synchronized boolean renewLock(String name, Duration extension, String nodeId) {
    return true;
  }

  // ----- JobBatchStatusStore (minimal status flips for resetRunningJobs at startup) -----

  @Override
  public synchronized int resetRunningJobs(String nodeId) {
    return 0;
  }

  // ----- JobCrudStore (counts that may be probed by metrics/observability beans) -----

  @Override
  public synchronized long countPendingJobs() {
    return jobs.values().stream().filter(j -> j.getStatus() == JobStatus.PENDING).count();
  }

  @Override
  public synchronized long countActiveNodes() {
    return 1L;
  }

  // ----- ResourcePermitStore (no-op so production permit-check is permissive) -----

  @Override
  public synchronized AcquireResult tryAcquirePermit(
      String resource, UUID jobId, long claimSeq, String nodeId) {
    return AcquireResult.ACQUIRED;
  }

  @Override
  public synchronized List<WokenWaiter> wakeWaiters(String resource) {
    return List.of();
  }

  @Override
  public synchronized List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    return List.of();
  }

  @Override
  public synchronized int deleteStaleWaiters(int limit) {
    return 0;
  }

  @Override
  public synchronized void releasePermit(String resource, UUID jobId, long claimSeq) {
    // No-op
  }

  @Override
  public synchronized void releaseAllPermits(UUID jobId) {
    // No-op
  }

  @Override
  public synchronized int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
    return 0;
  }

  @Override
  public synchronized int cleanupOrphanedPermits(List<String> staleNodeIds) {
    return 0;
  }

  @Override
  public synchronized boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.RUNNING) return false;
    if (keyHeldUntil != null && job.getBusinessKey() != null) {
      holds.put(id, new BusinessKeyHold(job.getClaimSeq(), job.getPickedBy(), keyHeldUntil));
    }
    recordCancelClaim(job, JobStatus.CANCELED);
    job.setStatus(JobStatus.CANCELED);
    return true;
  }

  @Override
  public synchronized boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    BusinessKeyHold hold = holds.get(jobId);
    return hold != null && Objects.equals(hold.claimSeq(), claimSeq) && holds.remove(jobId, hold);
  }

  @Override
  public synchronized int releaseBusinessKeyHolds(List<String> nodeIds) {
    int before = holds.size();
    holds.values().removeIf(hold -> nodeIds.contains(hold.nodeId()));
    return before - holds.size();
  }

  @Override
  public synchronized int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    if (limit <= 0) return 0;
    List<UUID> expired =
        holds.entrySet().stream()
            .filter(entry -> entry.getValue().expiresAt().isBefore(now))
            .limit(limit)
            .map(Map.Entry::getKey)
            .toList();
    expired.forEach(holds::remove);
    return expired.size();
  }

  @Override
  public synchronized Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    List<UUID> uniqueIds = List.copyOf(new LinkedHashSet<>(ids));
    if (uniqueIds.size() > STATUS_READ_LIMIT) {
      throw new IllegalArgumentException("Too many job ids");
    }
    Map<UUID, JobStatus> result = new HashMap<>();
    for (UUID id : uniqueIds) {
      JobEntity job = jobs.get(id);
      if (job != null && job.getStatus() != null) result.put(id, job.getStatus());
    }
    return result;
  }

  @Override
  public synchronized OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int max, int limit) {
    if (limit <= 0) return OrphanRecovery.none();
    List<JobEntity> candidates =
        jobs.values().stream()
            .filter(job -> orphanMatches(job, cutoff))
            .sorted(Comparator.comparing(JobEntity::getPickedAt))
            .limit(limit)
            .toList();
    int reset = 0;
    List<ExhaustedOrphan> exhausted = new ArrayList<>();
    for (JobEntity job : candidates) {
      closeOrphanExecutions(job.getId());
      if (crashCount(job) < max) {
        resetOrphan(job);
        reset++;
      } else {
        exhausted.add(
            new ExhaustedOrphan(
                job.getId(), job.getClaimSeq(), crashCount(job), job.getPickedBy()));
        Instant now = Instant.now();
        job.setPickedAt(now);
        job.setUpdatedAt(now);
      }
    }
    return new OrphanRecovery(candidates.size(), reset, 0, exhausted);
  }

  @Override
  public synchronized OrphanRecovery resetOrphanJobsForNode(String nodeId, int max, int limit) {
    if (limit <= 0) return OrphanRecovery.none();
    List<JobEntity> candidates =
        jobs.values().stream()
            .filter(
                job ->
                    job.getStatus() == JobStatus.RUNNING
                        && Objects.equals(nodeId, job.getPickedBy()))
            .sorted(
                Comparator.comparing(
                    JobEntity::getPickedAt, Comparator.nullsFirst(Comparator.naturalOrder())))
            .limit(limit)
            .toList();
    int reset = 0;
    int released = 0;
    for (JobEntity job : candidates) {
      closeOrphanExecutions(job.getId());
      if (crashCount(job) < max) {
        resetOrphan(job);
        reset++;
      } else {
        job.setPickedBy(null);
        released++;
      }
    }
    return new OrphanRecovery(candidates.size(), reset, released, List.of());
  }

  private boolean orphanMatches(JobEntity job, Instant cutoff) {
    Instant heartbeat = job.getPickedBy() == null ? null : heartbeats.get(job.getPickedBy());
    return job.getStatus() == JobStatus.RUNNING
        && job.getPickedAt() != null
        && job.getPickedAt().isBefore(cutoff)
        && (heartbeat == null || heartbeat.isBefore(cutoff));
  }

  private int crashCount(JobEntity job) {
    return crashCounts.getOrDefault(job.getId(), 0);
  }

  private void resetOrphan(JobEntity job) {
    crashCounts.put(job.getId(), crashCount(job) + 1);
    recordCancelClaim(job, JobStatus.PENDING);
    job.setStatus(JobStatus.PENDING);
    job.setPickedBy(null);
    job.setPickedAt(null);
    job.setUpdatedAt(Instant.now());
  }

  private void closeOrphanExecutions(UUID jobId) {
    for (JobExecutionEntity execution : executions.getOrDefault(jobId, List.of())) {
      if (execution.getStatus() == ExecutionStatus.RUNNING) {
        execution.setStatus(ExecutionStatus.FAILED);
        execution.setEndedAt(Instant.now());
        execution.setErrorMessage(JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE);
      }
    }
  }
}
