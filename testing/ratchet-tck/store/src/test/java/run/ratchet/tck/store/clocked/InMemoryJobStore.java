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
import jakarta.json.JsonException;
import jakarta.json.JsonObject;
import java.io.StringReader;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.BulkRetryFilters;
import run.ratchet.store.util.JobWriteSupport;
import run.ratchet.store.util.JsonProviderHolder;
import run.ratchet.store.util.StatusClassifier;
import run.ratchet.store.util.StoredDataFailure;

/** Monitor-protected, clock-driven implementation of the mandatory job store contract. */
// @Priority is what enables this alternative on some app servers even though
// testing/ratchet-testsuite/src/test/resources/beans-clocked.xml also lists it under
// <alternatives> (belt and suspenders, per that file's own comment: "Do NOT rely on @Priority
// alone"). A prior refactor moved this class here and silently dropped @Priority, which broke
// RiDelayedSchedulingIT across the whole app-server matrix. Keep both mechanisms in sync.
// This class ships only in ratchet-tck-store's tests classifier.
@ApplicationScoped
@Alternative
@Priority(Interceptor.Priority.APPLICATION + 100)
public class InMemoryJobStore implements JobStore {

  private static final int PRIORITY_BOOST_MINUTES =
      RatchetOptions.defaults().store().priorityBoostIntervalMinutes();

  private record BusinessKeyHold(Long claimSeq, String nodeId, Instant expiresAt) {}

  private record DependencyRouting(String targetClass, String methodName) {
    static DependencyRouting read(String stored) {
      // SQL derives these columns from the envelope, which keeps routing metadata in cleartext.
      try (var parser = JsonProviderHolder.provider().createParser(new StringReader(stored))) {
        if (!parser.hasNext()) {
          throw new JsonException("Missing dependency payload JSON");
        }
        parser.next();
        var value = parser.getValue();
        if (parser.hasNext()) {
          throw new JsonException("Trailing data after dependency payload JSON");
        }
        if (value instanceof JsonObject object) {
          return new DependencyRouting(
              object.getString("target", null), object.getString("method", null));
        }
        return new DependencyRouting(null, null);
      }
    }
  }

  private final Map<UUID, StoredPayloads> payloads = new HashMap<>();
  private final Map<UUID, UUID> completionTokens = new HashMap<>();
  private final Map<UUID, Map<UUID, Long>> guardedFailureReceipts = new HashMap<>();
  private final Map<UUID, BusinessKeyHold> holds = new HashMap<>();
  private final Map<UUID, Long> canceledClaims = new HashMap<>();
  private final Map<UUID, JobEntity> jobs = new HashMap<>();
  private final Map<String, UUID> idempotencyKeys = new HashMap<>();
  private final List<JobLogEntity> logs = new ArrayList<>();
  private final Map<UUID, List<JobExecutionEntity>> executions = new HashMap<>();
  private final Map<UUID, Integer> crashCounts = new HashMap<>();
  private final Map<String, Instant> starts = new HashMap<>();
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
    payloads.clear();
    completionTokens.clear();
    guardedFailureReceipts.clear();
    jobs.clear();
    canceledClaims.clear();
    holds.clear();
    idempotencyKeys.clear();
    logs.clear();
    executions.clear();
    crashCounts.clear();
    heartbeats.clear();
    starts.clear();
  }

  // ----- JobCrudStore -----

  @Override
  public synchronized JobEntity create(JobEntity job) {
    JobWriteSupport.requireOrdinaryJob(job);
    return insertNewJob(job);
  }

  synchronized JobEntity seedRecurringMaster(Instant scheduledTime, JobPriority priority) {
    var job = new JobEntity();
    job.setJobType(JobExecutionType.RECURRING);
    job.setScheduledTime(scheduledTime);
    job.setPriority(priority);
    return insertNewJob(job);
  }

  private JobEntity insertNewJob(JobEntity job) {
    JobWriteSupport.assignIdIfMissing(job);
    if (jobs.containsKey(job.getId()))
      throw new IllegalStateException("Duplicate job id " + job.getId());
    checkBusinessKey(job, job.getStatus());
    if (job.getIdempotencyKey() != null && idempotencyKeys.containsKey(job.getIdempotencyKey())) {
      throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey());
    }
    prepareNewJob(job);
    JobEntity row = copy(job);
    row.setTargetMissingSince(null);
    StoredPayloads columns = StoredPayloads.capture(row);
    publishNewJob(row, columns);
    job.setEncryptedPayload(row.isEncryptedPayload());
    job.setEncryptionKeyId(row.getEncryptionKeyId());
    return job;
  }

  private void prepareNewJob(JobEntity job) {
    Instant now = clock.instant();
    if (job.getCreatedAt() == null) job.setCreatedAt(now);
    if (job.getUpdatedAt() == null) job.setUpdatedAt(now);
    job.setCronExpr(JobWriteSupport.coerceCronExpr(job.getCronExpr()));
    job.setZoneId(JobWriteSupport.coerceZoneId(job.getZoneId()));
    job.setVersion(0);
    job.setRowVersion(0);
    job.setTerminalStatus(
        job.getStatus() != null && job.getStatus().isTerminal() ? job.getStatus() : null);
  }

  private void publishNewJob(JobEntity row, StoredPayloads columns) {
    jobs.put(row.getId(), row);
    payloads.put(row.getId(), columns);
    if (row.getIdempotencyKey() != null) idempotencyKeys.put(row.getIdempotencyKey(), row.getId());
  }

  @Override
  public synchronized JobEntity save(JobEntity job) {
    if (job.getId() == null) return create(job);
    JobEntity current = jobs.get(job.getId());
    if (current == null) {
      throw new IllegalStateException("save() called on missing job id=" + job.getId());
    }
    if (!Objects.equals(job.getVersion(), current.getVersion())
        || !Objects.equals(job.getRowVersion(), current.getRowVersion())) {
      throw new RatchetOptimisticLockException("Stale job " + job.getId());
    }
    checkBusinessKey(job, job.getStatus());
    JobEntity saved = copy(job);
    StoredPayloads columns = payloads.get(job.getId()).withSavedFields(saved, current);
    saved.setCreatedAt(current.getCreatedAt());
    saved.setClaimSeq(current.getClaimSeq());
    saved.setTargetMissingSince(current.getTargetMissingSince());
    saved.setTerminalStatus(job.getStatus().isTerminal() ? job.getStatus() : null);
    if (current.getStatus() != job.getStatus()) recordCancelClaim(current, job.getStatus());
    touch(saved);
    saved.setRowVersion(current.getRowVersion() + 1);
    jobs.put(job.getId(), saved);
    payloads.put(job.getId(), columns);
    job.setCreatedAt(saved.getCreatedAt());
    job.setUpdatedAt(saved.getUpdatedAt());
    job.setClaimSeq(saved.getClaimSeq());
    job.setTerminalStatus(saved.getTerminalStatus());
    job.setRowVersion(saved.getRowVersion());
    job.setVersion(saved.getVersion());
    return job;
  }

  @Override
  public synchronized Optional<JobEntity> findById(UUID id) {
    return Optional.ofNullable(jobs.get(id)).map(this::restore);
  }

  @Override
  public synchronized Optional<JobMetadata> findMetadataById(UUID id) {
    return Optional.ofNullable(jobs.get(id)).map(JobMetadata::copyOf);
  }

  @Override
  public synchronized Optional<StoredJob> findStoredJob(UUID id) {
    JobEntity row = jobs.get(id);
    if (row == null) return Optional.empty();
    try {
      return Optional.of(new StoredJob.Decoded(restore(row)));
    } catch (RuntimeException failure) {
      // All job reads share the ranking in restore.
      StoredDataFailure kind = StoredDataFailure.classify(failure);
      if (kind != StoredDataFailure.UNREADABLE && kind != StoredDataFailure.NEWER_ENVELOPE)
        throw failure;
      return Optional.of(
          new StoredJob.Undecodable(
              JobMetadata.copyOf(row), row.getTags() == null ? List.of() : row.getTags(), failure));
    }
  }

  @Override
  public synchronized List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    return ids.stream()
        .distinct()
        .map(jobs::get)
        .filter(Objects::nonNull)
        .map(JobMetadata::copyOf)
        .toList();
  }

  @Override
  public synchronized List<JobMetadata> findDependantMetadata(
      UUID parentJobId, int limit, int offset) {
    return jobs.values().stream()
        .filter(job -> Objects.equals(job.getDependsOn(), parentJobId))
        .sorted(Comparator.comparing(JobEntity::getCreatedAt).thenComparing(JobEntity::getId))
        .skip(offset)
        .limit(limit)
        .map(JobMetadata::copyOf)
        .toList();
  }

  @Override
  public synchronized Optional<JobEntity> findByIdLatest(UUID id) {
    return findById(id);
  }

  @Override
  public synchronized Optional<UUID> findOriginalJobIdByIdempotencyKey(String key) {
    return Optional.ofNullable(idempotencyKeys.get(key));
  }

  @Override
  public synchronized Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    return findOriginalJobIdByIdempotencyKey(idempotencyKey).flatMap(this::findById);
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
        .map(j -> new BusinessKeyHolder(j.getId(), j.getPublicJobType(), j.getStatus()))
        .findFirst();
  }

  @Override
  public synchronized List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return jobs.values().stream()
        .filter(job -> Objects.equals(job.getDependsOn(), parentJobId))
        .sorted(Comparator.comparing(JobEntity::getCreatedAt).thenComparing(JobEntity::getId))
        .skip(offset)
        .limit(limit)
        .map(this::restore)
        .toList();
  }

  @Override
  public synchronized boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return claimSeq > 0
        && getJobStatus(id) == JobStatus.CANCELED
        && Objects.equals(canceledClaims.get(id), claimSeq);
  }

  private void recordCancelClaim(JobEntity job, JobStatus target) {
    completionTokens.remove(job.getId());
    if (target == JobStatus.CANCELED && job.getStatus() == JobStatus.RUNNING) {
      canceledClaims.put(job.getId(), job.getClaimSeq());
    } else {
      canceledClaims.remove(job.getId());
    }
    job.setTerminalStatus(target.isTerminal() ? target : null);
  }

  @Override
  public synchronized JobStatus getJobStatus(UUID id) {
    JobEntity job = jobs.get(id);
    return job == null ? null : job.getStatus();
  }

  @Override
  public synchronized boolean cancelJob(UUID id) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus().isTerminal()) return false;
    setStatus(job, JobStatus.CANCELED, null);
    return true;
  }

  @Override
  public synchronized boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    if (expected.isTerminal()) throw new IllegalArgumentException("Expected status must be live");
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != expected) return false;
    setStatus(
        job, newStatus, error == null && !newStatus.isTerminal() ? job.getLastError() : error);
    return true;
  }

  // ----- JobClaimStore -----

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
    touch(job);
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
    String owner = requiredNodeId(nodeId);
    List<JobEntity> eligible =
        jobs.values().stream()
            .filter(job -> job.getScheduledTime() != null)
            .sorted(
                Comparator.<JobEntity>comparingLong(
                        job ->
                            job.getPriority().persistedCode()
                                + Math.max(
                                        0,
                                        Duration.between(job.getScheduledTime(), now).toMinutes())
                                    / PRIORITY_BOOST_MINUTES)
                    .reversed()
                    .thenComparing(JobEntity::getScheduledTime)
                    .thenComparing(JobEntity::getId))
            .toList();
    for (JobEntity job : eligible) {
      if (claimed.size() >= limit) {
        break;
      }
      if (job.getStatus() != JobStatus.PENDING) {
        continue;
      }
      if (!StatusClassifier.isPollerExecutable(job.getJobType())
          || (jobType != null && job.getJobType() != jobType)) {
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
      job.setPickedBy(owner);
      job.setExecutionStartTime(now);
      job.setPickedAt(now);
      touch(job);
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
    return claimNextBatchOptimized(null, limit, nodeId, tagFilter, ExecutionTargetFilter.any())
        .stream()
        .map(claim -> restore(jobs.get(claim.id())))
        .toList();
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

  // ----- JobTerminalStore -----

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
    if (plan.guardBatchAssociation())
      plan.checkBatchAssociation(
          job.getJobType() == JobExecutionType.BATCH_CHILD ? job.getDependsOn() : null);
    // Clocked contracts exercise ordinary jobs and signals; batch state is deliberately
    // unsupported.
    if (plan.batchId() != null || plan.completedBatch() != null || !plan.outboxEvents().isEmpty()) {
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
    // Stage routing for every replacement before writing any rows.
    var replacementRouting = new HashMap<DependencyTransition, DependencyRouting>();
    for (var change : plan.dependencies()) {
      if (change.status() != JobStatus.CANCELED && change.payload() != null) {
        replacementRouting.put(change, DependencyRouting.read(change.payload()));
      }
    }
    transitionStatus(job, plan.terminalStatus());
    job.setAttempts(plan.attempts());
    job.setLastError(plan.errorMessage());
    job.setJobResult(plan.resultJson());
    job.setResultType(plan.resultType());
    job.setExecutionStartTime(plan.start());
    job.setExecutionEndTime(plan.end());
    job.setExecutionDurationMs(plan.durationMs());
    job.setQueueWaitMs(plan.queueWaitMs());
    touch(job);
    if (plan.commitToken() != null) completionTokens.put(job.getId(), plan.commitToken());
    if (plan.guardBatchAssociation()
        && plan.terminalStatus() == JobStatus.FAILED
        && plan.commitToken() != null
        && plan.expectedClaimSeq() != null) {
      guardedFailureReceipts
          .computeIfAbsent(job.getId(), key -> new HashMap<>())
          .put(plan.commitToken(), plan.expectedClaimSeq());
    }
    for (var change : plan.dependencies()) {
      JobEntity dependent = jobs.get(change.jobId());
      transitionStatus(dependent, change.status());
      if (change.errorMessage() != null) dependent.setLastError(change.errorMessage());
      if (change.status() != JobStatus.CANCELED) {
        dependent.setScheduledTime(change.scheduledTime());
        dependent.setJobType(change.jobType());
        var routing = replacementRouting.get(change);
        if (routing != null) {
          var old = payloads.get(dependent.getId());
          payloads.put(
              dependent.getId(),
              new StoredPayloads(change.payload(), old.success(), old.failure()));
          dependent.setTargetClass(routing.targetClass());
          dependent.setMethodName(routing.methodName());
          dependent.setEncryptionKeyId(change.encryptionKeyId());
        }
      }
      touch(dependent);
    }
    return JobCompletionResult.durable(null);
  }

  @Override
  public synchronized boolean wasCompletionCommitted(
      UUID id, JobStatus status, long claim, UUID token) {
    if (token != null
        && status == JobStatus.FAILED
        && Objects.equals(guardedFailureReceipts.getOrDefault(id, Map.of()).get(token), claim)) {
      return true;
    }
    JobEntity row = jobs.get(id);
    return row != null
        && token != null
        && token.equals(completionTokens.get(id))
        && row.getStatus() == status
        && Objects.equals(row.getClaimSeq(), claim);
  }

  @Override
  public synchronized boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.RUNNING) {
      return false;
    }
    transitionStatus(job, JobStatus.SUCCEEDED);
    job.setExecutionStartTime(start);
    job.setExecutionEndTime(end);
    job.setExecutionDurationMs(durationMs);
    job.setQueueWaitMs(queueWaitMs);
    touch(job);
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
    if (!markJobSucceededMinimal(id, start, end, durationMs, queueWaitMs)) return false;
    JobEntity job = jobs.get(id);
    job.setJobResult(resultJson);
    job.setResultType(resultType);
    return true;
  }

  // ----- JobAuditStore -----

  public synchronized JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    if (execution.getId() == null) {
      execution.setId(UuidV7Factory.create());
    }
    UUID jobId = execution.getJobId();
    var history = executions.computeIfAbsent(jobId, k -> new ArrayList<>());
    history.removeIf(previous -> previous.getId().equals(execution.getId()));
    history.add(copyExecution(execution));
    history.sort(Comparator.comparingInt(JobExecutionEntity::getAttempt));
    return execution;
  }

  public synchronized Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    List<JobExecutionEntity> list = executions.get(jobId);
    if (list == null || list.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(copyExecution(list.get(list.size() - 1)));
  }

  public synchronized List<JobExecutionEntity> findExecutionsByJobId(
      UUID jobId, int limit, int offset) {
    List<JobExecutionEntity> list = executions.get(jobId);
    if (list == null || offset >= list.size()) {
      return Collections.emptyList();
    }
    return list.stream().skip(offset).limit(limit).map(InMemoryJobStore::copyExecution).toList();
  }

  private static JobExecutionEntity copyExecution(JobExecutionEntity source) {
    var result = new JobExecutionEntity();
    result.setId(source.getId());
    result.setJobId(source.getJobId());
    result.setAttempt(source.getAttempt());
    result.setNodeId(source.getNodeId());
    result.setStartedAt(source.getStartedAt());
    result.setEndedAt(source.getEndedAt());
    result.setStatus(source.getStatus());
    result.setErrorMessage(source.getErrorMessage());
    result.setErrorClass(source.getErrorClass());
    result.setDurationMs(source.getDurationMs());
    return result;
  }

  public synchronized int appendLogs(List<JobLogEntity> entries) {
    var live = entries.stream().filter(log -> jobs.containsKey(log.getJobId())).toList();
    var rows =
        live.stream()
            .filter(
                log ->
                    log.getId() == null
                        || logs.stream()
                            .noneMatch(
                                row ->
                                    log.getId().equals(row.getId())
                                        && log.getJobId().equals(row.getJobId())))
            .map(log -> log.forStorage(jobs.get(log.getJobId()).isEncryptedPayload()))
            .toList();
    logs.addAll(rows);
    return live.size();
  }

  public synchronized List<JobLogEntity> findLogsByJobId(UUID jobId, int limit, int offset) {
    return logs.stream()
        .filter(log -> jobId.equals(log.getJobId()))
        .sorted(
            Comparator.comparing(JobLogEntity::getTs).thenComparing(log -> log.getId().toString()))
        .skip(offset)
        .limit(limit)
        .map(JobLogEntity::plaintext)
        .toList();
  }

  public synchronized int purgeLogsOlderThan(Instant cutoff) {
    int before = logs.size();
    logs.removeIf(log -> log.getTs().isBefore(cutoff));
    return before - logs.size();
  }

  public synchronized int countExecutionAttempts(UUID jobId) {
    List<JobExecutionEntity> list = executions.get(jobId);
    return list == null ? 0 : list.size();
  }

  // ----- SignalStore -----

  public synchronized List<ExpiredSignalWait> findTimedOutSignalJobs(
      Instant now, int limit, @Nullable ExpiredSignalWait after) {
    if (limit <= 0) {
      throw new IllegalArgumentException("limit must be positive: " + limit);
    }
    var order =
        Comparator.comparing(ExpiredSignalWait::timeout).thenComparing(ExpiredSignalWait::jobId);
    return jobs.values().stream()
        .filter(j -> j.getStatus() == JobStatus.WAITING)
        .filter(j -> j.getSignalTimeout() != null && !j.getSignalTimeout().isAfter(now))
        .map(
            j ->
                new ExpiredSignalWait(
                    j.getId(), j.getSignalKey(), j.getSignalTimeout(), j.getVersion()))
        .filter(wait -> after == null || order.compare(wait, after) > 0)
        .sorted(order)
        .limit(limit)
        .toList();
  }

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

  public synchronized int deliverSignalByKey(
      String signalKey,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    if (signalKey == null || signalKey.isBlank()) {
      throw new IllegalArgumentException("signal key must not be null or blank");
    }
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

  public synchronized List<JobEntity> findJobsBySignalDeliveryId(String deliveryId) {
    return jobs.values().stream()
        .filter(j -> deliveryId != null && deliveryId.equals(j.getSignalDeliveryId()))
        .map(this::restore)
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
    touch(job);
  }

  // ----- TagStore -----

  @Override
  public synchronized void insertTags(UUID jobId, List<String> tags) {
    JobEntity job = jobs.get(jobId);
    if (job == null || tags.isEmpty()) return;
    var merged = new LinkedHashSet<>(job.getTags() == null ? List.<String>of() : job.getTags());
    if (merged.addAll(tags)) {
      job.setTags(new ArrayList<>(merged));
      touch(job);
    }
  }

  // ----- NodeStore -----

  @Override
  public synchronized void upsertHeartbeat(String nodeId, Instant ts) {
    String id = requiredNodeId(nodeId);
    starts.putIfAbsent(id, ts);
    heartbeats.put(id, ts);
  }

  @Override
  public synchronized Optional<NodeEntity> findNodeById(String nodeId) {
    String id = requiredNodeId(nodeId);
    if (!heartbeats.containsKey(id)) return Optional.empty();
    NodeEntity node = new NodeEntity();
    node.setId(id);
    node.setStartedAt(starts.get(id));
    node.setLastHeartbeat(heartbeats.get(id));
    return Optional.of(node);
  }

  @Override
  public synchronized List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    return findAllNodes(Integer.MAX_VALUE).stream()
        .filter(n -> n.getLastHeartbeat().isBefore(cutoff))
        .toList();
  }

  @Override
  public synchronized List<NodeEntity> findAllNodes(int limit) {
    return heartbeats.keySet().stream()
        .map(id -> findNodeById(id).orElseThrow())
        .sorted(
            Comparator.comparing(NodeEntity::getLastHeartbeat)
                .reversed()
                .thenComparing(NodeEntity::getId))
        .limit(Math.max(0, limit))
        .toList();
  }

  @Override
  public synchronized int deleteInactiveNodesSince(Instant cutoff) {
    int count = 0;
    for (NodeEntity node : findInactiveNodesSince(cutoff)) {
      if (deleteNode(node.getId())) count++;
    }
    return count;
  }

  @Override
  public synchronized int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    int count = 0;
    for (String node : nodeIds) {
      String id = requiredNodeId(node);
      if (holds.values().stream().anyMatch(hold -> Objects.equals(hold.nodeId(), id))) continue;
      if (deleteNode(id)) count++;
    }
    return count;
  }

  private boolean deleteNode(String id) {
    if (heartbeats.remove(id) == null) return false;
    starts.remove(id);
    return true;
  }

  @Override
  public synchronized Instant getDatabaseTime() {
    return clock.instant();
  }

  // ----- JobBulkStore -----

  @Override
  public synchronized int closeStaleExecutions(Instant cutoff, int limit) {
    if (limit <= 0) return 0;
    var stale =
        executions.values().stream()
            .flatMap(List::stream)
            .filter(
                execution ->
                    execution.getStatus() == ExecutionStatus.RUNNING
                        && execution.getStartedAt() != null
                        && execution.getStartedAt().isBefore(cutoff))
            .filter(
                execution -> {
                  var owner = jobs.get(execution.getJobId());
                  return owner == null
                      || owner.getStatus() != JobStatus.RUNNING
                          && owner.getUpdatedAt().isBefore(cutoff);
                })
            .sorted(
                Comparator.comparing(JobExecutionEntity::getStartedAt)
                    .thenComparing(JobExecutionEntity::getId))
            .limit(limit)
            .toList();
    for (var execution : stale) {
      execution.setStatus(ExecutionStatus.FAILED);
      execution.setEndedAt(clock.instant());
      execution.setErrorMessage(JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE);
    }
    return stale.size();
  }

  @Override
  public synchronized int deleteDlqOlderThan(Instant cutoff) {
    return deleteJobsByIds(
        jobs.values().stream()
            .filter(
                j ->
                    j.getStatus() == JobStatus.FAILED
                        && j.getUpdatedAt() != null
                        && j.getUpdatedAt().isBefore(cutoff))
            .map(JobEntity::getId)
            .toList());
  }

  // ----- JobBatchStatusStore -----

  @Override
  public synchronized int resetRunningJobs(String nodeId) {
    String owner = requiredNodeId(nodeId);
    int count = 0;
    for (JobEntity job : jobs.values()) {
      if (job.getStatus() == JobStatus.RUNNING
          && owner.equals(job.getPickedBy())
          && resetRunningJob(job.getId(), owner, job.getClaimSeq())) {
        closeRunningExecutions(job.getId(), JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE);
        count++;
      }
    }
    return count;
  }

  // ----- JobCrudStore -----

  @Override
  public synchronized long countPendingJobs() {
    return jobs.values().stream().filter(j -> j.getStatus() == JobStatus.PENDING).count();
  }

  @Override
  public synchronized long countActiveNodes() {
    return heartbeats.size();
  }

  @Override
  public synchronized boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.RUNNING) return false;
    if (keyHeldUntil != null && job.getBusinessKey() != null) {
      holds.put(id, new BusinessKeyHold(job.getClaimSeq(), job.getPickedBy(), keyHeldUntil));
    }
    setStatus(job, JobStatus.CANCELED, null);
    return true;
  }

  @Override
  public synchronized boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    BusinessKeyHold hold = holds.get(jobId);
    return hold != null && Objects.equals(hold.claimSeq(), claimSeq) && holds.remove(jobId, hold);
  }

  @Override
  public synchronized int releaseBusinessKeyHolds(List<String> nodeIds) {
    var owners = nodeIds.stream().map(InMemoryJobStore::requiredNodeId).toList();
    int before = holds.size();
    holds.values().removeIf(hold -> owners.contains(hold.nodeId()));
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
      closeRunningExecutions(job.getId(), JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE);
      if (crashCount(job) < max) {
        resetOrphan(job);
        reset++;
      } else {
        exhausted.add(
            new ExhaustedOrphan(
                job.getId(), job.getClaimSeq(), crashCount(job), job.getPickedBy()));
        Instant now = clock.instant();
        job.setPickedAt(now);
        touch(job);
      }
    }
    return new OrphanRecovery(candidates.size(), reset, 0, exhausted);
  }

  @Override
  public synchronized OrphanRecovery resetOrphanJobsForNode(String nodeId, int max, int limit) {
    String owner = requiredNodeId(nodeId);
    if (limit <= 0) return OrphanRecovery.none();
    List<JobEntity> candidates =
        jobs.values().stream()
            .filter(job -> job.getStatus() == JobStatus.RUNNING && owner.equals(job.getPickedBy()))
            .sorted(
                Comparator.comparing(
                    JobEntity::getPickedAt, Comparator.nullsFirst(Comparator.naturalOrder())))
            .limit(limit)
            .toList();
    int reset = 0;
    int released = 0;
    for (JobEntity job : candidates) {
      closeRunningExecutions(job.getId(), JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE);
      if (crashCount(job) < max) {
        resetOrphan(job);
        reset++;
      } else {
        job.setPickedBy(null);
        touch(job);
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
    touch(job);
  }

  private void closeRunningExecutions(UUID jobId, String error) {
    for (JobExecutionEntity execution : executions.getOrDefault(jobId, List.of())) {
      if (execution.getStatus() == ExecutionStatus.RUNNING) {
        execution.setStatus(ExecutionStatus.FAILED);
        execution.setEndedAt(clock.instant());
        execution.setErrorMessage(error);
      }
    }
  }

  private JobEntity restore(JobEntity row) {
    var stored = payloads.get(row.getId());
    try {
      JobEntity result = copy(row);
      stored.restore(result);
      return result;
    } catch (RuntimeException failure) {
      throw StoredDataFailure.needsOtherFields(failure)
          ? stored.rankSurfaces(row, failure)
          : failure;
    }
  }

  private static JobEntity copy(JobEntity source) {
    JobEntity out = copyMetadata(source);
    out.setBackoffPolicy(source.getBackoffPolicy());
    out.setPayload(source.getPayload());
    out.setParams(source.getParams());
    out.setTraceContext(withoutNullValues(source.getTraceContext()));
    out.setTags(source.getTags() == null ? null : new ArrayList<>(source.getTags()));
    out.setOnSuccessPayload(source.getOnSuccessPayload());
    out.setOnFailurePayload(source.getOnFailurePayload());
    out.setJobResult(source.getJobResult());
    out.setSignalPayload(source.getSignalPayload());
    return out;
  }

  /** Drops a trace context entry without a value, as a store read does. */
  private static Map<String, String> withoutNullValues(Map<String, String> traceContext) {
    if (traceContext == null) return null;
    Map<String, String> kept = new LinkedHashMap<>(traceContext);
    kept.values().removeIf(Objects::isNull);
    return kept;
  }

  private static JobEntity copyMetadata(JobEntity source) {
    JobEntity out = new JobEntity();
    out.setId(source.getId());
    out.setStatus(source.getStatus());
    out.setPausedFromStatus(source.getPausedFromStatus());
    out.setScheduledTime(source.getScheduledTime());
    out.setJobType(source.getJobType());
    out.setPriority(source.getPriority());
    out.setAttempts(source.getAttempts());
    out.setMaxRetries(source.getMaxRetries());
    out.setBackoffParamMs(source.getBackoffParamMs());
    out.setTimeoutSec(source.getTimeoutSec());
    out.setCronExpr(source.getCronExpr());
    out.setZoneId(source.getZoneId());
    out.setNextFire(source.getNextFire());
    out.setEncryptedPayload(source.isEncryptedPayload());
    out.setEncryptionKeyId(source.getEncryptionKeyId());
    out.setTargetClass(source.getTargetClass());
    out.setMethodName(source.getMethodName());
    out.setIdempotencyKey(source.getIdempotencyKey());
    out.setBusinessKey(source.getBusinessKey());
    out.setResourceName(source.getResourceName());
    out.restoreExecutionTarget(source.getExecutionTarget());
    out.setRecurringMasterId(source.getRecurringMasterId());
    out.setDependsOn(source.getDependsOn());
    out.setSupersededBy(source.getSupersededBy());
    out.setPickedBy(source.getPickedBy());
    out.setPickedAt(source.getPickedAt());
    out.setLastError(source.getLastError());
    out.setCreatedAt(source.getCreatedAt());
    out.setCallerPrincipal(source.getCallerPrincipal());
    out.setUpdatedAt(source.getUpdatedAt());
    out.setExecutionStartTime(source.getExecutionStartTime());
    out.setExecutionEndTime(source.getExecutionEndTime());
    out.setExecutionDurationMs(source.getExecutionDurationMs());
    out.setQueueWaitMs(source.getQueueWaitMs());
    out.setResultType(source.getResultType());
    out.setRowVersion(source.getRowVersion());
    out.setClaimSeq(source.getClaimSeq());
    out.setVersion(source.getVersion());
    out.setSignalKey(source.getSignalKey());
    out.setSignalTimeout(source.getSignalTimeout());
    out.setSignalPayloadType(source.getSignalPayloadType());
    out.setSignalOutcome(source.getSignalOutcome());
    out.setSignalRejectionReason(source.getSignalRejectionReason());
    out.setSignalDeliveredAt(source.getSignalDeliveredAt());
    out.setSignalDeliveredBy(source.getSignalDeliveredBy());
    out.setSignalDeliveryId(source.getSignalDeliveryId());
    out.setTargetMissingSince(source.getTargetMissingSince());
    out.setTerminalStatus(source.getTerminalStatus());
    return out;
  }

  private static String requiredNodeId(String nodeId) {
    if (nodeId == null || nodeId.isBlank()) {
      throw new IllegalArgumentException("node id must not be null or blank");
    }
    return nodeId;
  }

  private void touch(JobEntity job) {
    job.setUpdatedAt(clock.instant());
    job.setVersion(job.getVersion() == null ? 1 : job.getVersion() + 1);
  }

  private void setStatus(JobEntity job, JobStatus target, String error) {
    if (target.isTerminal() && job.getStatus() == JobStatus.RUNNING) {
      Instant end = clock.instant();
      Instant start =
          job.getExecutionStartTime() != null ? job.getExecutionStartTime() : job.getPickedAt();
      if (start == null || start.isAfter(end)) start = end;
      job.setExecutionStartTime(start);
      job.setExecutionEndTime(end);
      job.setExecutionDurationMs(Duration.between(start, end).toMillis());
    }
    transitionStatus(job, target);
    job.setLastError(error);
    touch(job);
  }

  private void transitionStatus(JobEntity job, JobStatus target) {
    if (target.isTerminal() != StatusClassifier.isTerminalStatus(job.getStatus())) {
      job.setRowVersion(job.getRowVersion() + 1);
    }
    recordCancelClaim(job, target);
    job.setStatus(target);
  }

  private void checkBusinessKey(JobEntity job, JobStatus status) {
    if (job.getBusinessKey() == null || status == null || status.isTerminal()) return;
    var holder = findBusinessKeyHolder(job.getBusinessKey());
    if (holder.isPresent() && !holder.get().id().equals(job.getId()))
      throw new BusinessKeyReservationConflictException(job.getBusinessKey());
  }

  @Override
  public synchronized List<JobEntity> findByIds(List<UUID> ids) {
    return ids.stream()
        .distinct()
        .map(jobs::get)
        .filter(Objects::nonNull)
        .map(this::restore)
        .toList();
  }

  @Override
  public synchronized void delete(UUID id) {
    if (holds.containsKey(id)) throw new IllegalStateException("Business key is held for " + id);
    payloads.remove(id);
    completionTokens.remove(id);
    guardedFailureReceipts.remove(id);
    jobs.remove(id);
    logs.removeIf(log -> id.equals(log.getJobId()));
    executions.remove(id);
    crashCounts.remove(id);
    canceledClaims.remove(id);
  }

  @Override
  public synchronized int deleteJobsByIds(List<UUID> ids) {
    int count = 0;
    for (UUID id : ids)
      if (jobs.containsKey(id) && !holds.containsKey(id)) {
        delete(id);
        count++;
      }
    return count;
  }

  @Override
  public synchronized int deleteTagsByJobId(UUID id) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getTags() == null || job.getTags().isEmpty()) return 0;
    int n = job.getTags().size();
    job.setTags(new ArrayList<>());
    touch(job);
    return n;
  }

  @Override
  public synchronized void bulkInsert(List<JobEntity> batch) {
    batch.forEach(JobWriteSupport::requireOrdinaryJob);
    var ids = new LinkedHashSet<UUID>();
    var iks = new LinkedHashSet<String>();
    var bks = new LinkedHashSet<String>();
    for (JobEntity job : batch) {
      JobWriteSupport.assignIdIfMissing(job);
      if (!ids.add(job.getId()) || jobs.containsKey(job.getId()))
        throw new IllegalStateException("Duplicate job id " + job.getId());
      checkBusinessKey(job, job.getStatus());
      if (job.getBusinessKey() != null
          && !job.getStatus().isTerminal()
          && !bks.add(job.getBusinessKey()))
        throw new BusinessKeyReservationConflictException(job.getBusinessKey());
      if (job.getIdempotencyKey() != null
          && (!iks.add(job.getIdempotencyKey())
              || idempotencyKeys.containsKey(job.getIdempotencyKey())))
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey());
    }
    var stagedRows = new ArrayList<JobEntity>();
    var stagedPayloads = new HashMap<UUID, StoredPayloads>();
    for (JobEntity job : batch) {
      prepareNewJob(job);
      JobEntity row = copy(job);
      row.setTargetMissingSince(null);
      stagedPayloads.put(row.getId(), StoredPayloads.capture(row));
      stagedRows.add(row);
    }
    stagedRows.forEach(row -> publishNewJob(row, stagedPayloads.get(row.getId())));
  }

  @Override
  public synchronized void updateJobStatus(UUID id, JobStatus status, String error) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus().isTerminal()) return;
    if (status == JobStatus.CANCELED) cancelJob(id);
    else if (status == JobStatus.FAILED) markJobFailedTerminal(id, error, 0, null);
    else if (status == JobStatus.SUCCEEDED) markJobSucceededMinimal(id, null, null, null, null);
    else setStatus(job, status, error == null ? job.getLastError() : error);
  }

  @Override
  public synchronized boolean tryPickUpJob(UUID id, String nodeId) {
    String owner = requiredNodeId(nodeId);
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.PENDING) return false;
    job.setPickedBy(owner);
    job.setPickedAt(clock.instant());
    job.setExecutionStartTime(clock.instant());
    job.setClaimSeq(job.getClaimSeq() + 1);
    setStatus(job, JobStatus.RUNNING, null);
    return true;
  }

  @Override
  public synchronized boolean resetRunningJob(UUID id, String nodeId, long claim) {
    String owner = requiredNodeId(nodeId);
    JobEntity job = jobs.get(id);
    if (job == null
        || job.getStatus() != JobStatus.RUNNING
        || !owner.equals(job.getPickedBy())
        || !Objects.equals(claim, job.getClaimSeq())) return false;
    job.setPickedBy(null);
    job.setPickedAt(null);
    setStatus(job, JobStatus.PENDING, null);
    return true;
  }

  @Override
  public synchronized int cancelJobsByTag(String tag) {
    int count = 0;
    for (JobEntity job : jobs.values()) {
      if (job.getJobType() != JobExecutionType.RECURRING
          && job.getStatus() != JobStatus.RUNNING
          && !job.getStatus().isTerminal()
          && job.getTags() != null
          && job.getTags().contains(tag)
          && cancelJob(job.getId())) count++;
    }
    return count;
  }

  @Override
  public synchronized ClaimRetryResult retryClaim(ClaimRetry retry) {
    JobEntity job = jobs.get(retry.jobId());
    if (job == null
        || job.getStatus() != JobStatus.RUNNING
        || !Objects.equals(job.getClaimSeq(), retry.claimSeq())
        || job.getAttempts() != retry.expectedAttempts()) {
      return wasCanceledUnderClaim(retry.jobId(), retry.claimSeq())
          ? ClaimRetryResult.CANCELED_UNDER_CLAIM
          : ClaimRetryResult.SUPERSEDED;
    }
    if (job.getJobType() == JobExecutionType.BATCH_CHILD && job.getDependsOn() != null) {
      JobStatus parent = getJobStatus(job.getDependsOn());
      if (parent != JobStatus.PENDING && parent != JobStatus.PAUSED)
        return ClaimRetryResult.parentClosed(job.getDependsOn(), parent);
    }
    if (retry.failedExecution() != null) saveExecution(retry.failedExecution().toEntity());
    reschedule(job, retry.error(), retry.scheduledTime(), retry.attemptsToStore());
    if (!retry.alreadyCharged()) touch(job);
    return ClaimRetryResult.SCHEDULED;
  }

  @Override
  public synchronized boolean scheduleJobRetry(
      UUID id, String error, Instant time, int attempts, Long claim) {
    JobEntity job = jobs.get(id);
    if (job == null
        || (job.getStatus() != JobStatus.RUNNING && job.getStatus() != JobStatus.WAITING)
        || (claim != null && !claim.equals(job.getClaimSeq()))) return false;
    reschedule(job, error, time, attempts);
    return true;
  }

  private void reschedule(JobEntity job, String error, Instant time, int attempts) {
    JobEntity parent = jobs.get(job.getDependsOn());
    boolean paused =
        job.getJobType() == JobExecutionType.BATCH_CHILD
            && parent != null
            && parent.getStatus() == JobStatus.PAUSED;
    job.setPausedFromStatus(paused ? JobStatus.PENDING : null);
    job.setPickedBy(null);
    job.setPickedAt(null);
    job.setScheduledTime(time);
    job.setAttempts(attempts);
    setStatus(job, paused ? JobStatus.PAUSED : JobStatus.PENDING, error);
  }

  @Override
  public synchronized boolean releaseClaim(
      UUID id, String reason, Instant time, int attempts, long claim) {
    JobEntity job = jobs.get(id);
    return job != null
        && job.getStatus() == JobStatus.RUNNING
        && job.getAttempts() == attempts
        && scheduleJobRetry(id, reason, time, attempts, claim);
  }

  @Override
  public synchronized boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    if (!releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq)) return false;
    JobEntity job = jobs.get(id);
    if (job.getTargetMissingSince() == null) job.setTargetMissingSince(missingSince);
    return true;
  }

  @Override
  public synchronized boolean markMissingTarget(UUID id, Instant missingSince) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus().isTerminal()) return false;
    if (job.getTargetMissingSince() == null) job.setTargetMissingSince(missingSince);
    return true;
  }

  @Override
  public synchronized boolean clearMissingTarget(UUID id, long claimSeq) {
    JobEntity job = jobs.get(id);
    if (job == null
        || job.getStatus() != JobStatus.RUNNING
        || !Objects.equals(job.getClaimSeq(), claimSeq)) return false;
    job.setTargetMissingSince(null);
    return true;
  }

  @Override
  public synchronized boolean resetFailedToPending(UUID id) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.FAILED) return false;
    checkBusinessKey(job, JobStatus.PENDING);
    crashCounts.remove(id);
    job.setPausedFromStatus(null);
    job.setAttempts(0);
    job.setTargetMissingSince(null);
    job.setPickedAt(null);
    job.setPickedBy(null);
    job.setExecutionStartTime(null);
    job.setExecutionEndTime(null);
    job.setExecutionDurationMs(null);
    job.setQueueWaitMs(null);
    job.setScheduledTime(clock.instant());
    setStatus(job, JobStatus.PENDING, null);
    return true;
  }

  @Override
  public synchronized int resetFailedToPending(JobFilter filter, int limit) {
    JobFilter failed = BulkRetryFilters.normalize(filter, limit);
    if (failed == null) return 0;
    var selected = FailedJobSelection.select(jobs.values(), failed, limit);
    var keys = new LinkedHashSet<String>();
    for (JobEntity row : selected) {
      checkBusinessKey(row, JobStatus.PENDING);
      if (row.getBusinessKey() != null && !keys.add(row.getBusinessKey()))
        throw new BusinessKeyReservationConflictException(row.getBusinessKey());
    }
    selected.forEach(row -> resetFailedToPending(row.getId()));
    return selected.size();
  }

  @Override
  public synchronized boolean markJobFailedTerminal(
      UUID id, String error, int attempts, Long claim) {
    JobEntity job = jobs.get(id);
    if (job == null
        || job.getStatus() != JobStatus.RUNNING
        || (claim != null && !claim.equals(job.getClaimSeq()))) return false;
    job.setAttempts(attempts);
    setStatus(job, JobStatus.FAILED, error);
    return true;
  }

  @Override
  public synchronized boolean markJobSucceededAndUpdateBatch(
      UUID id,
      String json,
      String type,
      Instant start,
      Instant end,
      Long duration,
      Long wait,
      UUID batch) {
    if (!jobs.containsKey(id) || jobs.get(id).getStatus() != JobStatus.RUNNING) return false;
    throw new UnsupportedOperationException("Batch counters require a batch store");
  }

  @Override
  public synchronized boolean transitionToPaused(UUID id, JobStatus expected) {
    if (expected == JobStatus.PAUSED) throw new IllegalArgumentException("Already paused");
    JobEntity job = jobs.get(id);
    if (job == null
        || expected.isTerminal()
        || expected == JobStatus.WAITING
        || job.getStatus() != expected) return false;
    job.setPausedFromStatus(expected);
    setStatus(job, JobStatus.PAUSED, null);
    return true;
  }

  @Override
  public synchronized boolean transitionFromPaused(UUID id, JobStatus target) {
    if (target == JobStatus.PAUSED || target == JobStatus.WAITING || target.isTerminal())
      throw new IllegalArgumentException("Invalid resume target: " + target);
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.PAUSED) return false;
    job.setPausedFromStatus(null);
    setStatus(job, target, null);
    return true;
  }

  @Override
  public synchronized JobStatus transitionFromPausedAtomic(UUID id) {
    JobEntity job = jobs.get(id);
    if (job == null || job.getStatus() != JobStatus.PAUSED) return null;
    JobStatus target =
        job.getPausedFromStatus() == null ? JobStatus.PENDING : job.getPausedFromStatus();
    return transitionFromPaused(id, target) ? target : null;
  }
}
