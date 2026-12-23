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
package run.ratchet.store.sql.api;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.transaction.Transactional;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.context.StoreKeyValidation;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.dto.OutboxEventRead;
import run.ratchet.store.dto.PartitionGenerationWrite;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.PartitionEntity;
import run.ratchet.store.entity.PartitionSetEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.ClaimSettlement;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.RatchetEntityManagerProvider;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.sql.AbstractSqlStoreContext;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlDialects;
import run.ratchet.store.sql.SqlEventOutbox;
import run.ratchet.store.sql.SqlJobCompletion;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.sql.SqlStoreBootstrap;
import run.ratchet.store.sql.SqlStoredKeyValidation;
import run.ratchet.store.util.ExtensionValidation;

/**
 * Transaction boundary for all SQL stores. Each operation joins the caller unless overridden here.
 */
@ApplicationScoped
@Transactional
public class SqlJobStoreImpl implements SqlJobStore {

  private final RatchetEntityManagerProvider entityManagerProvider;
  private final MetricsCollector metricsCollector;
  private final RatchetOptions options;
  private EntityManager em;

  private AbstractSqlStoreContext context;
  private SqlDialectCodec dialect;
  private SqlOperations operations;

  /** No-arg constructor required by CDI normal-scope proxying. Not for direct use. */
  protected SqlJobStoreImpl() {
    this.entityManagerProvider = null;
    this.metricsCollector = null;
    this.options = null;
  }

  @Inject
  SqlJobStoreImpl(
      RatchetEntityManagerProvider entityManagerProvider,
      MetricsCollector metricsCollector,
      RatchetOptions options) {
    this.entityManagerProvider = entityManagerProvider;
    this.metricsCollector = metricsCollector;
    this.options = options;
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public Optional<ClaimState> currentClaim(UUID jobId) {
    return operations.jobs().currentClaim(jobId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public ClaimSettlement settleClaim(UUID jobId, String nodeId, long claimSeq) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.lifecycle().settleClaim(jobId, nodeId, claimSeq);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public TerminalOutcome terminalOutcome(UUID jobId, long claimSeq) {
    return context.reportingTransientFailures(
        "terminal outcome", () -> SqlJobCompletion.terminalOutcome(em, jobId, claimSeq, dialect));
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public StateWriteResult writeClaimState(
      UUID jobId,
      String namespace,
      String state,
      long expectedClaimSeq,
      @Nullable Integer expectedVersion) {
    ExtensionValidation.requireNamespace(namespace);
    ExtensionValidation.requireState(state);
    if (expectedVersion != null && expectedVersion < 0) {
      throw new IllegalArgumentException(
          "expectedVersion must be non-negative: " + expectedVersion);
    }
    if (!context.reportingTransientFailures(
        "lock live claim",
        () -> SqlJobCompletion.lockLiveClaim(em, jobId, expectedClaimSeq, dialect))) {
      return StateWriteResult.SUPERSEDED;
    }
    return operations.extensions().writeClaimState(jobId, namespace, state, expectedVersion);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public void requireJoinedTransaction() {
    if (!em.isJoinedToTransaction()) {
      throw new IllegalStateException("Store entity manager is not joined to the transaction");
    }
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public Optional<StoredJob> findStoredJobForCompletion(UUID id) {
    return operations.jobs().findStoredJobForCompletion(id);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<JobMetadata> findMetadataByIdsForCompletion(List<UUID> ids) {
    return operations.jobs().findMetadataByIdsForCompletion(ids);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<JobMetadata> findDependantMetadataForCompletion(
      UUID parentJobId, int limit, int offset) {
    return operations.jobs().findDependantMetadataForCompletion(parentJobId, limit, offset);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId) {
    return operations.auxiliary().findConditionsForCompletion(parentJobId);
  }

  @Override
  // The conflict is raised before any write and must not mark the caller's transaction.
  @Transactional(
      dontRollbackOn = {
        BusinessKeyReservationConflictException.class,
        DuplicateIdempotencyKeyException.class
      })
  public JobEntity create(JobEntity job) {
    return operations.jobs().create(job);
  }

  @Override
  public JobEntity save(JobEntity job) {
    return operations.jobs().save(job);
  }

  @Override
  public Optional<JobEntity> findById(UUID id) {
    return operations.jobs().findById(id);
  }

  @Override
  public Optional<JobEntity> findByIdLatest(UUID id) {
    return operations.jobs().findByIdLatest(id);
  }

  @Override
  public Optional<StoredJob> findStoredJob(UUID id) {
    return operations.jobs().findStoredJob(id);
  }

  @Override
  public List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    return operations.jobs().findMetadataByIds(ids);
  }

  @Override
  public List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset) {
    return operations.jobs().findDependantMetadata(parentJobId, limit, offset);
  }

  @Override
  public Optional<JobMetadata> findMetadataById(UUID id) {
    return operations.jobs().findMetadataById(id);
  }

  @Override
  public void delete(UUID id) {
    operations.jobs().delete(id);
  }

  @Override
  public JobStatus getJobStatus(UUID id) {
    return operations.jobs().getJobStatus(id);
  }

  @Override
  public boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return operations.jobs().wasCanceledUnderClaim(id, claimSeq);
  }

  @Override
  public List<JobEntity> findByIds(List<UUID> ids) {
    return operations.jobs().findByIds(ids);
  }

  @Override
  public Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    return operations.jobs().findBusinessKeyHolder(businessKey);
  }

  @Override
  public Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey) {
    return operations.jobs().findOriginalJobIdByIdempotencyKey(idempotencyKey);
  }

  @Override
  public Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    return operations.jobs().findByIdempotencyKey(idempotencyKey);
  }

  @Override
  public List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return operations.jobs().findDependants(parentJobId, limit, offset);
  }

  @Override
  public Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
    return operations.recurringJobs().findEarliestRecurringNextFire(annotationKeys);
  }

  @Override
  public Set<String> findRecurringAnnotationKeys() {
    return operations.recurringJobs().findRecurringAnnotationKeys();
  }

  @Override
  public long countPendingJobs() {
    return operations.jobs().countPendingJobs();
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    return operations.jobs().countJobsByStatus(status);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    return operations.jobs().countJobsByStatuses();
  }

  @Override
  public long countActiveJobs(JobExecutionType jobType) {
    return operations.jobs().countActiveJobs(jobType);
  }

  @Override
  public long countActiveNodes() {
    return operations.jobs().countActiveNodes();
  }

  @Override
  public long countReadyJobs(Instant now) {
    return operations.jobs().countReadyJobs(now);
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return operations.jobs().countStuckJobs(stuckThreshold);
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return operations.jobs().countLongRunningJobs(threshold);
  }

  @Override
  public long countPendingBatchChildren() {
    return operations.jobs().countPendingBatchChildren();
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    return operations.jobs().countPendingJobsByPriority(priority);
  }

  @Override
  public Map<JobPriority, Long> countPendingJobsByPriorities() {
    return operations.jobs().countPendingJobsByPriorities();
  }

  @Override
  public long countPendingJobsByType(JobExecutionType jobType) {
    return operations.jobs().countPendingJobsByType(jobType);
  }

  @Override
  public Map<JobExecutionType, Long> countPendingJobsByTypes() {
    return operations.jobs().countPendingJobsByTypes();
  }

  @Override
  public long countJobsByStatusSince(JobStatus status, Instant since) {
    return operations.jobs().countJobsByStatusSince(status, since);
  }

  @Override
  public long countJobsWithRetries() {
    return operations.jobs().countJobsWithRetries();
  }

  @Override
  public double getRetryRateStats(Instant since) {
    return operations.jobs().getRetryRateStats(since);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    return operations.jobs().getAverageProcessingTime(since);
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    return operations.jobs().getAverageBatchSize(since);
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    return operations.jobs().getOldestPendingJobTime();
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile, Instant since) {
    return operations.jobs().getQueueWaitTimePercentile(percentile, since);
  }

  @Override
  public void bulkInsert(List<JobEntity> jobsToInsert) {
    operations.jobs().bulkInsert(jobsToInsert);
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    return operations.jobs().deleteJobsByIds(ids);
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    return operations.jobs().deleteDlqOlderThan(cutoff);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    return operations.jobs().closeStaleExecutions(cutoff, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    return operations.jobs().resetOrphanJobsBefore(cutoff, maxCrashRedeliveries, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.jobs().resetOrphanJobsForNode(nodeId, maxCrashRedeliveries, limit);
  }

  @Override
  public List<JobEntity> claimNextBatch(int limit, String nodeId, NodeTagFilter tagFilter) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.claims().claimNextBatch(limit, nodeId, tagFilter);
  }

  @Override
  public List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations
        .claims()
        .claimNextBatchOptimized(jobType, limit, nodeId, tagFilter, executionTargetFilter);
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    operations.lifecycle().updateJobStatus(id, status, errorMessage);
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return operations.lifecycle().compareAndSwapStatus(id, expected, newStatus, error);
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return operations.lifecycle().incrementRetryAttempt(id, expectedClaimSeq, expectedAttempts);
  }

  @Override
  public boolean tryPickUpJob(UUID id, String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.lifecycle().tryPickUpJob(id, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean wasCompletionCommitted(
      UUID jobId, JobStatus status, long claimSeq, UUID commitToken) {
    return context.reportingTransientFailures(
        "check completion",
        () ->
            SqlJobCompletion.wasCompletionCommitted(
                em, jobId, status, claimSeq, commitToken, dialect));
  }

  @Override
  public JobCompletionResult commitCompletion(JobCompletionPlan plan) {
    return context.reportingTransientFailures(
        "commit completion",
        () ->
            SqlJobCompletion.commit(
                em,
                this,
                this,
                plan,
                dialect,
                dependency -> SqlJobCompletion.writeDependencyPayload(em, dependency, dialect)));
  }

  @Override
  public boolean markJobSucceeded(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    return operations
        .lifecycle()
        .markJobSucceeded(id, resultJson, resultType, start, end, durationMs, queueWaitMs);
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return operations.lifecycle().markJobSucceededMinimal(id, start, end, durationMs, queueWaitMs);
  }

  @Override
  public boolean markJobSucceededAndUpdateBatch(
      UUID jobId,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs,
      UUID batchId) {
    return operations
        .lifecycle()
        .markJobSucceededAndUpdateBatch(
            jobId, resultJson, resultType, start, end, durationMs, queueWaitMs, batchId);
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id, String terminalError, int totalAttempts, @Nullable Long expectedClaimSeq) {
    return operations
        .lifecycle()
        .markJobFailedTerminal(id, terminalError, totalAttempts, expectedClaimSeq);
  }

  @Override
  public boolean cancelJob(UUID id) {
    return operations.lifecycle().cancelJob(id);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return operations
        .lifecycle()
        .releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq);
  }

  @Override
  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return operations
        .lifecycle()
        .releaseClaimForMissingTarget(
            id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince);
  }

  @Override
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return operations.lifecycle().markMissingTarget(id, missingSince);
  }

  @Override
  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return operations.lifecycle().clearMissingTarget(id, claimSeq);
  }

  @Override
  public boolean releaseClaimWithFailedExecution(
      FailedExecution execution,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    if (!releaseClaim(execution.jobId(), reason, scheduledTime, expectedAttempts, claimSeq)) {
      return false;
    }
    finishFailedExecution(execution, claimSeq);
    return true;
  }

  @Override
  public Optional<Boolean> releaseClaimWithSucceededExecution(
      SucceededExecution execution, Instant scheduledTime, int expectedAttempts, long claimSeq) {
    return Optional.of(
        operations
            .lifecycle()
            .releaseClaimAfter(
                execution.jobId(),
                scheduledTime,
                expectedAttempts,
                claimSeq,
                () ->
                    operations
                        .auxiliary()
                        .executionHistory()
                        .finishSucceededExecution(execution, claimSeq)));
  }

  @Override
  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    ClaimRetryResult result = operations.lifecycle().retryClaim(retry);
    var failedExecution = retry.failedExecution();
    if (result.disposition() == RetryDisposition.SCHEDULED && failedExecution != null) {
      if (failedExecution.existingClaimOnly()) {
        finishFailedExecution(failedExecution, retry.claimSeq());
      } else {
        operations.auxiliary().saveExecution(failedExecution.toEntity());
      }
    }
    return result;
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    return operations
        .lifecycle()
        .scheduleJobRetry(id, error, newScheduledTime, attempts, expectedClaimSeq);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    return operations
        .lifecycle()
        .retryWaitingAfterSignalTimeout(
            id, error, scheduledTime, expectedAttempts, expectedVersion);
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    return operations.lifecycle().resetFailedToPending(id);
  }

  @Override
  public int resetFailedToPending(JobFilter filter, int limit) {
    return operations.lifecycle().resetFailedToPending(filter, limit);
  }

  @Override
  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.lifecycle().resetRunningJob(id, nodeId, expectedClaimSeq);
  }

  @Override
  public int resetRunningJobs(String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.lifecycle().resetRunningJobs(nodeId);
  }

  @Override
  public int cancelJobsByTag(String tag) {
    return operations.lifecycle().cancelJobsByTag(tag);
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    return operations.recurringJobs().cancelRecurringJobsByTag(tag);
  }

  @Override
  public int cancelRecurringJobsByApplicationTag(String tag, UnaryOperator<String> normalize) {
    return operations.recurringJobs().cancelRecurringJobsByApplicationTag(tag, normalize);
  }

  @Override
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    return operations.recurringJobs().cancelRecurringJobsByBusinessKeys(businessKeys);
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> registeredIds, Instant nodeStartTime) {
    return operations
        .recurringJobs()
        .cancelOrphanedRecurringAnnotationJobs(registeredIds, nodeStartTime);
  }

  @Override
  public boolean transitionToPaused(UUID id, JobStatus expected) {
    return operations.lifecycle().transitionToPaused(id, expected);
  }

  @Override
  public boolean transitionFromPaused(UUID id, JobStatus target) {
    return operations.lifecycle().transitionFromPaused(id, target);
  }

  @Override
  public JobStatus transitionFromPausedAtomic(UUID id) {
    return operations.lifecycle().transitionFromPausedAtomic(id);
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    return operations.recurringJobs().pauseRecurring(id);
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    return operations.recurringJobs().resumeRecurring(id);
  }

  @Override
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    return operations.batches().findSucceededChildResults(batchId, afterJobId, limit);
  }

  @Override
  public boolean claimFold(UUID batchId, Instant now, Instant staleBefore) {
    return operations.batches().claimFold(batchId, now, staleBefore);
  }

  @Override
  public BatchEntity saveBatch(BatchEntity batch) {
    return operations.batches().saveBatch(batch);
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    return operations.batches().findBatchById(batchId);
  }

  @Override
  public BatchProgress incrementCompletedAtomic(UUID batchId) {
    return operations.batches().incrementCompletedAtomic(batchId);
  }

  @Override
  public BatchProgress incrementFailedAtomic(UUID batchId) {
    return operations.batches().incrementFailedAtomic(batchId);
  }

  @Override
  public int cancelBatchChildren(UUID batchId) {
    return operations.batches().cancelBatchChildren(batchId);
  }

  @Override
  public int pauseBatchChildren(UUID batchId) {
    return operations.batches().pauseBatchChildren(batchId);
  }

  @Override
  public int resumeBatchChildren(UUID batchId) {
    return operations.batches().resumeBatchChildren(batchId);
  }

  @Override
  public void closeBatch(UUID batchId) {
    operations.batches().closeBatch(batchId);
  }

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    return operations.batches().markBatchCompleteIfReady(batchId);
  }

  @Override
  public List<UUID> findRecoverableBatchIds(@Nullable UUID afterBatchId, int limit) {
    return operations.batches().findRecoverableBatchIds(afterBatchId, limit);
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    return operations.batches().updateBatchTotalItems(batchId, totalItems);
  }

  @Override
  public BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics) {
    return operations.batches().saveBatchMetrics(metrics);
  }

  @Override
  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return operations.batches().findBatchMetrics(batchId);
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    operations.batches().addChildExecutionTime(batchId, durationMs);
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    operations.batches().finalizeBatchMetrics(batchId);
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    operations.batches().updateBatchMetricsChildCount(batchId, childCount);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    return operations.nodeLocks().tryLock(name, ttl, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void unlock(String name, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    operations.nodeLocks().unlock(name, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public Optional<Boolean> releaseLeaseFromInactiveNode(
      String name, String storedOwner, Instant cutoff) {
    return operations
        .nodeLocks()
        .releaseLeaseFromInactiveNode(
            StoreKeyValidation.requireStoredKey(name, "lock name"),
            StoreKeyValidation.requireStoredKey(storedOwner, "node id"),
            Objects.requireNonNull(cutoff, "cutoff"));
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean renewLock(String name, Duration extension, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    return operations.nodeLocks().renewLock(name, extension, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void upsertHeartbeat(String nodeId, Instant ts) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    operations.nodeLocks().upsertHeartbeat(nodeId, ts);
  }

  @Override
  public Optional<NodeEntity> findNodeById(String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.nodeLocks().findNodeById(nodeId);
  }

  @Override
  public List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    return operations.nodeLocks().findInactiveNodesSince(cutoff);
  }

  @Override
  public List<NodeEntity> findAllNodes(int limit) {
    return operations.nodeLocks().findAllNodes(limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteInactiveNodesSince(Instant cutoff) {
    return operations.nodeLocks().deleteInactiveNodesSince(cutoff);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return operations.nodeLocks().deleteInactiveNodesByIds(nodeIds);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteInactiveNodesByIds(Collection<String> nodeIds, Instant cutoff) {
    Objects.requireNonNull(cutoff, "cutoff");
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return operations.nodeLocks().deleteInactiveNodesByIds(nodeIds, cutoff);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void validateStoredKeys() {
    try {
      SqlStoredKeyValidation.validate(em, dialect);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("validate stored keys", e);
    }
  }

  @Override
  public Instant getDatabaseTime() {
    return operations.nodeLocks().getDatabaseTime();
  }

  @Override
  public int archiveAndDeleteJobsBatch(List<UUID> jobIds, String reason, String archivedBy) {
    return operations.archives().archiveAndDeleteJobsBatch(jobIds, reason, archivedBy);
  }

  @Override
  public List<UUID> findJobIdsForArchiving(Instant olderThan, int limit) {
    return operations.archives().findJobIdsForArchiving(olderThan, limit);
  }

  @Override
  public long countJobsForArchiving(Instant olderThan) {
    return operations.archives().countJobsForArchiving(olderThan);
  }

  @Override
  public Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId) {
    return operations.archives().findArchivedJob(originalJobId);
  }

  @Override
  public List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit) {
    return operations.archives().findArchivedJobs(targetClass, businessKey, from, to, limit);
  }

  @Override
  public int purgeArchivedJobs(Instant olderThan) {
    return operations.archives().purgeArchivedJobs(olderThan);
  }

  @Override
  public boolean beginClaimExecution(
      UUID executionId,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int attemptNumber,
      Instant startedAt) {
    return operations
        .auxiliary()
        .executionHistory()
        .beginClaimExecution(executionId, jobId, claimSeq, nodeId, attemptNumber, startedAt);
  }

  @Override
  public boolean finishCanceledExecution(
      UUID executionId, UUID jobId, long claimSeq, Instant endedAt) {
    return operations
        .auxiliary()
        .executionHistory()
        .finishCanceledExecution(executionId, jobId, claimSeq, endedAt);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean hasClaimAfter(UUID jobId, long claimSeq) {
    return operations.auxiliary().executionHistory().hasClaimAfter(jobId, claimSeq);
  }

  @Override
  public boolean finishFailedExecution(FailedExecution execution, long claimSeq) {
    return operations.auxiliary().executionHistory().finishFailedExecution(execution, claimSeq);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int closeCanceledExecutionsForNode(String nodeId, Instant endedAt, int limit) {
    return operations
        .auxiliary()
        .executionHistory()
        .closeCanceledExecutionsForNode(nodeId, endedAt, limit);
  }

  @Override
  public JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    return operations.auxiliary().saveExecution(execution);
  }

  @Override
  public List<JobExecutionEntity> findExecutionsByJobId(UUID jobId, int limit, int offset) {
    return operations.auxiliary().findExecutionsByJobId(jobId, limit, offset);
  }

  @Override
  public Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    return operations.auxiliary().findLatestExecution(jobId);
  }

  @Override
  public int countExecutionAttempts(UUID jobId) {
    return operations.auxiliary().countExecutionAttempts(jobId);
  }

  @Override
  public void appendLog(JobLogEntity log) {
    operations.auxiliary().appendLog(log);
  }

  @Override
  public int purgeLogsOlderThan(Instant cutoff) {
    return operations.auxiliary().purgeLogsOlderThan(cutoff);
  }

  @Override
  public void insertTags(UUID jobId, List<String> tagsToInsert) {
    operations.tags().insertTags(jobId, tagsToInsert);
  }

  @Override
  public int deleteTagsByJobId(UUID jobId) {
    return operations.tags().deleteTagsByJobId(jobId);
  }

  @Override
  public List<UUID> findJobIdsByTag(String tag, int limit, int offset) {
    return operations.tags().findJobIdsByTag(tag, limit, offset);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatusForTag(String tag) {
    return operations.jobs().countJobsByStatusForTag(tag);
  }

  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    return operations.jobs().countJobsByParamForTag(tag, paramKey);
  }

  @Override
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    return operations.jobs().countJobsByExecutionNodeForTag(tag);
  }

  @Override
  public WorkflowConditionEntity saveCondition(WorkflowConditionEntity condition) {
    return operations.auxiliary().saveCondition(condition);
  }

  @Override
  public WorkflowConditionEntity findConditionById(UUID id) {
    return operations.auxiliary().findConditionById(id);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return operations.auxiliary().findConditionsByParentJobId(parentJobId);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return operations.auxiliary().findConditionsByChildJobId(childJobId);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByType(
      UUID parentJobId, WorkflowCondition.ConditionType type) {
    return operations.auxiliary().findConditionsByType(parentJobId, type);
  }

  @Override
  public void deleteConditionById(UUID id) {
    operations.auxiliary().deleteConditionById(id);
  }

  @Override
  public void deleteConditionsByParentJobId(UUID parentJobId) {
    operations.auxiliary().deleteConditionsByParentJobId(parentJobId);
  }

  @Override
  public void deleteConditionsByChildJobId(UUID childJobId) {
    operations.auxiliary().deleteConditionsByChildJobId(childJobId);
  }

  @Override
  public long countConditionsByParentJobId(UUID parentJobId) {
    return operations.auxiliary().countConditionsByParentJobId(parentJobId);
  }

  @Override
  public AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations.auxiliary().tryAcquirePermit(resource, jobId, claimSeq, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public List<WokenWaiter> wakeWaiters(String resource) {
    return operations.auxiliary().wakeWaiters(resource);
  }

  @Override
  public List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    return operations.auxiliary().findResourcesWithWaiters(after, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    return operations
        .auxiliary()
        .sweepUnownedPermits(
            StoreKeyValidation.requireStoredKey(nodeId, "node id"), after, limit, workerUsesPermit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteStaleWaiters(int limit) {
    return operations.auxiliary().deleteStaleWaiters(limit);
  }

  @Override
  public void releasePermit(String resource, UUID jobId, long claimSeq) {
    operations.auxiliary().releasePermit(resource, jobId, claimSeq);
  }

  @Override
  public int getPermitRetryDelay(String resource) {
    return operations.auxiliary().getPermitRetryDelay(resource);
  }

  @Override
  public Optional<ResourceLimit> findResourceLimit(String name) {
    return operations.auxiliary().findResourceLimit(name);
  }

  @Override
  public List<ResourceLimit> listResourceLimits() {
    return operations.auxiliary().listResourceLimits();
  }

  @Override
  public void configureResource(
      String name, int maxConcurrent, int retryDelayMs, String description) {
    operations.auxiliary().configureResource(name, maxConcurrent, retryDelayMs, description);
  }

  @Override
  public int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
    return operations.auxiliary().cleanupPermitsOfMissingNodes(acquiredBefore);
  }

  @Override
  public int cleanupOrphanedPermits(List<String> staleNodeIds) {
    staleNodeIds =
        staleNodeIds.stream()
            .map(id -> StoreKeyValidation.requireStoredKey(id, "node id"))
            .toList();
    return operations.auxiliary().cleanupOrphanedPermits(staleNodeIds);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int cleanupOrphanedPermits(List<String> staleNodeIds, Instant cutoff) {
    return operations.auxiliary().cleanupOrphanedPermits(lockInactiveNodes(staleNodeIds, cutoff));
  }

  @Override
  public List<JobEntity> searchJobs(JobFilter filter, int limit, int offset) {
    return operations.query().searchJobs(filter, limit, offset);
  }

  @Override
  public List<StoredJob> searchStoredJobs(JobFilter filter, int limit, int offset) {
    return operations.query().searchStoredJobs(filter, limit, offset);
  }

  @Override
  public long countJobs(JobFilter filter) {
    return operations.query().countJobs(filter);
  }

  @Override
  public List<ExpiredSignalWait> findTimedOutSignalJobs(
      Instant now, int limit, @Nullable ExpiredSignalWait after) {
    return operations.signals().findTimedOutSignalJobs(now, limit, after);
  }

  @Override
  public int deliverSignalById(
      UUID jobId,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    return operations
        .signals()
        .deliverSignalById(
            jobId,
            payload,
            payloadType,
            outcome,
            rejectionReason,
            deliveredBy,
            deliveredAt,
            deliveryId);
  }

  @Override
  public int deliverSignalByKey(
      String signalKey,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    return operations
        .signals()
        .deliverSignalByKey(
            signalKey,
            payload,
            payloadType,
            outcome,
            rejectionReason,
            deliveredBy,
            deliveredAt,
            deliveryId);
  }

  @Override
  public List<JobEntity> findJobsBySignalDeliveryId(String deliveryId) {
    return operations.signals().findJobsBySignalDeliveryId(deliveryId);
  }

  /** Bootstraps a public dialect factory against its deployment's installed provider. */
  public static SqlJobStore create(
      EntityManager em,
      RatchetOptions options,
      MetricsCollector metrics,
      Class<?> expectedProvider) {
    Objects.requireNonNull(em, "entityManager");
    Objects.requireNonNull(options, "options");
    Objects.requireNonNull(metrics, "metricsCollector");
    var store = new SqlJobStoreImpl(() -> em, metrics, options);
    var installed = SqlDialects.requireSingle(expectedProvider);
    if (!expectedProvider.equals(installed.getClass())) {
      throw new IllegalStateException(
          "Ratchet factory requires "
              + expectedProvider.getName()
              + " but the deployment supplies "
              + installed.getClass().getName());
    }
    store.initialize(installed);
    return store;
  }

  @PostConstruct
  void initialize() {
    initialize(SqlDialects.requireSingle(SqlJobStoreImpl.class));
  }

  private void initialize(SqlStoreBootstrap installed) {
    em = entityManagerProvider.getEntityManager();
    if (em == null) {
      throw new IllegalStateException(
          """
          The provider %s returned no EntityManager. This can happen when the provider was \
          created outside a Jakarta EE component, for example during CDI startup before the \
          web module exists. Ratchet starts from the web module or from RatchetLifecycle.start(). \
          On GlassFish 8 an EAR needs a web module.\
          """
              .formatted(entityManagerProvider.getClass().getName()));
    }
    installed.checkIsolation(em, options);
    var binding = installed.bind(em, options, metricsCollector, this::bulkInsert);
    operations = binding.assemble();
    context = binding.context();
    dialect = binding.codec();
  }

  @Override
  public RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return operations
        .recurringJobs()
        .claimRecurringExecutions(limit, nodeId, tagFilter, annotationKeys, resumeAfter, accept);
  }

  @Override
  public boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
    return operations.recurringJobs().supportsOverlapPolicy(policy);
  }

  @Override
  public Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    return operations.recurringJobs().commitRecurringExecutions(plans);
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    operations.recurringJobs().advanceNextFire(id, nextFire);
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    return operations.recurringJobs().cancelRecurringAndArchive(id, reason);
  }

  @Override
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    return operations.recurringJobs().findArchivedRecurring(id);
  }

  // cancelOrphanedRecurringAnnotationJobs / cancelRecurringJobsByTag /
  // cancelRecurringJobsByBusinessKeys: identical signatures on JobBatchStatusStore and
  // RecurringJobStore; legacy delegates satisfy both.

  @Override
  public boolean cancelRecurringJobByBusinessKey(String businessKey) {
    return operations.recurringJobs().cancelRecurringJobByBusinessKey(businessKey);
  }

  @Override
  public UUID createRecurring(RecurringJobDefinition definition, List<String> tags) {
    return operations.recurringJobs().createRecurring(definition, tags);
  }

  @Override
  public boolean updateRecurring(UUID id, RecurringJobDefinition definition, List<String> tags) {
    return operations.recurringJobs().updateRecurring(id, definition, tags);
  }

  @Override
  public boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    return operations
        .recurringJobs()
        .updateRecurringPreservingExecutionTarget(id, definition, tags);
  }

  @Override
  public Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags) {
    return operations.recurringJobs().replaceRecurringTags(expected, tags);
  }

  @Override
  public Optional<RecurringJobDefinition> getRecurring(UUID id) {
    return operations.recurringJobs().getRecurring(id);
  }

  @Override
  public Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    return operations.recurringJobs().findRecurringByBusinessKey(businessKey);
  }

  @Override
  public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
    return operations.recurringJobs().searchRecurring(filter, limit, offset);
  }

  @Override
  public List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset) {
    return operations.recurringJobs().searchStoredRecurring(filter, limit, offset);
  }

  @Override
  public long countRecurring(JobFilter filter) {
    return operations.recurringJobs().countRecurring(filter);
  }

  @Override
  public List<RecurringJobDefinition> listAll() {
    return operations.recurringJobs().listAll();
  }

  // ---------- JobPropertyStore delegates ----------

  @Override
  public void putProperty(UUID jobId, String key, String value) {
    operations.extensions().putProperty(jobId, key, value);
  }

  @Override
  public Optional<String> getProperty(UUID jobId, String key) {
    return operations.extensions().getProperty(jobId, key);
  }

  @Override
  public Map<String, String> getPropertiesByPrefix(UUID jobId, String prefix) {
    return operations.extensions().getPropertiesByPrefix(jobId, prefix);
  }

  @Override
  public List<OutboxEventRead> findEventsCreatedBefore(Instant cutoff, int limit) {
    return SqlEventOutbox.find(em, cutoff, limit);
  }

  @Override
  public int deleteEvents(Collection<UUID> eventIds) {
    return SqlEventOutbox.delete(em, eventIds, dialect);
  }

  // ---------- JobStateStore delegates ----------

  @Override
  public StateWriteResult initState(
      UUID jobId, String namespace, String initialState, long expectedClaimSeq) {
    return operations.extensions().initState(jobId, namespace, initialState, expectedClaimSeq);
  }

  @Override
  public StateWriteResult updateState(
      UUID jobId, String namespace, String newState, int expectedVersion, long expectedClaimSeq) {
    return operations
        .extensions()
        .updateState(jobId, namespace, newState, expectedVersion, expectedClaimSeq);
  }

  @Override
  public Optional<VersionedState> getState(UUID jobId, String namespace) {
    return operations.extensions().getState(jobId, namespace);
  }

  @Override
  public void initState(UUID jobId, String namespace, String initialState) {
    operations.extensions().initState(jobId, namespace, initialState);
  }

  @Override
  public boolean updateState(UUID jobId, String namespace, String newState, int expectedVersion) {
    return operations.extensions().updateState(jobId, namespace, newState, expectedVersion);
  }

  @Override
  public Optional<PartitionSetEntity> findPartitionSet(String setKey) {
    return operations.partitions().findPartitionSet(setKey);
  }

  @Override
  public Optional<PartitionSetEntity> findPartitionSetById(UUID setId) {
    return operations.partitions().findPartitionSetById(setId);
  }

  @Override
  @Transactional(dontRollbackOn = DuplicateIdempotencyKeyException.class)
  public boolean createOrAdvance(PartitionGenerationWrite write) {
    return operations.partitions().createOrAdvance(write);
  }

  @Override
  public List<PartitionEntity> findPartitions(UUID setId, int afterIndex, int limit) {
    return operations.partitions().findPartitions(setId, afterIndex, limit);
  }

  @Override
  public List<PartitionEntity> findGenerationPartitions(
      UUID setId, int generation, int afterIndex, int limit) {
    return operations.partitions().findGenerationPartitions(setId, generation, afterIndex, limit);
  }

  @Override
  public int sealPartitions(UUID setId, int generation, List<PartitionEntity> outcomes) {
    return operations.partitions().sealPartitions(setId, generation, outcomes);
  }

  @Override
  public boolean markSealed(UUID setId, int generation) {
    return operations.partitions().markSealed(setId, generation);
  }

  @Override
  public List<PartitionSetEntity> findUnsealedSets(UUID afterSetId, int limit) {
    return operations.partitions().findUnsealedSets(afterSetId, limit);
  }

  @Override
  public Optional<PartitionEntity> findPartitionByChild(UUID childJobId) {
    return operations.partitions().findPartitionByChild(childJobId);
  }

  @Override
  public long countBatchChildren(UUID batchId) {
    return operations.partitions().countBatchChildren(batchId);
  }

  @Override
  public long countUnfinishedBatchChildren(UUID batchId) {
    return operations.partitions().countUnfinishedBatchChildren(batchId);
  }

  @Override
  public boolean deletePartitionSet(UUID setId) {
    return operations.partitions().deletePartitionSet(setId);
  }

  @Override
  public boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    return operations.lifecycle().cancelRunningJob(id, keyHeldUntil);
  }

  @Override
  public boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return operations.lifecycle().releaseBusinessKeyHold(jobId, claimSeq);
  }

  @Override
  public int releaseBusinessKeyHolds(List<String> nodeIds) {
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return operations.jobs().releaseBusinessKeyHolds(nodeIds);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int releaseBusinessKeyHolds(List<String> nodeIds, Instant cutoff) {
    return operations.jobs().releaseBusinessKeyHolds(lockInactiveNodes(nodeIds, cutoff));
  }

  private List<String> lockInactiveNodes(List<String> nodeIds, Instant cutoff) {
    Objects.requireNonNull(cutoff, "cutoff");
    return nodeIds.stream()
        .map(id -> StoreKeyValidation.requireStoredKey(id, "node id"))
        .distinct()
        .sorted()
        .filter(id -> operations.nodeLocks().lockInactiveNode(id, cutoff))
        .toList();
  }

  @Override
  public int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return operations.jobs().deleteExpiredBusinessKeyHolds(now, limit);
  }

  @Override
  public Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    return operations.jobs().findStatusesByIds(ids);
  }
}
