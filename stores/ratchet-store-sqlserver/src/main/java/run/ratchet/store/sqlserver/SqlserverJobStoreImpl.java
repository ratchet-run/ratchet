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
package run.ratchet.store.sqlserver;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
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
import org.jboss.logging.Logger;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.IsolationCheckMode;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.internal.StringKeyNormalizer;
import run.ratchet.store.BusinessKeyReservationConflictException;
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
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.PartitionEntity;
import run.ratchet.store.entity.PartitionSetEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.RatchetEntityManagerProvider;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.sql.IsolationCheck;
import run.ratchet.store.sql.SqlEventOutbox;
import run.ratchet.store.sql.SqlJobCompletion;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.ExtensionValidation;

/**
 * Package-private SQL Server CDI implementation behind the public {@link SqlserverJobStore} type.
 *
 * <p>This class is intentionally a CDI/test wiring composite. Cohesive package-private operation
 * classes own the actual SQL for each store area, while this type owns injection, lifecycle, and
 * SPI forwarding.
 *
 * <p>The type-level {@link Transactional} annotation gives forwarded store writes the default
 * {@code REQUIRED} boundary. Read methods deliberately do NOT override with {@code SUPPORTS}: the
 * MySQL sibling was confirmed via bisect to hang under that override on JTA-managed EclipseLink
 * containers (Payara, GlassFish, OpenLiberty) — the borrowed pool connection is returned with
 * auto-commit disabled, leaving an open transaction holding metadata locks on subsequent writes.
 * SQL Server uses the same EclipseLink connection-release model, so the same fix is applied here
 * pre-emptively. The class-level {@code REQUIRED} keeps each read in a clean tx boundary that
 * commits before the connection returns to the pool.
 */
@ApplicationScoped
@Transactional
class SqlserverJobStoreImpl implements SqlserverJobStore {

  private static final Logger log = Logger.getLogger(SqlserverJobStoreImpl.class);

  private final RatchetEntityManagerProvider entityManagerProvider;
  private final MetricsCollector metricsCollector;
  private final RatchetOptions options;
  private EntityManager em;

  private SqlserverStoreContext ctx;
  private SqlserverBusinessKeyReservations reservations;
  private SqlserverTagOperations tags;
  private SqlserverJobCrudOperations jobs;
  private SqlserverJobQueryOperations query;
  private SqlserverPartitionOperations partitions;
  private SqlserverBatchOperations batches;
  private SqlserverJobClaimOperations claims;
  private SqlserverJobLifecycleOperations lifecycle;
  private SqlserverNodeLockOperations nodeLocks;
  private SqlserverArchiveOperations archives;
  private SqlserverAuxiliaryOperations auxiliary;
  private SqlserverSignalOperations signals;
  private SqlserverRecurringJobOperations recurringJobs;
  private SqlserverExtensionOperations extensions;

  /** No-arg constructor required by CDI normal-scope proxying. Not for direct use. */
  protected SqlserverJobStoreImpl() {
    this.entityManagerProvider = null;
    this.metricsCollector = null;
    this.options = null;
  }

  @Inject
  SqlserverJobStoreImpl(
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
    return jobs.currentClaim(jobId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public TerminalOutcome terminalOutcome(UUID jobId, long claimSeq) {
    return SqlJobCompletion.terminalOutcome(
        em, jobId, claimSeq, true, UuidByteArrayConverter::toBytes);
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
    if (!SqlJobCompletion.lockLiveClaim(
        em, jobId, expectedClaimSeq, true, UuidByteArrayConverter::toBytes)) {
      return StateWriteResult.SUPERSEDED;
    }
    return extensions.writeClaimState(jobId, namespace, state, expectedVersion);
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
  public Optional<JobEntity> findByIdForCompletion(UUID id) {
    // READ COMMITTED (SQL Server uses RCSI) already reads current rows per statement.
    return jobs.findById(id);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<JobEntity> findByIdsForCompletion(List<UUID> ids) {
    // READ COMMITTED (SQL Server uses RCSI) already reads current rows per statement.
    return jobs.findByIds(ids);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<JobEntity> findDependantsForCompletion(UUID parentJobId, int limit, int offset) {
    // READ COMMITTED (SQL Server uses RCSI) already reads current rows per statement.
    return jobs.findDependants(parentJobId, limit, offset);
  }

  @Override
  @Transactional(Transactional.TxType.MANDATORY)
  public List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId) {
    // READ COMMITTED (SQL Server uses RCSI) already reads current rows per statement.
    return auxiliary.findConditionsByParentJobId(parentJobId);
  }

  @Override
  // The conflict is raised before any write and must not mark the caller's transaction.
  @Transactional(
      dontRollbackOn = {
        BusinessKeyReservationConflictException.class,
        DuplicateIdempotencyKeyException.class
      })
  public JobEntity create(JobEntity job) {
    return jobs.create(job);
  }

  @Override
  public JobEntity save(JobEntity job) {
    return jobs.save(job);
  }

  @Override
  public Optional<JobEntity> findById(UUID id) {
    return jobs.findById(id);
  }

  @Override
  public Optional<JobEntity> findByIdLatest(UUID id) {
    return jobs.findByIdLatest(id);
  }

  @Override
  public void delete(UUID id) {
    jobs.delete(id);
  }

  @Override
  public JobStatus getJobStatus(UUID id) {
    return jobs.getJobStatus(id);
  }

  @Override
  public boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return jobs.wasCanceledUnderClaim(id, claimSeq);
  }

  @Override
  public List<JobEntity> findByIds(List<UUID> ids) {
    return jobs.findByIds(ids);
  }

  @Override
  public Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    return jobs.findBusinessKeyHolder(businessKey);
  }

  @Override
  public Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey) {
    return jobs.findOriginalJobIdByIdempotencyKey(idempotencyKey);
  }

  @Override
  public Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    return jobs.findByIdempotencyKey(idempotencyKey);
  }

  @Override
  public List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return jobs.findDependants(parentJobId, limit, offset);
  }

  @Override
  public Optional<Instant> findEarliestRecurringNextFire() {
    return recurringJobs.findEarliestRecurringNextFire();
  }

  @Override
  public long countPendingJobs() {
    return jobs.countPendingJobs();
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    return jobs.countJobsByStatus(status);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    return jobs.countJobsByStatuses();
  }

  @Override
  public long countActiveJobs(JobExecutionType jobType) {
    return jobs.countActiveJobs(jobType);
  }

  @Override
  public long countActiveNodes() {
    return jobs.countActiveNodes();
  }

  @Override
  public long countReadyJobs(Instant now) {
    return jobs.countReadyJobs(now);
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return jobs.countStuckJobs(stuckThreshold);
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return jobs.countLongRunningJobs(threshold);
  }

  @Override
  public long countPendingBatchChildren() {
    return jobs.countPendingBatchChildren();
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    return jobs.countPendingJobsByPriority(priority);
  }

  @Override
  public Map<JobPriority, Long> countPendingJobsByPriorities() {
    return jobs.countPendingJobsByPriorities();
  }

  @Override
  public long countPendingJobsByType(JobExecutionType jobType) {
    return jobs.countPendingJobsByType(jobType);
  }

  @Override
  public Map<JobExecutionType, Long> countPendingJobsByTypes() {
    return jobs.countPendingJobsByTypes();
  }

  @Override
  public long countJobsByStatusSince(JobStatus status, Instant since) {
    return jobs.countJobsByStatusSince(status, since);
  }

  @Override
  public long countJobsWithRetries() {
    return jobs.countJobsWithRetries();
  }

  @Override
  public double getRetryRateStats(Instant since) {
    return jobs.getRetryRateStats(since);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    return jobs.getAverageProcessingTime(since);
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    return jobs.getAverageBatchSize(since);
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    return jobs.getOldestPendingJobTime();
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile) {
    return jobs.getQueueWaitTimePercentile(percentile);
  }

  @Override
  public void bulkInsert(List<JobEntity> jobsToInsert) {
    jobs.bulkInsert(jobsToInsert);
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    return jobs.deleteJobsByIds(ids);
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    return jobs.deleteDlqOlderThan(cutoff);
  }

  @Override
  public Optional<JobEntity> findOrphanCompletionSnapshot(UUID jobId) {
    return jobs.findOrphanCompletionSnapshot(jobId);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    return jobs.closeStaleExecutions(cutoff, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    return jobs.resetOrphanJobsBefore(cutoff, maxCrashRedeliveries, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return jobs.resetOrphanJobsForNode(nodeId, maxCrashRedeliveries, limit);
  }

  @Override
  public List<JobEntity> claimNextBatch(int limit, String nodeId, NodeTagFilter tagFilter) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return claims.claimNextBatch(limit, nodeId, tagFilter);
  }

  @Override
  public List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return claims.claimNextBatchOptimized(jobType, limit, nodeId, tagFilter, executionTargetFilter);
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    lifecycle.updateJobStatus(id, status, errorMessage);
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return lifecycle.compareAndSwapStatus(id, expected, newStatus, error);
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return lifecycle.incrementRetryAttempt(id, expectedClaimSeq, expectedAttempts);
  }

  @Override
  public boolean tryPickUpJob(UUID id, String nodeId) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return lifecycle.tryPickUpJob(id, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean wasCompletionCommitted(
      UUID jobId, JobStatus status, long claimSeq, UUID commitToken) {
    return SqlJobCompletion.wasCompletionCommitted(
        em, jobId, status, claimSeq, commitToken, true, UuidByteArrayConverter::toBytes);
  }

  @Override
  public JobCompletionResult commitCompletion(JobCompletionPlan plan) {
    return SqlJobCompletion.commit(
        em,
        this,
        this,
        plan,
        SqlJobCompletion.Dialect.SQLSERVER,
        UuidByteArrayConverter::toBytes,
        dependency ->
            NativeQueries.create(
                    em,
                    """
                    UPDATE scheduler_job SET row_version = row_version + 1, payload = ?, encryption_key_id = ? WHERE job_id = ?
                    """)
                .setParameter(1, dependency.payload())
                .setParameter(2, dependency.encryptionKeyId())
                .setParameter(3, UuidByteArrayConverter.toBytes(dependency.jobId()))
                .executeUpdate());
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
    return lifecycle.markJobSucceeded(
        id, resultJson, resultType, start, end, durationMs, queueWaitMs);
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return lifecycle.markJobSucceededMinimal(id, start, end, durationMs, queueWaitMs);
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
    return lifecycle.markJobSucceededAndUpdateBatch(
        jobId, resultJson, resultType, start, end, durationMs, queueWaitMs, batchId);
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id, String terminalError, int totalAttempts, @Nullable Long expectedClaimSeq) {
    return lifecycle.markJobFailedTerminal(id, terminalError, totalAttempts, expectedClaimSeq);
  }

  @Override
  public boolean cancelJob(UUID id) {
    return lifecycle.cancelJob(id);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return lifecycle.releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq);
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    return lifecycle.scheduleJobRetry(id, error, newScheduledTime, attempts, expectedClaimSeq);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    return lifecycle.retryWaitingAfterSignalTimeout(
        id, error, scheduledTime, expectedAttempts, expectedVersion);
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    return lifecycle.resetFailedToPending(id);
  }

  @Override
  public int resetFailedToPending(JobFilter filter, int limit) {
    return lifecycle.resetFailedToPending(filter, limit);
  }

  @Override
  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return lifecycle.resetRunningJob(id, nodeId, expectedClaimSeq);
  }

  @Override
  public int resetRunningJobs(String nodeId) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return lifecycle.resetRunningJobs(nodeId);
  }

  @Override
  public int cancelJobsByTag(String tag) {
    return lifecycle.cancelJobsByTag(tag);
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    return recurringJobs.cancelRecurringJobsByTag(tag);
  }

  @Override
  public int cancelRecurringJobsByApplicationTag(String tag, UnaryOperator<String> normalize) {
    return recurringJobs.cancelRecurringJobsByApplicationTag(tag, normalize);
  }

  @Override
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    return recurringJobs.cancelRecurringJobsByBusinessKeys(businessKeys);
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> registeredIds, Instant nodeStartTime) {
    return recurringJobs.cancelOrphanedRecurringAnnotationJobs(registeredIds, nodeStartTime);
  }

  @Override
  public boolean transitionToPaused(UUID id, JobStatus expected) {
    return lifecycle.transitionToPaused(id, expected);
  }

  @Override
  public boolean transitionFromPaused(UUID id, JobStatus target) {
    return lifecycle.transitionFromPaused(id, target);
  }

  @Override
  public JobStatus transitionFromPausedAtomic(UUID id) {
    return lifecycle.transitionFromPausedAtomic(id);
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    return recurringJobs.pauseRecurring(id);
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    return recurringJobs.resumeRecurring(id);
  }

  @Override
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    return batches.findSucceededChildResults(batchId, afterJobId, limit);
  }

  @Override
  public boolean claimFold(UUID batchId, Instant now, Instant staleBefore) {
    return batches.claimFold(batchId, now, staleBefore);
  }

  @Override
  public BatchEntity saveBatch(BatchEntity batch) {
    return batches.saveBatch(batch);
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    return batches.findBatchById(batchId);
  }

  @Override
  public List<BatchEntity> findBatchesByIds(List<UUID> batchIds) {
    return batches.findBatchesByIds(batchIds);
  }

  @Override
  public BatchProgress incrementCompletedAtomic(UUID batchId) {
    return batches.incrementCompletedAtomic(batchId);
  }

  @Override
  public BatchProgress incrementFailedAtomic(UUID batchId) {
    return batches.incrementFailedAtomic(batchId);
  }

  @Override
  public int cancelBatchChildren(UUID batchId) {
    return batches.cancelBatchChildren(batchId);
  }

  @Override
  public int pauseBatchChildren(UUID batchId) {
    return batches.pauseBatchChildren(batchId);
  }

  @Override
  public int resumeBatchChildren(UUID batchId) {
    return batches.resumeBatchChildren(batchId);
  }

  @Override
  public void closeBatch(UUID batchId) {
    batches.closeBatch(batchId);
  }

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    return batches.markBatchCompleteIfReady(batchId);
  }

  @Override
  public List<UUID> findRecoverableBatchIds(int limit) {
    return batches.findRecoverableBatchIds(limit);
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    return batches.updateBatchTotalItems(batchId, totalItems);
  }

  @Override
  public BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics) {
    return batches.saveBatchMetrics(metrics);
  }

  @Override
  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return batches.findBatchMetrics(batchId);
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    batches.addChildExecutionTime(batchId, durationMs);
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    batches.finalizeBatchMetrics(batchId);
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    batches.updateBatchMetricsChildCount(batchId, childCount);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    nodeId = StringKeyNormalizer.required(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StringKeyNormalizer.required(Objects.requireNonNull(name, "name"), "lock name");
    return nodeLocks.tryLock(name, ttl, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void unlock(String name, String nodeId) {
    nodeId = StringKeyNormalizer.required(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StringKeyNormalizer.required(Objects.requireNonNull(name, "name"), "lock name");
    nodeLocks.unlock(name, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public boolean renewLock(String name, Duration extension, String nodeId) {
    nodeId = StringKeyNormalizer.required(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StringKeyNormalizer.required(Objects.requireNonNull(name, "name"), "lock name");
    return nodeLocks.renewLock(name, extension, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void upsertHeartbeat(String nodeId, Instant ts) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    nodeLocks.upsertHeartbeat(nodeId, ts);
  }

  @Override
  public Optional<NodeEntity> findNodeById(String nodeId) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return nodeLocks.findNodeById(nodeId);
  }

  @Override
  public List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    return nodeLocks.findInactiveNodesSince(cutoff);
  }

  @Override
  public List<NodeEntity> findAllNodes(int limit) {
    return nodeLocks.findAllNodes(limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteInactiveNodesSince(Instant cutoff) {
    return nodeLocks.deleteInactiveNodesSince(cutoff);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    nodeIds = nodeIds.stream().map(id -> StringKeyNormalizer.required(id, "node id")).toList();
    return nodeLocks.deleteInactiveNodesByIds(nodeIds);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public void validateStoredKeys() {
    SqlStoredKeyCheck.validateOnce(em, SqlStoredKeyCheck.Dialect.SQLSERVER);
  }

  @Override
  public Instant getDatabaseTime() {
    return nodeLocks.getDatabaseTime();
  }

  @Override
  public ArchivedJobEntity archiveJob(JobEntity job, String reason, String archivedBy) {
    return archives.archiveJob(job, reason, archivedBy);
  }

  @Override
  public int archiveAndDeleteJobsBatch(
      List<JobEntity> jobsToArchive, String reason, String archivedBy) {
    return archives.archiveAndDeleteJobsBatch(jobsToArchive, reason, archivedBy);
  }

  @Override
  public List<JobEntity> findJobsForArchiving(Instant olderThan, int limit) {
    return archives.findJobsForArchiving(olderThan, limit);
  }

  @Override
  public long countJobsForArchiving(Instant olderThan) {
    return archives.countJobsForArchiving(olderThan);
  }

  @Override
  public Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId) {
    return archives.findArchivedJob(originalJobId);
  }

  @Override
  public List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit) {
    return archives.findArchivedJobs(targetClass, businessKey, from, to, limit);
  }

  @Override
  public int purgeArchivedJobs(Instant olderThan) {
    return archives.purgeArchivedJobs(olderThan);
  }

  @Override
  public JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    return auxiliary.saveExecution(execution);
  }

  @Override
  public List<JobExecutionEntity> findExecutionsByJobId(UUID jobId, int limit, int offset) {
    return auxiliary.findExecutionsByJobId(jobId, limit, offset);
  }

  @Override
  public Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    return auxiliary.findLatestExecution(jobId);
  }

  @Override
  public int countExecutionAttempts(UUID jobId) {
    return auxiliary.countExecutionAttempts(jobId);
  }

  @Override
  public void appendLog(JobLogEntity log) {
    auxiliary.appendLog(log);
  }

  @Override
  public int purgeLogsOlderThan(Instant cutoff) {
    return auxiliary.purgeLogsOlderThan(cutoff);
  }

  @Override
  public void insertTags(UUID jobId, List<String> tagsToInsert) {
    tags.insertTags(jobId, tagsToInsert);
  }

  @Override
  public int deleteTagsByJobId(UUID jobId) {
    return tags.deleteTagsByJobId(jobId);
  }

  @Override
  public List<UUID> findJobIdsByTag(String tag, int limit, int offset) {
    return tags.findJobIdsByTag(tag, limit, offset);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatusForTag(String tag) {
    return jobs.countJobsByStatusForTag(tag);
  }

  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    return jobs.countJobsByParamForTag(tag, paramKey);
  }

  @Override
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    return jobs.countJobsByExecutionNodeForTag(tag);
  }

  @Override
  public WorkflowConditionEntity saveCondition(WorkflowConditionEntity condition) {
    return auxiliary.saveCondition(condition);
  }

  @Override
  public WorkflowConditionEntity findConditionById(UUID id) {
    return auxiliary.findConditionById(id);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return auxiliary.findConditionsByParentJobId(parentJobId);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return auxiliary.findConditionsByChildJobId(childJobId);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByType(
      UUID parentJobId, WorkflowCondition.ConditionType type) {
    return auxiliary.findConditionsByType(parentJobId, type);
  }

  @Override
  public void deleteConditionById(UUID id) {
    auxiliary.deleteConditionById(id);
  }

  @Override
  public void deleteConditionsByParentJobId(UUID parentJobId) {
    auxiliary.deleteConditionsByParentJobId(parentJobId);
  }

  @Override
  public void deleteConditionsByChildJobId(UUID childJobId) {
    auxiliary.deleteConditionsByChildJobId(childJobId);
  }

  @Override
  public long countConditionsByParentJobId(UUID parentJobId) {
    return auxiliary.countConditionsByParentJobId(parentJobId);
  }

  @Override
  public AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return auxiliary.tryAcquirePermit(resource, jobId, claimSeq, nodeId);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public List<WokenWaiter> wakeWaiters(String resource) {
    return auxiliary.wakeWaiters(resource);
  }

  @Override
  public List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    return auxiliary.findResourcesWithWaiters(after, limit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    return auxiliary.sweepUnownedPermits(
        StringKeyNormalizer.required(nodeId, "node id"), after, limit, workerUsesPermit);
  }

  @Override
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int deleteStaleWaiters(int limit) {
    return auxiliary.deleteStaleWaiters(limit);
  }

  @Override
  public void releasePermit(String resource, UUID jobId, long claimSeq) {
    auxiliary.releasePermit(resource, jobId, claimSeq);
  }

  @Override
  public void releaseAllPermits(UUID jobId) {
    auxiliary.releaseAllPermits(jobId);
  }

  @Override
  public int getPermitRetryDelay(String resource) {
    return auxiliary.getPermitRetryDelay(resource);
  }

  @Override
  public Optional<ResourceLimit> findResourceLimit(String name) {
    return auxiliary.findResourceLimit(name);
  }

  @Override
  public List<ResourceLimit> listResourceLimits() {
    return auxiliary.listResourceLimits();
  }

  @Override
  public void configureResource(
      String name, int maxConcurrent, int retryDelayMs, String description) {
    auxiliary.configureResource(name, maxConcurrent, retryDelayMs, description);
  }

  @Override
  public int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
    return auxiliary.cleanupPermitsOfMissingNodes(acquiredBefore);
  }

  @Override
  public int cleanupOrphanedPermits(List<String> staleNodeIds) {
    staleNodeIds =
        staleNodeIds.stream().map(id -> StringKeyNormalizer.required(id, "node id")).toList();
    return auxiliary.cleanupOrphanedPermits(staleNodeIds);
  }

  @Override
  public List<JobEntity> searchJobs(JobFilter filter, int limit, int offset) {
    return query.searchJobs(filter, limit, offset);
  }

  @Override
  public long countJobs(JobFilter filter) {
    return query.countJobs(filter);
  }

  @Override
  public List<JobEntity> findTimedOutSignalJobs(Instant now, int limit) {
    return signals.findTimedOutSignalJobs(now, limit);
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
    return signals.deliverSignalById(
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
    signalKey = StringKeyNormalizer.required(signalKey, "signal key");
    return signals.deliverSignalByKey(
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
    return signals.findJobsBySignalDeliveryId(deliveryId);
  }

  // Reads the session isolation level (column 1) and the database's READ_COMMITTED_SNAPSHOT
  // setting (column 2) in one query. The @@SPID-scoped sys.dm_exec_sessions row is always visible
  // to the session itself, so this needs no VIEW SERVER STATE grant, and the connected login can
  // always see the current database's own sys.databases row. READ_COMMITTED_SNAPSHOT still
  // reports level 2 (read committed). (SQL Server has no SHOW-style statement; the PostgreSQL
  // "SHOW transaction_isolation" this was ported from is invalid T-SQL.)
  // language=SQL Server
  static final String STARTUP_PROBE_SQL =
      """
      SELECT CASE transaction_isolation_level
               WHEN 0 THEN 'unspecified' WHEN 1 THEN 'read uncommitted'
               WHEN 2 THEN 'read committed' WHEN 3 THEN 'repeatable read'
               WHEN 4 THEN 'serializable' WHEN 5 THEN 'snapshot' END,
             (SELECT CASE is_read_committed_snapshot_on WHEN 1 THEN 'on' ELSE 'off' END
              FROM sys.databases WHERE name = DB_NAME())
      FROM sys.dm_exec_sessions WHERE session_id = @@SPID
      """;

  @PostConstruct
  void checkIsolationLevel() {
    if (em == null) {
      em = entityManagerProvider.getEntityManager();
    }
    IsolationCheckMode mode = options.store().isolationCheckMode();
    Object[] settings = null;
    if (mode != IsolationCheckMode.DISABLE) {
      try {
        // OpenLiberty leaks a JTA transaction when this @PostConstruct runs two native queries.
        settings = (Object[]) NativeQueries.create(em, STARTUP_PROBE_SQL).getSingleResult();
      } catch (PersistenceException | IllegalStateException e) {
        log.debug("Could not check SQL Server startup settings", e);
      }
    }
    IsolationCheck.verifyValue(
        "SQL Server session isolation",
        "SQL Server isolation level",
        settings == null ? null : settings[0],
        List.of("read committed"),
        "SERIALIZABLE, REPEATABLE READ, and SNAPSHOT isolation surface error 1205 deadlock victims"
            + " on concurrent job claims, which Ratchet's claim loop does not retry. Ratchet's SQL"
            + " Server store relies on READ COMMITTED (the engine default; with"
            + " READ_COMMITTED_SNAPSHOT ON it still reports level 2). Clear any connection-pool"
            + " isolation override that raises the level.",
        mode);
    IsolationCheck.verifyValue(
        "SQL Server READ_COMMITTED_SNAPSHOT",
        "SQL Server READ_COMMITTED_SNAPSHOT",
        settings == null ? null : settings[1],
        List.of("on"),
        "Lock-based READ COMMITTED takes shared read locks and causes lock waits and deadlocks"
            + " in concurrent claim, cancel, and orphan-scan paths. Run ALTER DATABASE [<db>] SET"
            + " READ_COMMITTED_SNAPSHOT ON (replace <db> with the Ratchet database name). This"
            + " requires exclusive access; use a quiet moment or append WITH ROLLBACK IMMEDIATE"
            + " to disconnect other sessions and roll back their transactions. See the SQL Server"
            + " deployment guide section 'Row-versioning is required'.",
        mode);
    initDelegates();
  }

  private void initDelegates() {
    ctx =
        new SqlserverStoreContext(
            em, metricsCollector, options.store().priorityBoostIntervalMinutes());
    reservations = new SqlserverBusinessKeyReservations(ctx);
    tags = new SqlserverTagOperations(ctx);
    SqlserverJobReadOperations reads = new SqlserverJobReadOperations(ctx, tags);
    SqlserverJobDeleteOperations deletes = new SqlserverJobDeleteOperations(ctx, reservations);
    jobs =
        new SqlserverJobCrudOperations(
            reads,
            new SqlserverJobCountOperations(ctx),
            deletes,
            new SqlserverJobWriteOperations(ctx, reservations, tags),
            tags);
    query = new SqlserverJobQueryOperations(ctx, tags);
    batches = new SqlserverBatchOperations(ctx);
    partitions = new SqlserverPartitionOperations(ctx, jobs, batches);
    claims = new SqlserverJobClaimOperations(ctx, reads);
    lifecycle = new SqlserverJobLifecycleOperations(ctx, reservations, batches, query);
    nodeLocks = new SqlserverNodeLockOperations(ctx);
    archives = new SqlserverArchiveOperations(ctx, reads, deletes);
    auxiliary = new SqlserverAuxiliaryOperations(ctx);
    signals = new SqlserverSignalOperations(ctx);
    recurringJobs = new SqlserverRecurringJobOperations(ctx, reservations, tags, this::bulkInsert);
    extensions = new SqlserverExtensionOperations(ctx);
  }

  // ---------- RecurringJobStore delegates ----------

  @Override
  public List<RecurringJobDefinition> claimDueRecurring(
      int limit, String nodeId, NodeTagFilter tagFilter) {
    nodeId = StringKeyNormalizer.required(nodeId, "node id");
    return recurringJobs.claimDueRecurring(limit, nodeId, tagFilter);
  }

  @Override
  public void commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    recurringJobs.commitRecurringExecutions(plans);
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    recurringJobs.advanceNextFire(id, nextFire);
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    return recurringJobs.cancelRecurringAndArchive(id, reason);
  }

  @Override
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    return recurringJobs.findArchivedRecurring(id);
  }

  @Override
  public boolean cancelRecurringJobByBusinessKey(String businessKey) {
    return recurringJobs.cancelRecurringJobByBusinessKey(businessKey);
  }

  @Override
  public UUID createRecurring(RecurringJobDefinition definition) {
    return recurringJobs.createRecurring(definition);
  }

  @Override
  public boolean updateRecurring(UUID id, RecurringJobDefinition definition) {
    return recurringJobs.updateRecurring(id, definition);
  }

  @Override
  public Optional<RecurringJobDefinition> getRecurring(UUID id) {
    return recurringJobs.getRecurring(id);
  }

  @Override
  public Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    return recurringJobs.findRecurringByBusinessKey(businessKey);
  }

  @Override
  public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
    return recurringJobs.searchRecurring(filter, limit, offset);
  }

  @Override
  public long countRecurring(JobFilter filter) {
    return recurringJobs.countRecurring(filter);
  }

  @Override
  public List<RecurringJobDefinition> listAll() {
    return recurringJobs.listAll();
  }

  // ---------- JobPropertyStore delegates ----------

  @Override
  public void putProperty(UUID jobId, String key, String value) {
    extensions.putProperty(jobId, key, value);
  }

  @Override
  public Optional<String> getProperty(UUID jobId, String key) {
    return extensions.getProperty(jobId, key);
  }

  @Override
  public Map<String, String> getPropertiesByPrefix(UUID jobId, String prefix) {
    return extensions.getPropertiesByPrefix(jobId, prefix);
  }

  @Override
  public List<OutboxEventRead> findEventsCreatedBefore(Instant cutoff, int limit) {
    return SqlEventOutbox.find(em, cutoff, limit);
  }

  @Override
  public int deleteEvents(Collection<UUID> eventIds) {
    return SqlEventOutbox.delete(em, eventIds, UuidByteArrayConverter::toBytes);
  }

  // ---------- JobStateStore delegates ----------

  @Override
  public StateWriteResult initState(
      UUID jobId, String namespace, String initialState, long expectedClaimSeq) {
    return extensions.initState(jobId, namespace, initialState, expectedClaimSeq);
  }

  @Override
  public StateWriteResult updateState(
      UUID jobId, String namespace, String newState, int expectedVersion, long expectedClaimSeq) {
    return extensions.updateState(jobId, namespace, newState, expectedVersion, expectedClaimSeq);
  }

  @Override
  public Optional<VersionedState> getState(UUID jobId, String namespace) {
    return extensions.getState(jobId, namespace);
  }

  @Override
  public void initState(UUID jobId, String namespace, String initialState) {
    extensions.initState(jobId, namespace, initialState);
  }

  @Override
  public boolean updateState(UUID jobId, String namespace, String newState, int expectedVersion) {
    return extensions.updateState(jobId, namespace, newState, expectedVersion);
  }

  @Override
  public Optional<PartitionSetEntity> findPartitionSet(String setKey) {
    return partitions.findPartitionSet(setKey);
  }

  @Override
  public Optional<PartitionSetEntity> findPartitionSetById(UUID setId) {
    return partitions.findPartitionSetById(setId);
  }

  @Override
  @Transactional(dontRollbackOn = DuplicateIdempotencyKeyException.class)
  public boolean createOrAdvance(PartitionGenerationWrite write) {
    return partitions.createOrAdvance(write);
  }

  @Override
  public List<PartitionEntity> findPartitions(UUID setId, int afterIndex, int limit) {
    return partitions.findPartitions(setId, afterIndex, limit);
  }

  @Override
  public List<PartitionEntity> findGenerationPartitions(
      UUID setId, int generation, int afterIndex, int limit) {
    return partitions.findGenerationPartitions(setId, generation, afterIndex, limit);
  }

  @Override
  public int sealPartitions(UUID setId, int generation, List<PartitionEntity> outcomes) {
    return partitions.sealPartitions(setId, generation, outcomes);
  }

  @Override
  public boolean markSealed(UUID setId, int generation) {
    return partitions.markSealed(setId, generation);
  }

  @Override
  public List<PartitionSetEntity> findUnsealedSets(UUID afterSetId, int limit) {
    return partitions.findUnsealedSets(afterSetId, limit);
  }

  @Override
  public Optional<PartitionEntity> findPartitionByChild(UUID childJobId) {
    return partitions.findPartitionByChild(childJobId);
  }

  @Override
  public long countBatchChildren(UUID batchId) {
    return partitions.countBatchChildren(batchId);
  }

  @Override
  public long countUnfinishedBatchChildren(UUID batchId) {
    return partitions.countUnfinishedBatchChildren(batchId);
  }

  @Override
  public boolean deletePartitionSet(UUID setId) {
    return partitions.deletePartitionSet(setId);
  }

  @Override
  public boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    return lifecycle.cancelRunningJob(id, keyHeldUntil);
  }

  @Override
  public boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return lifecycle.releaseBusinessKeyHold(jobId, claimSeq);
  }

  @Override
  public int releaseBusinessKeyHolds(List<String> nodeIds) {
    nodeIds = nodeIds.stream().map(id -> StringKeyNormalizer.required(id, "node id")).toList();
    return jobs.releaseBusinessKeyHolds(nodeIds);
  }

  @Override
  public int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return jobs.deleteExpiredBusinessKeyHolds(now, limit);
  }

  @Override
  public Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    return jobs.findStatusesByIds(ids);
  }
}
