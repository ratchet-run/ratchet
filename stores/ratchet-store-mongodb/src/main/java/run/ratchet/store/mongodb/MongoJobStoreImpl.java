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
package run.ratchet.store.mongodb;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Projections.include;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.COMPLETION_PROOF_FENCE;
import static run.ratchet.store.mongodb.MongoFieldNames.COMPLETION_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.TERMINAL_STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.VERSION;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.bson.BsonBinaryWriter;
import org.bson.codecs.Codec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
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
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.RatchetConfigurationException;
import run.ratchet.store.context.StoreKeyValidation;
import run.ratchet.store.dto.BatchCreation;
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
import run.ratchet.store.id.UuidV7EntityListener;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.util.JobWriteSupport;

/**
 * MongoDB implementation of the {@link MongoJobStore} API.
 *
 * <p>Uses the MongoDB sync driver directly (no ODM). State transitions use atomic filters, with
 * MongoDB transactions when a transition also changes a cross-collection invariant. Tags are
 * embedded in the job document as an array. IDs are UUIDv7 values assigned by {@link
 * UuidV7EntityListener} on persist.
 */
@ApplicationScoped
class MongoJobStoreImpl implements MongoJobStore {

  private final MongoDatabase database;
  private final MongoStoreContext ctx;
  private final MongoTagOperations tags;
  private final MongoJobCrudOperations crud;
  private final MongoPartitionOperations partitions;
  private final MongoBatchOperations batches;
  private final MongoJobClaimOperations claims;
  private final MongoJobLifecycleOperations lifecycle;
  private final MongoNodeLockOperations nodeLocks;
  private final MongoArchiveOperations archives;
  private final MongoAuxiliaryOperations auxiliary;
  private final MongoJobQueryOperations query;
  private final MongoSignalOperations signals;
  private final MongoRecurringJobOperations recurringJobs;
  private final MongoExtensionOperations extensions;
  private final MongoEventOutboxOperations eventOutbox;

  /**
   * Package-private no-arg constructor required for Weld client-proxy generation (CDI 4.0 §3.15).
   * Without it, deploying the Mongo store as an {@code @ApplicationScoped} bean fails at bootstrap
   * with WELD-001435. Not intended for direct use — application code calls the {@code @Inject}
   * constructor.
   */
  MongoJobStoreImpl() {
    this.database = null;
    this.ctx = null;
    this.tags = null;
    this.crud = null;
    this.batches = null;
    this.partitions = null;
    this.claims = null;
    this.lifecycle = null;
    this.nodeLocks = null;
    this.archives = null;
    this.auxiliary = null;
    this.query = null;
    this.signals = null;
    this.recurringJobs = null;
    this.extensions = null;
    this.eventOutbox = null;
  }

  MongoJobStoreImpl(MongoClient client, MongoDatabase database, RatchetOptions options) {
    this(database, client::startSession, options, MongoStoreContext.noopMetricsCollector());
  }

  @Inject
  MongoJobStoreImpl(
      MongoClient client,
      MongoDatabase database,
      RatchetOptions options,
      MetricsCollector metricsCollector) {
    this(database, client::startSession, options, metricsCollector);
  }

  MongoJobStoreImpl(
      MongoDatabase database,
      Supplier<ClientSession> sessions,
      RatchetOptions options,
      MetricsCollector metricsCollector) {
    // Every read here can drive scheduling. On a client that prefers secondaries, a lagging one
    // could hide a claim the store just made or show it an old job state.
    this.database = database.withReadPreference(ReadPreference.primary());
    // Mongo operation delegates are pure synchronous wrappers around the injected database/session
    // supplier.
    // Startup validation and index creation remain in @PostConstruct because they touch the server.
    this.ctx =
        new MongoStoreContext(
            sessions,
            this.database,
            metricsCollector,
            options.store().priorityBoostIntervalMinutes());
    MongoBusinessKeyReservations reservations = new MongoBusinessKeyReservations(ctx);
    this.tags = new MongoTagOperations(ctx);
    this.crud = new MongoJobCrudOperations(ctx, reservations);
    this.batches = new MongoBatchOperations(ctx);
    this.partitions = new MongoPartitionOperations(ctx, crud, batches);
    this.claims = new MongoJobClaimOperations(ctx);
    this.query = new MongoJobQueryOperations(ctx);
    this.lifecycle = new MongoJobLifecycleOperations(ctx, batches, reservations, query);
    this.nodeLocks = new MongoNodeLockOperations(ctx);
    this.archives = new MongoArchiveOperations(ctx, true, true, reservations);
    this.auxiliary = new MongoAuxiliaryOperations(ctx);
    this.signals = new MongoSignalOperations(ctx);
    this.recurringJobs = new MongoRecurringJobOperations(ctx, reservations, crud);
    this.extensions = new MongoExtensionOperations(ctx);
    this.eventOutbox = new MongoEventOutboxOperations(ctx);
  }

  @Override
  public JobEntity create(JobEntity job) {
    JobWriteSupport.requireOrdinaryJob(job);
    return crud.create(job);
  }

  @Override
  public JobEntity save(JobEntity job) {
    return crud.save(job);
  }

  @Override
  public Optional<JobEntity> findById(UUID id) {
    return crud.findById(id);
  }

  @Override
  public Optional<JobEntity> findByIdLatest(UUID id) {
    return crud.findByIdLatest(id);
  }

  @Override
  public Optional<StoredJob> findStoredJob(UUID id) {
    return crud.findStoredJob(id);
  }

  @Override
  public List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    return crud.findMetadataByIds(ids);
  }

  @Override
  public List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset) {
    return crud.findDependantMetadata(parentJobId, limit, offset);
  }

  @Override
  public Optional<JobMetadata> findMetadataById(UUID id) {
    return crud.findMetadataById(id);
  }

  @Override
  public void delete(UUID id) {
    crud.delete(id);
  }

  @Override
  public Optional<ClaimState> currentClaim(UUID jobId) {
    return crud.currentClaim(jobId);
  }

  @Override
  public JobStatus getJobStatus(UUID id) {
    return crud.getJobStatus(id);
  }

  @Override
  public boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return crud.wasCanceledUnderClaim(id, claimSeq);
  }

  @Override
  public List<JobEntity> findByIds(List<UUID> ids) {
    return crud.findByIds(ids);
  }

  @Override
  public Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    return crud.findBusinessKeyHolder(businessKey);
  }

  @Override
  public Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey) {
    return crud.findOriginalJobIdByIdempotencyKey(idempotencyKey);
  }

  @Override
  public Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    return crud.findByIdempotencyKey(idempotencyKey);
  }

  @Override
  public List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return crud.findDependants(parentJobId, limit, offset);
  }

  @Override
  public Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
    return recurringJobs.findEarliestRecurringNextFire(annotationKeys);
  }

  @Override
  public Set<String> findRecurringAnnotationKeys() {
    return recurringJobs.findRecurringAnnotationKeys();
  }

  @Override
  public long countPendingJobs() {
    return crud.countPendingJobs();
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    return crud.countJobsByStatus(status);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    return crud.countJobsByStatuses();
  }

  @Override
  public long countActiveJobs(JobExecutionType jobType) {
    return crud.countActiveJobs(jobType);
  }

  @Override
  public long countActiveNodes() {
    return crud.countActiveNodes();
  }

  @Override
  public long countReadyJobs(Instant now) {
    return crud.countReadyJobs(now);
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return crud.countStuckJobs(stuckThreshold);
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return crud.countLongRunningJobs(threshold);
  }

  @Override
  public long countPendingBatchChildren() {
    return crud.countPendingBatchChildren();
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    return crud.countPendingJobsByPriority(priority);
  }

  @Override
  public Map<JobPriority, Long> countPendingJobsByPriorities() {
    return crud.countPendingJobsByPriorities();
  }

  @Override
  public long countPendingJobsByType(JobExecutionType jobType) {
    return crud.countPendingJobsByType(jobType);
  }

  @Override
  public Map<JobExecutionType, Long> countPendingJobsByTypes() {
    return crud.countPendingJobsByTypes();
  }

  @Override
  public long countJobsByStatusSince(JobStatus status, Instant since) {
    return crud.countJobsByStatusSince(status, since);
  }

  @Override
  public long countJobsWithRetries() {
    return crud.countJobsWithRetries();
  }

  @Override
  public double getRetryRateStats(Instant since) {
    return crud.getRetryRateStats(since);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    return crud.getAverageProcessingTime(since);
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    return crud.getAverageBatchSize(since);
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    return crud.getOldestPendingJobTime();
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile, Instant since) {
    return crud.getQueueWaitTimePercentile(percentile, since);
  }

  // Test seam: installs a hook the claim pipeline runs between candidate selection and the claim
  // write, used to reproduce a concurrent reschedule landing inside that window.
  void setBeforeClaimWriteHook(Runnable hook) {
    claims.setBeforeClaimWriteHook(hook);
  }

  @Override
  public List<JobEntity> claimNextBatch(int limit, String nodeId, NodeTagFilter tagFilter) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return claims.claimNextBatch(limit, nodeId, tagFilter);
  }

  @Override
  public List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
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
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return lifecycle.tryPickUpJob(id, nodeId);
  }

  @Override
  public boolean wasCompletionCommitted(
      UUID jobId, JobStatus status, long claimSeq, UUID commitToken) {
    return ctx.reportingTransientFailures(
        "check completion", () -> checkCompletion(jobId, status, claimSeq, commitToken));
  }

  private boolean checkCompletion(UUID jobId, JobStatus status, long claimSeq, UUID commitToken) {
    var claim = and(eq(ID, jobId), eq(CLAIM_SEQ, claimSeq));
    var committed = and(eq(STATUS, status.name()), eq(COMPLETION_TOKEN, commitToken));
    var majorityJobs =
        ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .withReadConcern(ReadConcern.MAJORITY);
    if (majorityJobs.find(and(claim, committed)).projection(include(ID)).first() != null)
      return true;

    try (ClientSession session = ctx.startSession()) {
      if (status == JobStatus.FAILED && hasFailureReceipt(session, jobId, claimSeq, commitToken)) {
        return true;
      }

      // A real write to the same document waits for or fences an in-flight completion.
      var jobs = ctx.jobs().withWriteConcern(WriteConcern.MAJORITY);
      var settled =
          jobs.findOneAndUpdate(
              session,
              and(claim, or(eq(STATUS, JobStatus.RUNNING.name()), committed)),
              inc(VERSION, 1),
              new FindOneAndUpdateOptions()
                  .returnDocument(ReturnDocument.BEFORE)
                  .projection(include(STATUS, COMPLETION_TOKEN)));
      if (settled != null
          && status.name().equals(settled.getString(STATUS))
          && commitToken.equals(settled.get(COMPLETION_TOKEN))) return true;
      if (status != JobStatus.FAILED) return false;

      // The job may have been reset or claimed again. Fence its current document without changing
      // this newer claim's version or scheduling fields. The following majority read in this
      // session must see any receipt that committed before the fence.
      boolean noLiveJob =
          settled == null
              && jobs.updateOne(
                          session, eq(ID, jobId), set(COMPLETION_PROOF_FENCE, UUID.randomUUID()))
                      .getMatchedCount()
                  == 0;
      if (hasFailureReceipt(session, jobId, claimSeq, commitToken)) return true;
      if (noLiveJob
          && majorityJobs.find(session, eq(ID, jobId)).projection(include(ID)).first() != null) {
        throw new RatchetTransientStoreException(
            "Deletion is not yet majority-visible for job " + jobId);
      }
      return false;
    }
  }

  private boolean hasFailureReceipt(ClientSession session, UUID jobId, long claimSeq, UUID token) {
    return ctx.completionReceipts()
            .withReadPreference(ReadPreference.primary())
            .withReadConcern(ReadConcern.MAJORITY)
            .find(
                session,
                and(
                    eq(JOB_ID, jobId),
                    eq(COMPLETION_TOKEN, token),
                    eq(CLAIM_SEQ, claimSeq),
                    eq(TERMINAL_STATUS, JobStatus.FAILED.name())))
            .projection(include(ID))
            .first()
        != null;
  }

  @Override
  public JobCompletionResult commitCompletion(JobCompletionPlan plan) {
    return lifecycle.commitCompletion(plan);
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
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return lifecycle.releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq);
  }

  @Override
  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return lifecycle.releaseClaimForMissingTarget(
        id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince);
  }

  @Override
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return lifecycle.markMissingTarget(id, missingSince);
  }

  @Override
  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return lifecycle.clearMissingTarget(id, claimSeq);
  }

  @Override
  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    return lifecycle.retryClaim(retry);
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
  public boolean pauseRecurring(UUID id) {
    return recurringJobs.pauseRecurring(id);
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    return recurringJobs.resumeRecurring(id);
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
  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return lifecycle.resetRunningJob(id, nodeId, expectedClaimSeq);
  }

  @Override
  public int resetRunningJobs(String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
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
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    return recurringJobs.cancelRecurringJobsByBusinessKeys(businessKeys);
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> registeredIds, Instant nodeStartTime) {
    return recurringJobs.cancelOrphanedRecurringAnnotationJobs(registeredIds, nodeStartTime);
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
  public void bulkInsert(List<JobEntity> jobList) {
    crud.bulkInsert(jobList);
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    return crud.deleteJobsByIds(ids);
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    return crud.deleteDlqOlderThan(cutoff);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    return crud.closeStaleExecutions(cutoff, limit);
  }

  @Override
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    return crud.resetOrphanJobsBefore(cutoff, maxCrashRedeliveries, limit);
  }

  @Override
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return crud.resetOrphanJobsForNode(nodeId, maxCrashRedeliveries, limit);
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
  public boolean createBatch(BatchCreation creation) {
    return crud.createBatch(creation, batches, auxiliary);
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
  public List<UUID> findUnsealedBatchIds(@Nullable UUID afterBatchId, int limit) {
    return batches.findUnsealedBatchIds(afterBatchId, limit);
  }

  @Override
  public boolean closeOpenBatch(UUID batchId) {
    return batches.closeOpenBatch(batchId);
  }

  @Override
  public List<UUID> findCancelledOpenBatchIds(@Nullable UUID afterBatchId, int limit) {
    return batches.findCancelledOpenBatchIds(afterBatchId, limit);
  }

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    return batches.markBatchCompleteIfReady(batchId);
  }

  @Override
  public List<UUID> findRecoverableBatchIds(@Nullable UUID afterBatchId, int limit) {
    return batches.findRecoverableBatchIds(afterBatchId, limit);
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    return batches.updateBatchTotalItems(batchId, totalItems);
  }

  // Test seam: pins the lock clock to a fixed instant so two renewals can compute the same
  // millisecond expiry, exercising renewLock's matched-vs-modified semantics.
  void setLockClock(Supplier<Instant> clock) {
    nodeLocks.setLockClock(clock);
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    return nodeLocks.tryLock(name, ttl, nodeId);
  }

  @Override
  public void unlock(String name, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    nodeLocks.unlock(name, nodeId);
  }

  @Override
  public Optional<Boolean> releaseLeaseFromInactiveNode(
      String name, String storedOwner, Instant cutoff) {
    String storedName = StoreKeyValidation.requireStoredKey(name, "lock name");
    String owner = StoreKeyValidation.requireStoredKey(storedOwner, "node id");
    return Optional.of(
        cleanupInactiveNodes(
                List.of(owner),
                cutoff,
                (session, inactive) -> nodeLocks.deleteLease(session, storedName, inactive.get(0)))
            != 0);
  }

  @Override
  public boolean renewLock(String name, Duration extension, String nodeId) {
    nodeId =
        StoreKeyValidation.requireStoredKey(Objects.requireNonNull(nodeId, "nodeId"), "node id");
    name = StoreKeyValidation.requireStoredKey(Objects.requireNonNull(name, "name"), "lock name");
    return nodeLocks.renewLock(name, extension, nodeId);
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    nodeLocks.upsertHeartbeat(nodeId, ts);
  }

  @Override
  public Optional<NodeEntity> findNodeById(String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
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
  public int deleteInactiveNodesSince(Instant cutoff) {
    return nodeLocks.deleteInactiveNodesSince(cutoff);
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return nodeLocks.deleteInactiveNodesByIds(nodeIds);
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds, Instant cutoff) {
    Objects.requireNonNull(cutoff, "cutoff");
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return nodeLocks.deleteInactiveNodesByIds(nodeIds, cutoff);
  }

  @Override
  public void validateStoredKeys() {
    MongoStoredKeyCheck.validateOnce(database, ctx::startSession);
  }

  @Override
  public Instant getDatabaseTime() {
    return nodeLocks.getDatabaseTime();
  }

  @Override
  public int archiveAndDeleteJobsBatch(List<UUID> jobIds, String reason, String archivedBy) {
    return archives.archiveAndDeleteJobsBatch(jobIds, reason, archivedBy);
  }

  @Override
  public List<UUID> findJobIdsForArchiving(Instant olderThan, int limit) {
    return archives.findJobIdsForArchiving(olderThan, limit);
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
  public boolean beginClaimExecution(
      UUID executionId,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int attemptNumber,
      Instant startedAt) {
    return ctx.timedStoreOperationWithBestEffortMetrics(
        "begin_claim_execution",
        () ->
            MongoExecutionAuditOperations.begin(
                ctx, executionId, jobId, claimSeq, nodeId, attemptNumber, startedAt),
        recorded -> recorded ? "recorded" : "miss");
  }

  @Override
  public boolean finishCanceledExecution(
      UUID executionId, UUID jobId, long claimSeq, Instant endedAt) {
    return ctx.timedStoreOperation(
        "finish_canceled_execution",
        () -> MongoExecutionAuditOperations.finish(ctx, executionId, jobId, claimSeq, endedAt),
        recorded -> recorded ? "recorded" : "miss");
  }

  @Override
  public boolean hasClaimAfter(UUID jobId, long claimSeq) {
    return MongoExecutionAuditOperations.hasClaimAfter(ctx, jobId, claimSeq);
  }

  @Override
  public boolean finishFailedExecution(FailedExecution execution, long claimSeq) {
    return ctx.timedStoreOperation(
        "finish_failed_execution",
        () -> MongoExecutionAuditOperations.finishFailed(ctx, null, execution, claimSeq),
        recorded -> recorded ? "recorded" : "miss");
  }

  @Override
  public boolean releaseClaimWithFailedExecution(
      FailedExecution execution,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return lifecycle.releaseClaim(
        execution.jobId(),
        reason,
        scheduledTime,
        expectedAttempts,
        claimSeq,
        null,
        session -> {
          MongoExecutionAuditOperations.finishFailed(ctx, session, execution, claimSeq);
          return true;
        });
  }

  @Override
  public Optional<Boolean> releaseClaimWithSucceededExecution(
      SucceededExecution execution, Instant scheduledTime, int expectedAttempts, long claimSeq) {
    return Optional.of(
        lifecycle.releaseClaim(
            execution.jobId(),
            null,
            scheduledTime,
            expectedAttempts,
            claimSeq,
            null,
            session ->
                MongoExecutionAuditOperations.finishSucceeded(ctx, session, execution, claimSeq)));
  }

  @Override
  public int closeCanceledExecutionsForNode(String nodeId, Instant endedAt, int limit) {
    return ctx.timedStoreOperationWithBestEffortMetrics(
        "close_canceled_executions_for_node",
        () -> MongoExecutionAuditOperations.closeForNode(ctx, nodeId, endedAt, limit),
        closed -> closed > 0 ? "closed" : "miss");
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
  public void appendLog(JobLogEntity logEntry) {
    auxiliary.appendLog(logEntry);
  }

  @Override
  public int purgeLogsOlderThan(Instant cutoff) {
    return auxiliary.purgeLogsOlderThan(cutoff);
  }

  @Override
  public void insertTags(UUID jobId, List<String> tagList) {
    tags.insertTags(jobId, tagList);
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
    return tags.countJobsByStatusForTag(tag);
  }

  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    return tags.countJobsByParamForTag(tag, paramKey);
  }

  @Override
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    return tags.countJobsByExecutionNodeForTag(tag);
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
  public AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return auxiliary.tryAcquirePermit(resource, jobId, claimSeq, nodeId);
  }

  @Override
  public List<WokenWaiter> wakeWaiters(String resource) {
    return auxiliary.wakeWaiters(resource);
  }

  @Override
  public List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    return auxiliary.findResourcesWithWaiters(after, limit);
  }

  @Override
  public PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    return auxiliary.sweepUnownedPermits(
        StoreKeyValidation.requireStoredKey(nodeId, "node id"), after, limit, workerUsesPermit);
  }

  @Override
  public int deleteStaleWaiters(int limit) {
    return auxiliary.deleteStaleWaiters(limit);
  }

  @Override
  public void releasePermit(String resource, UUID jobId, long claimSeq) {
    auxiliary.releasePermit(resource, jobId, claimSeq);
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
        staleNodeIds.stream()
            .map(id -> StoreKeyValidation.requireStoredKey(id, "node id"))
            .toList();
    return auxiliary.cleanupOrphanedPermits(staleNodeIds);
  }

  @Override
  public int cleanupOrphanedPermits(List<String> staleNodeIds, Instant cutoff) {
    return cleanupInactiveNodes(staleNodeIds, cutoff, auxiliary::cleanupOrphanedPermits);
  }

  @Override
  public List<JobEntity> searchJobs(JobFilter filter, int limit, int offset) {
    return query.searchJobs(filter, limit, offset);
  }

  @Override
  public List<StoredJob> searchStoredJobs(JobFilter filter, int limit, int offset) {
    return query.searchStoredJobs(filter, limit, offset);
  }

  @Override
  public long countJobs(JobFilter filter) {
    return query.countJobs(filter);
  }

  @Override
  public List<ExpiredSignalWait> findTimedOutSignalJobs(
      Instant now, int limit, @Nullable ExpiredSignalWait after) {
    return signals.findTimedOutSignalJobs(now, limit, after);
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

  @PostConstruct
  void initializeCollections() {
    initializeCollections(true);
  }

  /** Initializes or validates collections for an embedding that explicitly selects startup mode. */
  void initializeCollections(boolean autoMigrate) {
    validateUuidRepresentation();
    MongoCollectionInitializer initializer =
        new MongoCollectionInitializer(database, ctx::startSession);
    if (autoMigrate) {
      initializer.initialize();
    } else {
      initializer.validate();
    }
  }

  /**
   * Probes the codec registry by encoding a known UUID and inspecting the BSON binary subtype byte.
   * Subtype 4 (RFC 4122 / STANDARD) passes; any other subtype indicates a non-STANDARD {@code
   * UuidRepresentation} that would corrupt UUIDv7 round-trips and is rejected at startup.
   */
  private void validateUuidRepresentation() {
    Codec<UUID> codec = database.getCodecRegistry().get(UUID.class);
    byte[] bytes;
    try (BasicOutputBuffer buffer = new BasicOutputBuffer();
        BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
      writer.writeStartDocument();
      writer.writeName("u");
      codec.encode(writer, new UUID(0L, 0L), EncoderContext.builder().build());
      writer.writeEndDocument();
      bytes = buffer.toByteArray();
    }
    // BSON layout for {"u": <binary>}:
    //   [0-3]  int32 totalSize
    //   [4]    0x05  (binary element type)
    //   [5]    'u'   (0x75)
    //   [6]    0x00  (cstring terminator)
    //   [7-10] int32 binary length (= 16)
    //   [11]   subtype  <-- byte we care about
    //   [12-27] 16 bytes of UUID data
    //   [28]   0x00  (document terminator)
    int subtype = bytes[11] & 0xFF;
    if (subtype != 4) {
      throw new RatchetConfigurationException(
          "ratchet-store-mongodb requires MongoClient with UuidRepresentation.STANDARD "
              + "(BSON binary subtype 4). Detected subtype "
              + subtype
              + " — likely UuidRepresentation.JAVA_LEGACY or another legacy variant. "
              + "Construct via MongoClientFactory.create(...) or set "
              + "MongoClientSettings.builder().uuidRepresentation(STANDARD) when supplying "
              + "your own MongoClient.");
    }
  }

  // ---------- RecurringJobStore delegates ----------

  @Override
  public RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    nodeId = StoreKeyValidation.requireStoredKey(nodeId, "node id");
    return recurringJobs.claimRecurringExecutions(
        limit, nodeId, tagFilter, annotationKeys, resumeAfter, accept);
  }

  @Override
  public boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
    return recurringJobs.supportsOverlapPolicy(policy);
  }

  @Override
  public Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    return recurringJobs.commitRecurringExecutions(plans);
  }

  @Override
  public void releaseClaim(RecurringClaim claim) {
    recurringJobs.releaseClaim(claim);
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    recurringJobs.advanceNextFire(id, nextFire);
  }

  @Override
  public void releaseClaim(UUID id) {
    recurringJobs.releaseClaim(id);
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
  public UUID createRecurring(RecurringJobDefinition definition, List<String> tags) {
    return recurringJobs.createRecurring(definition, tags);
  }

  @Override
  public boolean updateRecurring(UUID id, RecurringJobDefinition definition, List<String> tags) {
    return recurringJobs.updateRecurring(id, definition, tags);
  }

  @Override
  public boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    return recurringJobs.updateRecurringPreservingExecutionTarget(id, definition, tags);
  }

  @Override
  public Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags) {
    return recurringJobs.replaceRecurringTags(expected, tags);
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
  public List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset) {
    return recurringJobs.searchStoredRecurring(filter, limit, offset);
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
    return eventOutbox.findEventsCreatedBefore(cutoff, limit);
  }

  @Override
  public int deleteEvents(Collection<UUID> eventIds) {
    return eventOutbox.deleteEvents(eventIds);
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
    nodeIds =
        nodeIds.stream().map(id -> StoreKeyValidation.requireStoredKey(id, "node id")).toList();
    return crud.releaseBusinessKeyHolds(nodeIds);
  }

  @Override
  public int releaseBusinessKeyHolds(List<String> nodeIds, Instant cutoff) {
    return ctx.timedStoreOperation(
        "release_business_key_holds",
        () -> cleanupInactiveNodes(nodeIds, cutoff, crud::releaseBusinessKeyHolds),
        count -> count > 0 ? "deleted" : "miss");
  }

  private int cleanupInactiveNodes(
      List<String> nodeIds,
      Instant cutoff,
      BiFunction<ClientSession, List<String>, Integer> cleanup) {
    Objects.requireNonNull(cutoff, "cutoff");
    List<String> candidates =
        nodeIds.stream()
            .map(id -> StoreKeyValidation.requireStoredKey(id, "node id"))
            .distinct()
            .sorted()
            .toList();
    if (candidates.isEmpty()) return 0;
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            List<String> inactive =
                MongoNodeLockOperations.fenceInactiveNodes(ctx, session, candidates, cutoff);
            return inactive.isEmpty() ? 0 : cleanup.apply(session, inactive);
          },
          TRANSACTION_OPTIONS);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup inactive nodes", e);
    }
  }

  @Override
  public int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return crud.deleteExpiredBusinessKeyHolds(now, limit);
  }

  @Override
  public Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    return crud.findStatusesByIds(ids);
  }
}
