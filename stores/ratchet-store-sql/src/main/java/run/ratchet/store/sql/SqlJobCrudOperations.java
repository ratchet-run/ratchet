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
package run.ratchet.store.sql;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.JobWriteSupport;
import run.ratchet.store.util.PayloadEncryptor;

/** Routes job operations to the installed SQL dialect within the composite's transaction. */
public final class SqlJobCrudOperations implements SqlOperations.Jobs {

  public interface Reads {
    Optional<JobEntity> findById(UUID id);

    Optional<JobEntity> findByIdLatest(UUID id);

    Optional<JobMetadata> findMetadataById(UUID id);

    Optional<ClaimState> currentClaim(UUID jobId);

    JobStatus getJobStatus(UUID id);

    boolean wasCanceledUnderClaim(UUID id, long claimSeq);

    List<JobEntity> findByIds(List<UUID> ids);

    Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey);

    Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey);

    Optional<JobEntity> findByIdempotencyKey(String idempotencyKey);

    List<JobEntity> findDependants(UUID parentJobId, int limit, int offset);

    Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids);

    Optional<StoredJob> findStoredJob(UUID id);

    List<JobMetadata> findMetadataByIds(List<UUID> ids);

    List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset);

    Optional<StoredJob> findStoredJobForCompletion(UUID id);

    List<JobMetadata> findMetadataByIdsForCompletion(List<UUID> ids);

    List<JobMetadata> findDependantMetadataForCompletion(UUID parentJobId, int limit, int offset);
  }

  public interface Counts {
    long countPendingJobs();

    long countJobsByStatus(JobStatus status);

    Map<JobStatus, Long> countJobsByStatuses();

    long countActiveJobs(JobExecutionType jobType);

    long countActiveNodes();

    long countReadyJobs(Instant now);

    long countStuckJobs(Instant stuckThreshold);

    long countLongRunningJobs(Instant threshold);

    long countPendingBatchChildren();

    long countPendingJobsByPriority(JobPriority priority);

    Map<JobPriority, Long> countPendingJobsByPriorities();

    long countPendingJobsByType(JobExecutionType jobType);

    Map<JobExecutionType, Long> countPendingJobsByTypes();

    long countJobsByStatusSince(JobStatus status, Instant since);

    long countJobsWithRetries();

    double getRetryRateStats(Instant since);

    double getAverageProcessingTime(Instant since);

    double getAverageBatchSize(Instant since);

    Optional<Instant> getOldestPendingJobTime();

    long getQueueWaitTimePercentile(double percentile, Instant since);
  }

  public interface Deletes {
    void delete(UUID id);

    int deleteJobsByIds(List<UUID> ids);

    int deleteTerminalJobsByIds(List<UUID> ids);

    int deleteDlqOlderThan(Instant cutoff);

    int closeStaleExecutions(Instant cutoff, int limit);

    OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit);

    OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit);

    int releaseBusinessKeyHolds(List<String> nodeIds);

    int deleteExpiredBusinessKeyHolds(Instant now, int limit);
  }

  public interface Writes {
    JobEntity create(JobEntity job);

    JobEntity save(JobEntity job);

    void bulkInsert(List<JobEntity> jobs);

    void saveInsert(JobEntity job, boolean idempotencyKeyReserved);

    boolean tryReserveIdempotencyKey(JobEntity job, Timestamp now);
  }

  public interface TagCounts {
    Map<JobStatus, Long> countJobsByStatusForTag(String tag);

    Map<String, Long> countJobsByParamForTag(String tag, String paramKey);

    Map<String, Long> countJobsByExecutionNodeForTag(String tag);
  }

  private final Reads reads;
  private final Counts counts;
  private final Deletes deletes;
  private final Writes writes;
  private final TagCounts tags;

  public SqlJobCrudOperations(
      Reads reads, Counts counts, Deletes deletes, Writes writes, TagCounts tags) {
    this.reads = reads;
    this.counts = counts;
    this.deletes = deletes;
    this.writes = writes;
    this.tags = tags;
  }

  @Override
  public JobEntity create(JobEntity job) {
    JobWriteSupport.requireOrdinaryJob(job);
    return writes.create(job);
  }

  public void reservePartitionParentKey(JobEntity parent) {
    if (!writes.tryReserveIdempotencyKey(parent, Timestamp.from(Instant.now()))) {
      throw new DuplicateIdempotencyKeyException(parent.getIdempotencyKey());
    }
  }

  public void createWithReservedIdempotencyKey(JobEntity parent) {
    writes.saveInsert(parent, true);
  }

  @Override
  public JobEntity save(JobEntity job) {
    return writes.save(job);
  }

  @Override
  public Optional<JobEntity> findById(UUID id) {
    return reads.findById(id);
  }

  @Override
  public Optional<JobEntity> findByIdLatest(UUID id) {
    return reads.findByIdLatest(id);
  }

  @Override
  public Optional<StoredJob> findStoredJob(UUID id) {
    return reads.findStoredJob(id);
  }

  @Override
  public List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    return reads.findMetadataByIds(ids);
  }

  @Override
  public List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset) {
    return reads.findDependantMetadata(parentJobId, limit, offset);
  }

  @Override
  public Optional<JobMetadata> findMetadataById(UUID id) {
    return reads.findMetadataById(id);
  }

  @Override
  public void delete(UUID id) {
    deletes.delete(id);
  }

  @Override
  public Optional<ClaimState> currentClaim(UUID jobId) {
    return reads.currentClaim(jobId);
  }

  @Override
  public JobStatus getJobStatus(UUID id) {
    return reads.getJobStatus(id);
  }

  @Override
  public boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    return reads.wasCanceledUnderClaim(id, claimSeq);
  }

  @Override
  public List<JobEntity> findByIds(List<UUID> ids) {
    return reads.findByIds(ids);
  }

  @Override
  public Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    return reads.findBusinessKeyHolder(businessKey);
  }

  @Override
  public Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey) {
    return reads.findOriginalJobIdByIdempotencyKey(idempotencyKey);
  }

  @Override
  public Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    return reads.findByIdempotencyKey(idempotencyKey);
  }

  @Override
  public List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return reads.findDependants(parentJobId, limit, offset);
  }

  @Override
  public long countPendingJobs() {
    return counts.countPendingJobs();
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    return counts.countJobsByStatus(status);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    return counts.countJobsByStatuses();
  }

  @Override
  public long countActiveJobs(JobExecutionType jobType) {
    return counts.countActiveJobs(jobType);
  }

  @Override
  public long countActiveNodes() {
    return counts.countActiveNodes();
  }

  @Override
  public long countReadyJobs(Instant now) {
    return counts.countReadyJobs(now);
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return counts.countStuckJobs(stuckThreshold);
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return counts.countLongRunningJobs(threshold);
  }

  @Override
  public long countPendingBatchChildren() {
    return counts.countPendingBatchChildren();
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    return counts.countPendingJobsByPriority(priority);
  }

  @Override
  public Map<JobPriority, Long> countPendingJobsByPriorities() {
    return counts.countPendingJobsByPriorities();
  }

  @Override
  public long countPendingJobsByType(JobExecutionType jobType) {
    return counts.countPendingJobsByType(jobType);
  }

  @Override
  public Map<JobExecutionType, Long> countPendingJobsByTypes() {
    return counts.countPendingJobsByTypes();
  }

  @Override
  public long countJobsByStatusSince(JobStatus status, Instant since) {
    return counts.countJobsByStatusSince(status, since);
  }

  @Override
  public long countJobsWithRetries() {
    return counts.countJobsWithRetries();
  }

  @Override
  public double getRetryRateStats(Instant since) {
    return counts.getRetryRateStats(since);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    return counts.getAverageProcessingTime(since);
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    return counts.getAverageBatchSize(since);
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    return counts.getOldestPendingJobTime();
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile, Instant since) {
    return counts.getQueueWaitTimePercentile(percentile, since);
  }

  @Override
  public void bulkInsert(List<JobEntity> jobs) {
    jobs.forEach(JobWriteSupport::requireOrdinaryJob);
    writes.bulkInsert(jobs);
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    return deletes.deleteJobsByIds(ids);
  }

  public int deleteTerminalJobsByIds(List<UUID> ids) {
    return deletes.deleteTerminalJobsByIds(ids);
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    return deletes.deleteDlqOlderThan(cutoff);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    return deletes.closeStaleExecutions(cutoff, limit);
  }

  @Override
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    return deletes.resetOrphanJobsBefore(cutoff, maxCrashRedeliveries, limit);
  }

  @Override
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    return deletes.resetOrphanJobsForNode(nodeId, maxCrashRedeliveries, limit);
  }

  @Override
  public Map<JobStatus, Long> countJobsByStatusForTag(String tag) {
    return tags.countJobsByStatusForTag(tag);
  }

  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    return PayloadEncryptor.unescapeParamCounts(tags.countJobsByParamForTag(tag, paramKey));
  }

  @Override
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    return tags.countJobsByExecutionNodeForTag(tag);
  }

  @Override
  public int releaseBusinessKeyHolds(List<String> nodeIds) {
    return deletes.releaseBusinessKeyHolds(nodeIds);
  }

  @Override
  public int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return deletes.deleteExpiredBusinessKeyHolds(now, limit);
  }

  @Override
  public Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    return reads.findStatusesByIds(ids);
  }

  @Override
  public Optional<StoredJob> findStoredJobForCompletion(UUID id) {
    return reads.findStoredJobForCompletion(id);
  }

  @Override
  public List<JobMetadata> findMetadataByIdsForCompletion(List<UUID> ids) {
    return reads.findMetadataByIdsForCompletion(ids);
  }

  @Override
  public List<JobMetadata> findDependantMetadataForCompletion(
      UUID parentJobId, int limit, int offset) {
    return reads.findDependantMetadataForCompletion(parentJobId, limit, offset);
  }
}
