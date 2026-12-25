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

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import run.ratchet.api.JobFilter;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.ClaimSettlement;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobPauseStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.NodeStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** Operation objects used by one SQL store composite. */
public record SqlOperations(
    Jobs jobs,
    Queries query,
    JobClaimStore claims,
    Lifecycle lifecycle,
    PartitionStore partitions,
    BatchStore batches,
    NodeLocks nodeLocks,
    ArchiveStore archives,
    Auxiliary auxiliary,
    Tags tags,
    SignalStore signals,
    RecurringJobStore recurringJobs,
    Extensions extensions) {
  public interface Jobs extends JobCrudStore, JobBulkStore, JobAnalyticsStore {
    Optional<ClaimState> currentClaim(UUID jobId);

    Optional<StoredJob> findStoredJobForCompletion(UUID id);

    List<JobMetadata> findMetadataByIdsForCompletion(List<UUID> ids);

    List<JobMetadata> findDependantMetadataForCompletion(UUID parentJobId, int limit, int offset);
  }

  public interface Queries {
    List<JobEntity> searchJobs(JobFilter filter, int limit, int offset);

    List<StoredJob> searchStoredJobs(JobFilter filter, int limit, int offset);

    long countJobs(JobFilter filter);

    List<UUID> findRetryableFailedJobIds(JobFilter filter, int limit);
  }

  public interface Lifecycle
      extends JobBatchStatusStore, JobRetryStore, JobPauseStore, TerminalOutcomes {
    ClaimSettlement settleClaim(UUID jobId, String nodeId, long claimSeq);

    boolean releaseClaimAfter(
        UUID id,
        Instant scheduledTime,
        int expectedAttempts,
        long claimSeq,
        BooleanSupplier beforeRelease);
  }

  public interface TerminalOutcomes {
    boolean markJobSucceeded(
        UUID id,
        String resultJson,
        String resultType,
        Instant start,
        Instant end,
        Long durationMs,
        Long queueWaitMs);

    boolean markJobSucceededMinimal(
        UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs);

    boolean markJobFailedTerminal(
        UUID id,
        String terminalError,
        int totalAttempts,
        @Nullable Long expectedClaimSeq,
        @Nullable Long childRunTimeMs);

    boolean markJobSucceededAndUpdateBatch(
        UUID jobId,
        String resultJson,
        String resultType,
        Instant start,
        Instant end,
        Long durationMs,
        Long queueWaitMs,
        UUID batchId);

    boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil);

    boolean releaseBusinessKeyHold(UUID jobId, long claimSeq);

    boolean cancelJob(UUID id);
  }

  public interface NodeLocks extends NodeStore, LockStore {
    /** Locks the present stale row against heartbeat writes for the caller's transaction. */
    boolean lockInactiveNode(String nodeId, Instant cutoff);
  }

  public interface Auxiliary extends JobAuditStore, WorkflowConditionStore, ResourcePermitStore {
    SqlExecutionHistory executionHistory();

    List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId);
  }

  public interface Tags extends TagStore {
    List<UUID> findJobIdsByTag(String tag, int limit, int offset);
  }

  public interface Extensions extends JobPropertyStore, JobStateStore {
    StateWriteResult writeClaimState(
        UUID jobId, String namespace, String state, @Nullable Integer expectedVersion);
  }
}
