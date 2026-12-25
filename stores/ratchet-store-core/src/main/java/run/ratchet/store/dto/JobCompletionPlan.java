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
package run.ratchet.store.dto;

import java.io.Serial;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobExecutionType;

/**
 * Immutable scheduler mutations that must commit with a job's terminal transition.
 *
 * <p>A non-null {@code expectedAttempts} additionally requires the stored attempt count to match
 * and requires either the owning claim sequence or the observed WAITING version. A wait fence
 * compares the live queue version so an older scan cannot consume a later wait generation.
 */
public record JobCompletionPlan(
    UUID jobId,
    JobStatus expectedStatus,
    JobStatus terminalStatus,
    String resultJson,
    String resultType,
    String errorMessage,
    int attempts,
    Instant start,
    Instant end,
    Long durationMs,
    Long queueWaitMs,
    UUID batchId,
    BatchCompletion completedBatch,
    List<DependencyTransition> dependencies,
    @Nullable Long expectedClaimSeq,
    @Nullable Integer expectedAttempts,
    List<OutboxEvent> outboxEvents,
    @Nullable UUID commitToken,
    @Nullable Integer expectedWaitingVersion,
    boolean guardBatchAssociation) {

  public long childRunTimeMs() {
    return batchContributionMs(childExecutionDurationMs());
  }

  public static long batchContributionMs(@Nullable Number durationMs) {
    return durationMs == null ? 0L : Math.max(0L, durationMs.longValue());
  }

  public long childExecutionDurationMs() {
    return durationMs == null
            || expectedStatus == JobStatus.WAITING
            || terminalStatus == JobStatus.CANCELED
        ? 0L
        : durationMs;
  }

  public JobCompletionPlan(
      UUID jobId,
      JobStatus expectedStatus,
      JobStatus terminalStatus,
      String resultJson,
      String resultType,
      String errorMessage,
      int attempts,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs,
      UUID batchId,
      BatchCompletion completedBatch,
      List<DependencyTransition> dependencies,
      @Nullable Long expectedClaimSeq,
      @Nullable Integer expectedAttempts,
      List<OutboxEvent> outboxEvents,
      @Nullable UUID commitToken,
      @Nullable Integer expectedWaitingVersion) {
    this(
        jobId,
        expectedStatus,
        terminalStatus,
        resultJson,
        resultType,
        errorMessage,
        attempts,
        start,
        end,
        durationMs,
        queueWaitMs,
        batchId,
        completedBatch,
        dependencies,
        expectedClaimSeq,
        expectedAttempts,
        outboxEvents,
        commitToken,
        expectedWaitingVersion,
        false);
  }

  /** Requires the child's current batch association to match the terminal plan. */
  public JobCompletionPlan withBatchAssociationGuard() {
    return new JobCompletionPlan(
        jobId,
        expectedStatus,
        terminalStatus,
        resultJson,
        resultType,
        errorMessage,
        attempts,
        start,
        end,
        durationMs,
        queueWaitMs,
        batchId,
        completedBatch,
        dependencies,
        expectedClaimSeq,
        expectedAttempts,
        outboxEvents,
        commitToken,
        expectedWaitingVersion,
        true);
  }

  public void checkBatchAssociation(@Nullable UUID actualBatchId) {
    if (guardBatchAssociation && !Objects.equals(batchId, actualBatchId))
      throw new BatchAssociationChanged(jobId, actualBatchId);
  }

  /** The terminal transaction found a new parent before applying any part of its plan. */
  public static final class BatchAssociationChanged extends RatchetTransientStoreException {
    @Serial private static final long serialVersionUID = 1L;
    private final UUID actualBatchId;

    public BatchAssociationChanged(UUID jobId, @Nullable UUID actualBatchId) {
      super("Batch association changed while completing " + jobId);
      this.actualBatchId = actualBatchId;
    }

    public @Nullable UUID actualBatchId() {
      return actualBatchId;
    }
  }

  /** Identifies this exact write so an ambiguous acknowledgement can be resolved. */
  public JobCompletionPlan withCommitToken(UUID token) {
    return new JobCompletionPlan(
        jobId,
        expectedStatus,
        terminalStatus,
        resultJson,
        resultType,
        errorMessage,
        attempts,
        start,
        end,
        durationMs,
        queueWaitMs,
        batchId,
        completedBatch,
        dependencies,
        expectedClaimSeq,
        expectedAttempts,
        outboxEvents,
        token,
        expectedWaitingVersion,
        guardBatchAssociation);
  }

  public JobCompletionPlan {
    Objects.requireNonNull(jobId);
    Objects.requireNonNull(expectedStatus);
    if (terminalStatus != JobStatus.SUCCEEDED
        && terminalStatus != JobStatus.FAILED
        && terminalStatus != JobStatus.CANCELED) {
      throw new IllegalArgumentException("Completion requires a terminal status");
    }
    if (expectedWaitingVersion != null
        && (expectedStatus != JobStatus.WAITING || expectedAttempts == null)) {
      throw new IllegalArgumentException(
          "A wait fence requires WAITING and an expected attempt count");
    }
    if (expectedAttempts != null && expectedClaimSeq == null && expectedWaitingVersion == null) {
      throw new IllegalArgumentException(
          "An attempts fence requires an expected claim sequence or wait version");
    }
    dependencies = List.copyOf(dependencies);
    outboxEvents = outboxEvents == null ? List.of() : List.copyOf(outboxEvents);
    if (batchId != null && completedBatch != null) {
      throw new IllegalArgumentException(
          "A completion cannot be both a batch child and batch parent");
    }
  }

  /**
   * A dependent's snapshot guard and its desired schedule/status. Cancellation releases its key.
   * Pending and waiting dependents cannot become recurring definitions. On cancellation the store
   * saves a supplied error message as the job's last error.
   */
  public record DependencyTransition(
      UUID jobId,
      JobStatus expectedStatus,
      Integer expectedVersion,
      Instant expectedScheduledTime,
      JobStatus status,
      Instant scheduledTime,
      JobExecutionType jobType,
      @Nullable String payload,
      @Nullable String encryptionKeyId,
      @Nullable String errorMessage) {
    public DependencyTransition(
        UUID jobId,
        JobStatus expectedStatus,
        Integer expectedVersion,
        Instant expectedScheduledTime,
        JobStatus status,
        Instant scheduledTime,
        JobExecutionType jobType) {
      this(
          jobId,
          expectedStatus,
          expectedVersion,
          expectedScheduledTime,
          status,
          scheduledTime,
          jobType,
          null,
          null,
          null);
    }

    public DependencyTransition {
      if (errorMessage != null && status != JobStatus.CANCELED) {
        throw new IllegalArgumentException("Only a canceled dependency can have an error message");
      }
      Objects.requireNonNull(jobId);
      Objects.requireNonNull(expectedStatus);
      Objects.requireNonNull(status);
      Objects.requireNonNull(jobType);
      if (status != JobStatus.PENDING
          && status != JobStatus.WAITING
          && status != JobStatus.CANCELED) {
        throw new IllegalArgumentException(
            "A dependency must remain pending/waiting or be canceled");
      }
      if (status != JobStatus.CANCELED && jobType == JobExecutionType.RECURRING) {
        throw new IllegalArgumentException(
            "A live dependency cannot become a recurring definition");
      }
    }
  }

  /** Snapshot guard for completing a synthetic batch parent and its completion flag atomically. */
  public record BatchCompletion(
      int totalItems, int completedItems, int failedItems, long childRunTimeMs) {
    public BatchCompletion {
      if (totalItems < 0
          || completedItems < 0
          || failedItems < 0
          || (long) completedItems + failedItems < totalItems) {
        throw new IllegalArgumentException(
            "Batch completion requires nonnegative, complete counters");
      }
    }
  }
}
