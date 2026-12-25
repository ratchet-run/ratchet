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
import java.util.UUID;
import java.util.function.BooleanSupplier;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.store.spi.ClaimSettlement;
import run.ratchet.store.spi.JobPauseStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.util.BulkRetryFilters;

/** Routes lifecycle operations to the installed SQL dialect within the composite's transaction. */
public final class SqlJobLifecycleOperations implements SqlOperations.Lifecycle {
  public interface StatusTransitions extends JobPauseStore {
    boolean tryPickUpJob(UUID id, String nodeId);
  }

  public interface Terminal extends JobRetryStore, SqlOperations.TerminalOutcomes {
    boolean releaseClaimAfter(
        UUID id,
        Instant scheduledTime,
        int expectedAttempts,
        long claimSeq,
        BooleanSupplier beforeRelease);

    void updateJobStatus(UUID id, JobStatus status, String errorMessage);

    boolean compareAndSwapStatus(UUID id, JobStatus expected, JobStatus newStatus, String error);

    int resetFailedToPending(List<UUID> ids);
  }

  private final StatusTransitions transitions;
  private final Terminal terminals;
  private final SqlJobResetAndTagCancellation resetAndCancel;
  private final SqlOperations.Queries query;

  public SqlJobLifecycleOperations(
      StatusTransitions transitions,
      Terminal terminals,
      SqlJobResetAndTagCancellation resetAndCancel,
      SqlOperations.Queries query) {
    this.transitions = transitions;
    this.terminals = terminals;
    this.resetAndCancel = resetAndCancel;
    this.query = query;
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    terminals.updateJobStatus(id, status, errorMessage);
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    return terminals.compareAndSwapStatus(id, expected, newStatus, error);
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return terminals.incrementRetryAttempt(id, expectedClaimSeq, expectedAttempts);
  }

  @Override
  public boolean tryPickUpJob(UUID id, String nodeId) {
    return transitions.tryPickUpJob(id, nodeId);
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
    return terminals.markJobSucceeded(
        id, resultJson, resultType, start, end, durationMs, queueWaitMs);
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return terminals.markJobSucceededMinimal(id, start, end, durationMs, queueWaitMs);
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
    return terminals.markJobSucceededAndUpdateBatch(
        jobId, resultJson, resultType, start, end, durationMs, queueWaitMs, batchId);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return terminals.releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq);
  }

  @Override
  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return terminals.releaseClaimForMissingTarget(
        id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince);
  }

  @Override
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return terminals.markMissingTarget(id, missingSince);
  }

  @Override
  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return terminals.clearMissingTarget(id, claimSeq);
  }

  @Override
  public boolean releaseClaimAfter(
      UUID id,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      BooleanSupplier beforeRelease) {
    return terminals.releaseClaimAfter(
        id, scheduledTime, expectedAttempts, claimSeq, beforeRelease);
  }

  @Override
  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    return terminals.retryClaim(retry);
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    return terminals.scheduleJobRetry(id, error, newScheduledTime, attempts, expectedClaimSeq);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    return terminals.retryWaitingAfterSignalTimeout(
        id, error, scheduledTime, expectedAttempts, expectedVersion);
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id,
      String terminalError,
      int totalAttempts,
      @Nullable Long expectedClaimSeq,
      @Nullable Long childRunTimeMs) {
    return terminals.markJobFailedTerminal(
        id, terminalError, totalAttempts, expectedClaimSeq, childRunTimeMs);
  }

  @Override
  public boolean cancelJob(UUID id) {
    return terminals.cancelJob(id);
  }

  @Override
  public ClaimSettlement settleClaim(UUID id, String nodeId, long claimSeq) {
    return resetAndCancel.settleClaim(id, nodeId, claimSeq);
  }

  @Override
  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    return resetAndCancel.resetRunningJob(id, nodeId, expectedClaimSeq);
  }

  @Override
  public int resetRunningJobs(String nodeId) {
    return resetAndCancel.resetRunningJobs(nodeId);
  }

  @Override
  public int cancelJobsByTag(String tag) {
    return resetAndCancel.cancelJobsByTag(tag);
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    return terminals.resetFailedToPending(id);
  }

  @Override
  public int resetFailedToPending(JobFilter filter, int limit) {
    JobFilter failed = BulkRetryFilters.normalize(filter, limit);
    if (failed == null) {
      return 0;
    }
    List<UUID> ids = query.findRetryableFailedJobIds(failed, limit);
    return terminals.resetFailedToPending(ids);
  }

  @Override
  public boolean transitionToPaused(UUID id, JobStatus expected) {
    return transitions.transitionToPaused(id, expected);
  }

  @Override
  public boolean transitionFromPaused(UUID id, JobStatus target) {
    return transitions.transitionFromPaused(id, target);
  }

  @Override
  public JobStatus transitionFromPausedAtomic(UUID id) {
    return transitions.transitionFromPausedAtomic(id);
  }

  @Override
  public boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    return terminals.cancelRunningJob(id, keyHeldUntil);
  }

  @Override
  public boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return terminals.releaseBusinessKeyHold(jobId, claimSeq);
  }
}
