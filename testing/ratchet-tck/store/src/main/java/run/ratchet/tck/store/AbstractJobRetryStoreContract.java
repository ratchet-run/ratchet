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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.persistUnreadable;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;

/** Base contract tests for {@code JobRetryStore}. */
public abstract class AbstractJobRetryStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupRetryFixture() {
    cleanupStore();
  }

  @Test
  void retryClaimChargesAndReleasesTheClaimOnlyOnce() {
    JobEntity claimed = newReleaseClaim();
    Instant deadline = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    ClaimRetry retry =
        new ClaimRetry(claimed.getId(), claimed.getClaimSeq(), 2, false, "retry", deadline);

    assertEquals(ClaimRetryResult.SCHEDULED, store().retryClaim(retry));
    JobEntity released = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(3, released.getAttempts());
    assertEquals(claimed.getVersion() + 2, released.getVersion());
    assertEquals(deadline, released.getScheduledTime());
    assertEquals("retry", released.getLastError());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertEquals(claimed.getClaimSeq(), released.getClaimSeq());

    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(retry));
    assertReleaseUnchanged(released);
  }

  @Test
  void retryClaimReleasesAnAlreadyChargedClaimWithoutChargingAgain() {
    JobEntity claimed = newReleaseClaim();
    ClaimRetry retry =
        new ClaimRetry(claimed.getId(), claimed.getClaimSeq(), 2, true, "timeout", Instant.now());

    assertEquals(ClaimRetryResult.SCHEDULED, store().retryClaim(retry));
    JobEntity released = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(2, released.getAttempts());
    assertEquals(claimed.getVersion() + 1, released.getVersion());
  }

  @Test
  void retryClaimCommitsTheExistingFailedExecutionWithTheRelease() {
    JobAuditStore audit = auditStore();
    JobEntity claimed = newReleaseClaim();
    var started = audit.saveExecution(JobExecutionEntity.start(claimed.getId(), 3, "node-1"));
    FailedExecution failure = failedExecution(started);
    Instant deadline = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    ClaimRetry retry =
        new ClaimRetry(
            claimed.getId(), claimed.getClaimSeq(), 2, false, "retry", deadline, failure);

    assertEquals(ClaimRetryResult.SCHEDULED, store().retryClaim(retry));
    JobEntity released = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(3, released.getAttempts());
    assertEquals(deadline, released.getScheduledTime());

    var saved = audit.findLatestExecution(claimed.getId()).orElseThrow();
    assertEquals(started.getId(), saved.getId());
    assertEquals(failure.attempt(), saved.getAttempt());
    assertEquals(failure.nodeId(), saved.getNodeId());
    assertEquals(ExecutionStatus.FAILED, saved.getStatus());
    assertEquals(failure.endedAt(), saved.getEndedAt());
    assertEquals(500L, saved.getDurationMs());
    assertEquals(failure.errorClass(), saved.getErrorClass());
    assertEquals(failure.errorMessage(), saved.getErrorMessage());

    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(retry));
    assertReleaseUnchanged(released);
    assertEquals(1, audit.countExecutionAttempts(claimed.getId()));
  }

  @Test
  void retryClaimDoesNotWriteFailedExecutionAfterAMissOrCancellation() {
    JobAuditStore audit = auditStore();
    JobEntity claimed = newReleaseClaim();
    var started = audit.saveExecution(JobExecutionEntity.start(claimed.getId(), 3, "node-1"));
    FailedExecution failure = failedExecution(started);
    Instant deadline = Instant.now().plusSeconds(300);
    ClaimRetry stale =
        new ClaimRetry(
            claimed.getId(), claimed.getClaimSeq() - 1, 2, false, "retry", deadline, failure);
    ClaimRetry current =
        new ClaimRetry(
            claimed.getId(), claimed.getClaimSeq(), 2, false, "retry", deadline, failure);

    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(stale));
    assertReleaseUnchanged(claimed);
    assertEquals(
        ExecutionStatus.RUNNING,
        audit.findLatestExecution(claimed.getId()).orElseThrow().getStatus());

    assertTrue(store().cancelJob(claimed.getId()));
    JobEntity canceled = store().findById(claimed.getId()).orElseThrow();
    assertEquals(ClaimRetryResult.CANCELED_UNDER_CLAIM, store().retryClaim(current));
    assertReleaseUnchanged(canceled);
    assertEquals(1, audit.countExecutionAttempts(claimed.getId()));
    var saved = audit.findLatestExecution(claimed.getId()).orElseThrow();
    assertEquals(started.getId(), saved.getId());
    assertEquals(ExecutionStatus.RUNNING, saved.getStatus());
    assertNull(saved.getEndedAt());
    assertNull(saved.getErrorMessage());
  }

  private static FailedExecution failedExecution(JobExecutionEntity started) {
    Instant start = started.getStartedAt().truncatedTo(ChronoUnit.MILLIS);
    return new FailedExecution(
        started.getId(),
        started.getJobId(),
        started.getAttempt(),
        started.getNodeId(),
        start,
        start.plusMillis(500),
        "example.TransientFailure",
        "retry");
  }

  @Test
  void retryClaimFencesTheOwnerAndClassifiesItsCancellation() {
    JobEntity claimed = newReleaseClaim();
    Instant deadline = Instant.now().plusSeconds(300);
    ClaimRetry current =
        new ClaimRetry(claimed.getId(), claimed.getClaimSeq(), 2, false, "retry", deadline);
    ClaimRetry stale =
        new ClaimRetry(claimed.getId(), claimed.getClaimSeq() - 1, 2, false, "retry", deadline);
    ClaimRetry wrongCount =
        new ClaimRetry(claimed.getId(), claimed.getClaimSeq(), 1, false, "retry", deadline);
    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(stale));
    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(wrongCount));
    assertReleaseUnchanged(claimed);
    assertTrue(store().cancelJob(claimed.getId()));
    JobEntity canceled = store().findById(claimed.getId()).orElseThrow();
    assertEquals(ClaimRetryResult.CANCELED_UNDER_CLAIM, store().retryClaim(current));
    assertEquals(ClaimRetryResult.SUPERSEDED, store().retryClaim(stale));
    assertReleaseUnchanged(canceled);
    assertEquals(
        ClaimRetryResult.SUPERSEDED,
        store().retryClaim(new ClaimRetry(UUID.randomUUID(), 1, 0, false, null, deadline)));
  }

  @Test
  void retryClaimRoutesTheChildUsingItsStoredParent() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = claimedChild(parent.getId());
    ClaimRetry retry =
        new ClaimRetry(child.getId(), child.getClaimSeq(), 0, false, "retry", Instant.now());

    JobEntity initialParent = store().findById(parent.getId()).orElseThrow();
    assertEquals(
        ClaimRetryResult.SUPERSEDED,
        store()
            .retryClaim(
                new ClaimRetry(child.getId(), child.getClaimSeq(), 1, false, null, Instant.now())));
    assertEquals(
        initialParent.getVersion(), store().findById(parent.getId()).orElseThrow().getVersion());
    assertReleaseUnchanged(child);
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(ClaimRetryResult.SCHEDULED, store().retryClaim(retry));
    JobEntity released = store().findById(child.getId()).orElseThrow();
    assertEquals(JobStatus.PAUSED, released.getStatus());
    assertEquals(JobStatus.PENDING, released.getPausedFromStatus());
    assertEquals(1, released.getAttempts());
  }

  @Test
  void retryClaimLeavesClosedParentsAndChildrenUnchanged() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = claimedChild(parent.getId());
    assertTrue(store().cancelJob(parent.getId()));
    JobEntity closed = store().findById(parent.getId()).orElseThrow();
    Instant deadline = Instant.now();
    assertEquals(
        ClaimRetryResult.parentClosed(parent.getId(), JobStatus.CANCELED),
        store()
            .retryClaim(
                new ClaimRetry(child.getId(), child.getClaimSeq(), 0, false, null, deadline)));
    assertEquals(
        ClaimRetryResult.SUPERSEDED,
        store()
            .retryClaim(
                new ClaimRetry(child.getId(), child.getClaimSeq() + 1, 0, false, null, deadline)));
    assertReleaseUnchanged(closed);
    assertReleaseUnchanged(child);
  }

  @Test
  void retryClaimRequiresAnExistingParentForAStoredBatchChild() {
    batchStore();
    JobEntity child = newPendingJob();
    child.setStatus(JobStatus.RUNNING);
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(UUID.randomUUID());
    child.setPickedBy("node-1");
    child.setPickedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS));
    child = persist(child);
    JobEntity stored = store().findById(child.getId()).orElseThrow();
    ClaimRetry retry =
        new ClaimRetry(
            stored.getId(),
            stored.getClaimSeq(),
            stored.getAttempts(),
            false,
            "retry",
            Instant.now());

    assertEquals(
        ClaimRetryResult.parentClosed(stored.getDependsOn(), null), store().retryClaim(retry));
    assertReleaseUnchanged(stored);
  }

  private JobEntity claimedChild(UUID parent) {
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent);
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    return store().findById(child.getId()).orElseThrow();
  }

  @Test
  void incrementRetryAttempt_requiresRetryableStatus() {
    var saved = persist(newPendingJob());

    assertEquals(
        -1,
        store().incrementRetryAttempt(saved.getId(), null, null),
        "Retry attempts should not increment for non-retryable jobs");

    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    assertEquals(1, store().incrementRetryAttempt(saved.getId(), null, null));
  }

  @Test
  void scheduleJobRetry_setsNewTimeAndAttempts() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Instant retryTime = Instant.now().plusSeconds(300);
    boolean retried =
        store().scheduleJobRetry(saved.getId(), "transient error", retryTime, 1, null);

    assertTrue(retried, "scheduleJobRetry should succeed for a running job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus(), "Job should be back to PENDING");
  }

  @Test
  void scheduleJobRetry_supportsWaitingSignalTimeouts() {
    var waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    waiting.setSignalTimeout(Instant.now().minusSeconds(1));
    var saved = persist(waiting);

    assertEquals(1, store().incrementRetryAttempt(saved.getId(), null, null));

    Instant retryTime = Instant.now().plusSeconds(300);
    boolean retried = store().scheduleJobRetry(saved.getId(), "signal timeout", retryTime, 1, null);

    assertTrue(retried, "scheduleJobRetry should succeed for a WAITING timeout");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus(), "Job should be back to PENDING");
  }

  @Test
  void releaseClaim_returnsRunningClaimToPendingWithoutCharging() {
    JobEntity claimed = newReleaseClaim();
    Instant time = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    assertTrue(store().releaseClaim(claimed.getId(), "release", time, 2, claimed.getClaimSeq()));
    JobEntity released = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(time, released.getScheduledTime());
    assertEquals("release", released.getLastError());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertEquals(2, released.getAttempts());
    assertEquals(claimed.getClaimSeq(), released.getClaimSeq());
  }

  @Test
  void releaseClaim_nullReasonClearsLastError() {
    JobEntity job = newPendingJob();
    job.setAttempts(2);
    job.setLastError("previous failure");
    job = persist(job);
    assertTrue(store().tryPickUpJob(job.getId(), "node-1"));
    JobEntity claimed = store().findById(job.getId()).orElseThrow();
    Instant time = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    assertTrue(store().releaseClaim(job.getId(), null, time, 2, claimed.getClaimSeq()));
    JobEntity released = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(2, released.getAttempts());
    assertNull(released.getLastError());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertEquals(time, released.getScheduledTime());
  }

  @Test
  void releaseClaim_missesStaleClaim() {
    JobEntity claimed = newReleaseClaim();
    assertFalse(
        store()
            .releaseClaim(claimed.getId(), "stale", Instant.now(), 2, claimed.getClaimSeq() - 1));
    assertReleaseUnchanged(claimed);
  }

  @Test
  void releaseClaim_missesAfterChargeUnderSameClaim() {
    JobEntity claimed = newReleaseClaim();
    assertEquals(3, store().incrementRetryAttempt(claimed.getId(), claimed.getClaimSeq(), null));
    assertFalse(
        store().releaseClaim(claimed.getId(), "release", Instant.now(), 2, claimed.getClaimSeq()));
    JobEntity charged = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, charged.getStatus());
    assertEquals(3, charged.getAttempts());
    assertEquals(claimed.getPickedBy(), charged.getPickedBy());
    assertEquals(claimed.getClaimSeq(), charged.getClaimSeq());
    assertTrue(
        store()
            .scheduleJobRetry(claimed.getId(), "timeout", Instant.now(), 3, claimed.getClaimSeq()));
    JobEntity retried = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, retried.getStatus());
    assertEquals(3, retried.getAttempts());
  }

  @Test
  void releaseClaim_rejectsWaitingAndNonRunningRows() {
    JobEntity waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    waiting.setSignalTimeout(Instant.now().minusSeconds(1));
    waiting = persist(waiting);
    JobEntity pending = persist(newPendingJob());
    for (JobEntity job : List.of(waiting, pending)) {
      JobEntity before = store().findById(job.getId()).orElseThrow();
      assertFalse(
          store()
              .releaseClaim(
                  job.getId(),
                  "release",
                  Instant.now(),
                  before.getAttempts(),
                  before.getClaimSeq()));
      assertReleaseUnchanged(before);
    }
    assertFalse(store().releaseClaim(UUID.randomUUID(), "missing", Instant.now(), 0, 0L));
  }

  @Test
  void releaseClaim_releasesIntoPausedBatchUntilResume() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child.setAttempts(2);
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    long claimSeq = store().findById(child.getId()).orElseThrow().getClaimSeq();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));

    assertFalse(store().releaseClaim(child.getId(), "stale", Instant.now(), 99, claimSeq - 1));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(child.getId()));
    Instant retryTime = Instant.now().minusSeconds(1);
    assertTrue(store().releaseClaim(child.getId(), "parent check failed", retryTime, 2, claimSeq));

    JobEntity released = store().findById(child.getId()).orElseThrow();
    assertEquals(JobStatus.PAUSED, released.getStatus());
    assertEquals(JobStatus.PENDING, released.getPausedFromStatus());
    assertEquals(2, released.getAttempts());
    assertEquals(claimSeq, released.getClaimSeq().longValue());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertFalse(store().tryPickUpJob(child.getId(), "node-2"));
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().resumeBatchChildren(parent.getId()));
    assertTrue(store().tryPickUpJob(child.getId(), "node-2"));
  }

  private JobEntity releaseForMissingTarget(JobEntity claimed, Instant missingSince) {
    assertTrue(
        store()
            .releaseClaimForMissingTarget(
                claimed.getId(),
                "class not found",
                Instant.now().minusSeconds(1),
                claimed.getAttempts(),
                claimed.getClaimSeq(),
                missingSince));
    return store().findById(claimed.getId()).orElseThrow();
  }

  private JobEntity claimAgain(JobEntity released) {
    assertTrue(store().tryPickUpJob(released.getId(), "node-2"));
    return store().findById(released.getId()).orElseThrow();
  }

  @Test
  void unreadableClaimKeepsFirstMissingTime() {
    try {
      UUID id = persistUnreadable(this);
      Instant first = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
      for (int i = 0; i < 2; i++) {
        assertTrue(store().tryPickUpJob(id, "worker"));
        JobMetadata claim = store().findMetadataById(id).orElseThrow();
        assertTrue(
            store()
                .releaseClaimForMissingTarget(
                    id,
                    "unreadable",
                    first.minusSeconds(1),
                    claim.getAttempts(),
                    claim.getClaimSeq(),
                    first.plusSeconds(i)));
        assertEquals(first, store().findMetadataById(id).orElseThrow().getTargetMissingSince());
      }
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void releaseClaimForMissingTarget_releasesWithoutChargingAndStoresTheTime() {
    JobEntity claimed = newReleaseClaim();
    assertNull(claimed.getTargetMissingSince());
    Instant next = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    Instant missingSince = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);

    assertTrue(
        store()
            .releaseClaimForMissingTarget(
                claimed.getId(), "class not found", next, 2, claimed.getClaimSeq(), missingSince));

    JobEntity released = store().findById(claimed.getId()).orElseThrow();
    assertEquals(missingSince, released.getTargetMissingSince());
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(next, released.getScheduledTime());
    assertEquals("class not found", released.getLastError());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertEquals(2, released.getAttempts());
    assertEquals(claimed.getClaimSeq(), released.getClaimSeq());
    assertStaleSaveRejected(claimed);
  }

  @Test
  void releaseClaimForMissingTarget_missesAnotherClaimAndStoresNothing() {
    JobEntity claimed = newReleaseClaim();
    Instant now = Instant.now();
    UUID id = claimed.getId();
    long claimSeq = claimed.getClaimSeq();

    assertFalse(store().releaseClaimForMissingTarget(id, "stale", now, 2, claimSeq - 1, now));
    assertFalse(store().releaseClaimForMissingTarget(id, "charged", now, 1, claimSeq, now));
    assertFalse(
        store().releaseClaimForMissingTarget(UUID.randomUUID(), "missing", now, 2, claimSeq, now));

    assertReleaseUnchanged(claimed);
    assertNull(store().findById(id).orElseThrow().getTargetMissingSince());
  }

  @Test
  void missingTargetTime_isSetOnceAndSurvivesOtherWrites() {
    Instant first = store().getDatabaseTime().minusSeconds(600).truncatedTo(ChronoUnit.MILLIS);
    JobEntity job = claimAgain(releaseForMissingTarget(newReleaseClaim(), first));

    job = releaseForMissingTarget(job, first.plusSeconds(300));
    assertEquals(first, job.getTargetMissingSince(), "a later hand-back");

    job = claimAgain(job);
    assertTrue(
        store()
            .releaseClaim(
                job.getId(), "busy", Instant.now().minusSeconds(1), 2, job.getClaimSeq()));
    job = store().findById(job.getId()).orElseThrow();
    assertEquals(first, job.getTargetMissingSince(), "another release");

    job.setTargetMissingSince(null);
    store().save(job);
    job = store().findById(job.getId()).orElseThrow();
    assertEquals(first, job.getTargetMissingSince(), "a save");

    job = claimAgain(job);
    assertTrue(
        store()
            .scheduleJobRetry(
                job.getId(), "retry", Instant.now().minusSeconds(1), 3, job.getClaimSeq()));
    job = claimAgain(job);
    assertEquals(first, job.getTargetMissingSince(), "a retry");

    assertEquals(1, store().resetOrphanJobsForNode("node-2", 5, 500).reset());
    assertEquals(
        first,
        store().findById(job.getId()).orElseThrow().getTargetMissingSince(),
        "orphan recovery");
  }

  @Test
  void releaseClaimForMissingTarget_releasesIntoPausedBatch() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    Instant missingSince = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);

    JobEntity released =
        releaseForMissingTarget(store().findById(child.getId()).orElseThrow(), missingSince);

    assertEquals(JobStatus.PAUSED, released.getStatus());
    assertEquals(JobStatus.PENDING, released.getPausedFromStatus());
    assertEquals(missingSince, released.getTargetMissingSince());
  }

  @Test
  void markMissingTargetPreservesFirstTimeAndLiveJobMetadata() {
    JobEntity waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    waiting.setSignalTimeout(Instant.now().plusSeconds(60));
    JobEntity paused = persist(newPendingJob());
    assertTrue(store().transitionToPaused(paused.getId(), JobStatus.PENDING));
    Instant first = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
    for (JobEntity job :
        List.of(persist(newBatchParentJob()), newReleaseClaim(), persist(waiting), paused)) {
      UUID id = job.getId();
      JobEntity before = store().findById(id).orElseThrow();
      assertTrue(store().markMissingTarget(id, first));
      assertTrue(store().markMissingTarget(id, first.plusSeconds(60)));
      JobEntity after = store().findById(id).orElseThrow();
      assertEquals(first, after.getTargetMissingSince());
      assertEquals(before.getStatus(), after.getStatus());
      assertEquals(before.getVersion(), after.getVersion());
      assertEquals(before.getUpdatedAt(), after.getUpdatedAt());
    }
  }

  @Test
  void markMissingTargetSkipsUnknownAndTerminalJobsAndResetClearsTime() {
    Instant first = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
    UUID unknown = UUID.randomUUID();
    assertFalse(store().markMissingTarget(unknown, first));
    assertTrue(store().findById(unknown).isEmpty());
    for (JobStatus status : List.of(JobStatus.FAILED, JobStatus.SUCCEEDED, JobStatus.CANCELED)) {
      JobEntity job = newPendingJob();
      job.setStatus(status);
      UUID id = persist(job).getId();
      assertFalse(store().markMissingTarget(id, first));
      assertNull(store().findById(id).orElseThrow().getTargetMissingSince());
    }
    JobEntity claimed = newReleaseClaim();
    UUID id = claimed.getId();
    assertTrue(store().markMissingTarget(id, first));
    assertTrue(store().markJobFailedTerminal(id, "missing", 2, claimed.getClaimSeq()));
    assertFalse(store().markMissingTarget(id, first.plusSeconds(1)));
    assertTrue(store().resetFailedToPending(id));
    assertNull(store().findById(id).orElseThrow().getTargetMissingSince());
  }

  @Test
  void clearMissingTarget_clearsOnlyTheRunningClaimAndNothingElse() {
    Instant missingSince = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
    JobEntity pending = releaseForMissingTarget(newReleaseClaim(), missingSince);
    assertFalse(store().clearMissingTarget(pending.getId(), pending.getClaimSeq()));
    JobEntity claimed = claimAgain(pending);
    assertFalse(store().clearMissingTarget(claimed.getId(), claimed.getClaimSeq() - 1));
    assertEquals(
        missingSince, store().findById(claimed.getId()).orElseThrow().getTargetMissingSince());

    assertTrue(store().clearMissingTarget(claimed.getId(), claimed.getClaimSeq()));

    JobEntity cleared = store().findById(claimed.getId()).orElseThrow();
    assertNull(cleared.getTargetMissingSince());
    assertReleaseUnchanged(claimed);
    assertEquals(claimed.getUpdatedAt(), cleared.getUpdatedAt());
    assertFalse(store().clearMissingTarget(UUID.randomUUID(), 1L));
  }

  @Test
  void resetFailedToPending_forgetsTheMissingTargetTime() {
    assertManualRetryForgetsMissingTarget(false);
  }

  @Test
  void bulkResetFailedToPending_forgetsTheMissingTargetTime() {
    assertManualRetryForgetsMissingTarget(true);
  }

  private void assertManualRetryForgetsMissingTarget(boolean bulk) {
    Instant missingSince = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
    JobEntity claimed = claimAgain(releaseForMissingTarget(newReleaseClaim(), missingSince));
    assertTrue(
        store()
            .markJobFailedTerminal(claimed.getId(), "class not found", 2, claimed.getClaimSeq()));

    if (bulk) assertEquals(1, store().resetFailedToPending(JobFilter.builder().build(), 100));
    else assertTrue(store().resetFailedToPending(claimed.getId()));

    JobEntity retried = store().findById(claimed.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, retried.getStatus());
    assertNull(retried.getTargetMissingSince());
  }

  @Test
  void incrementRetryAttempt_matchingExpectedCountCharges() {
    JobEntity claimed = newReleaseClaim();
    int count = claimed.getAttempts();
    assertEquals(
        count + 1, store().incrementRetryAttempt(claimed.getId(), claimed.getClaimSeq(), count));
    assertEquals(count + 1, store().findById(claimed.getId()).orElseThrow().getAttempts());
  }

  @Test
  void incrementRetryAttempt_mismatchedExpectedCountMissesWithoutWrites() {
    JobEntity claimed = newReleaseClaim();
    assertEquals(
        -1,
        store()
            .incrementRetryAttempt(
                claimed.getId(), claimed.getClaimSeq(), claimed.getAttempts() + 1));
    JobEntity after = store().findById(claimed.getId()).orElseThrow();
    assertEquals(claimed.getAttempts(), after.getAttempts());
    assertEquals(claimed.getStatus(), after.getStatus());
    assertEquals(claimed.getVersion(), after.getVersion());
  }

  @Test
  void incrementRetryAttempt_secondChargeFromSameReadMisses() {
    JobEntity claimed = newReleaseClaim();
    int count = claimed.getAttempts();
    assertEquals(
        count + 1, store().incrementRetryAttempt(claimed.getId(), claimed.getClaimSeq(), count));
    JobEntity charged = store().findById(claimed.getId()).orElseThrow();
    assertEquals(-1, store().incrementRetryAttempt(claimed.getId(), claimed.getClaimSeq(), count));
    JobEntity after = store().findById(claimed.getId()).orElseThrow();
    assertEquals(count + 1, after.getAttempts());
    assertEquals(charged.getVersion(), after.getVersion());
  }

  private JobEntity newReleaseClaim() {
    JobEntity job = newPendingJob();
    job.setAttempts(2);
    job = persist(job);
    assertTrue(store().tryPickUpJob(job.getId(), "node-1"));
    return store().findById(job.getId()).orElseThrow();
  }

  private void assertReleaseUnchanged(JobEntity before) {
    JobEntity after = store().findById(before.getId()).orElseThrow();
    assertEquals(before.getVersion(), after.getVersion());
    assertEquals(before.getStatus(), after.getStatus());
    assertEquals(before.getAttempts(), after.getAttempts());
    assertEquals(before.getScheduledTime(), after.getScheduledTime());
    assertEquals(before.getLastError(), after.getLastError());
    assertEquals(before.getPickedBy(), after.getPickedBy());
    assertEquals(before.getPickedAt(), after.getPickedAt());
    assertEquals(before.getClaimSeq(), after.getClaimSeq());
    assertEquals(before.getPausedFromStatus(), after.getPausedFromStatus());
  }

  @Test
  void scheduleJobRetry_releasesClaimIntoPausedBatchUntilResume() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child.setAttempts(2);
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    long claimSeq = store().findById(child.getId()).orElseThrow().getClaimSeq();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));

    assertFalse(store().scheduleJobRetry(child.getId(), "stale", Instant.now(), 99, claimSeq - 1));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(child.getId()));
    Instant retryTime = Instant.now().minusSeconds(1);
    assertTrue(
        store().scheduleJobRetry(child.getId(), "parent check failed", retryTime, 2, claimSeq));

    JobEntity released = store().findById(child.getId()).orElseThrow();
    assertEquals(JobStatus.PAUSED, released.getStatus());
    assertEquals(JobStatus.PENDING, released.getPausedFromStatus());
    assertEquals(2, released.getAttempts());
    assertEquals(claimSeq, released.getClaimSeq().longValue());
    assertNull(released.getPickedBy());
    assertNull(released.getPickedAt());
    assertFalse(store().tryPickUpJob(child.getId(), "node-2"));
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().resumeBatchChildren(parent.getId()));
    assertTrue(store().tryPickUpJob(child.getId(), "node-2"));
  }

  @Test
  void scheduleJobRetry_rejectsFailedTerminalRows() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().compareAndSwapStatus(saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, "boom");

    boolean retried =
        store()
            .scheduleJobRetry(
                saved.getId(), "already terminal", Instant.now().plusSeconds(300), 1, null);

    assertFalse(retried, "FAILED terminal jobs should not be rescheduled through retry");
    assertEquals(JobStatus.FAILED, store().getJobStatus(saved.getId()));
  }

  @Test
  void resetFailedToPending_transitionsAndResetsMetadata() {
    // Schedule the job an hour out so the ~now assertion below proves the reset actually
    // rewrote scheduled_time; with a ~now starting value the assertion would be vacuous.
    var pending = newPendingJob();
    pending.setScheduledTime(Instant.now().plusSeconds(3600));
    var saved = persist(pending);
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    // Accumulate retry metadata so the reset has something to actually clear; otherwise
    // asserting attempts==0 is vacuous (the row started at 0).
    store().incrementRetryAttempt(saved.getId(), null, null);
    store().compareAndSwapStatus(saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, "error");

    boolean reset = store().resetFailedToPending(saved.getId());
    Instant afterReset = Instant.now();

    assertTrue(reset, "resetFailedToPending should succeed for a FAILED job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus(), "status must flip FAILED -> PENDING");
    assertEquals(0, reloaded.getAttempts(), "retry attempts must reset to 0");
    assertNull(reloaded.getLastError(), "last error must be cleared");
    // 5 s of slack covers DB-server-clock vs JVM-clock skew (SQL stores write NOW()/
    // statement_timestamp() while this test reads Instant.now()) without letting a deliberate
    // future reschedule pass for "immediately eligible".
    assertFalse(
        reloaded.getScheduledTime().isAfter(afterReset.plusSeconds(5)),
        "job must be rescheduled to ~now (immediately eligible), not left in the future");
  }

  @Test
  void incrementRetryAttempt_unknownJob_returnsMinusOne() {
    assertEquals(-1, store().incrementRetryAttempt(new UUID(0L, Long.MAX_VALUE), null, null));
  }

  @Test
  void scheduleJobRetry_rejectsNonRetryableOrMissingRows() {
    var pending = persist(newPendingJob());
    Instant retryTime = Instant.now().plusSeconds(300);

    assertFalse(
        store().scheduleJobRetry(pending.getId(), "not running", retryTime, 1, null),
        "PENDING jobs should not be rescheduled through retry");
    assertFalse(
        store().scheduleJobRetry(new UUID(0L, Long.MAX_VALUE), "missing", retryTime, 1, null),
        "missing jobs should not be rescheduled through retry");
  }

  @Test
  void resetFailedToPending_rejectsNonFailedOrMissingRows() {
    var pending = persist(newPendingJob());

    assertFalse(
        store().resetFailedToPending(pending.getId()),
        "resetFailedToPending should only reset FAILED jobs");
    assertFalse(store().resetFailedToPending(new UUID(0L, Long.MAX_VALUE)));
  }

  @Test
  void resetFailedToPending_bulkHonorsFilterAndLimit() {
    JobEntity first = failedJob("bulk-recover");
    JobEntity second = failedJob("bulk-recover");
    JobEntity other = failedJob("leave-failed");

    int reset = store().resetFailedToPending(JobFilter.builder().tags("bulk-recover").build(), 1);

    assertEquals(1, reset, "the explicit bulk limit must bound the atomic reset");
    List<JobEntity> matching =
        List.of(
            store().findById(first.getId()).orElseThrow(),
            store().findById(second.getId()).orElseThrow());
    assertEquals(
        1,
        matching.stream().filter(job -> job.getStatus() == JobStatus.PENDING).count(),
        "exactly one matching FAILED job should become PENDING");
    assertEquals(
        1,
        matching.stream().filter(job -> job.getStatus() == JobStatus.FAILED).count(),
        "the other matching job must remain FAILED for a later bounded call");

    JobEntity retried =
        matching.stream()
            .filter(job -> job.getStatus() == JobStatus.PENDING)
            .findFirst()
            .orElseThrow();
    assertEquals(0, retried.getAttempts(), "bulk retry must reset the attempt counter");
    assertNull(retried.getLastError(), "bulk retry must clear the terminal error");
    assertEquals(
        JobStatus.FAILED,
        store().getJobStatus(other.getId()),
        "jobs outside the filter must not be changed");
  }

  @Test
  void resetFailedToPending_bulkIntersectsExplicitStatusesWithFailed() {
    JobEntity failed = failedJob("status-filter");

    int reset =
        store().resetFailedToPending(JobFilter.builder().statuses(JobStatus.PENDING).build(), 10);

    assertEquals(0, reset);
    assertEquals(JobStatus.FAILED, store().getJobStatus(failed.getId()));
  }

  @Test
  void resetFailedToPending_bulkRollsBackWholeSelectionOnBusinessKeyConflict() {
    String tag = "bulk-retry-rollback";
    String businessKey = "bulk-retry-conflict-" + UUID.randomUUID();
    JobEntity safe = failedJob(tag);

    JobEntity conflicted = newPendingJob(tag);
    conflicted.setBusinessKey(businessKey);
    JobEntity savedConflict = persist(conflicted);
    assertTrue(
        store()
            .compareAndSwapStatus(
                savedConflict.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    assertTrue(
        store()
            .compareAndSwapStatus(
                savedConflict.getId(), JobStatus.RUNNING, JobStatus.FAILED, "failed owner"));

    JobEntity activeOwner = newPendingJob();
    activeOwner.setBusinessKey(businessKey);
    JobEntity savedOwner = persist(activeOwner);

    assertThrows(
        RatchetTransientStoreException.class,
        () -> store().resetFailedToPending(JobFilter.builder().tags(tag).build(), 10),
        "a business-key conflict is recoverable and must surface as the documented transient type");

    assertEquals(
        JobStatus.FAILED,
        store().getJobStatus(safe.getId()),
        "an unrelated selected job must roll back with the conflicting job");
    assertEquals(JobStatus.FAILED, store().getJobStatus(savedConflict.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(savedOwner.getId()));
  }

  @Test
  void resetFailedToPending_bulkRejectsUnboundedLimits() {
    JobFilter allJobs = JobFilter.builder().build();

    assertThrows(NullPointerException.class, () -> store().resetFailedToPending(null, 1));
    assertThrows(IllegalArgumentException.class, () -> store().resetFailedToPending(allJobs, 0));
    assertThrows(IllegalArgumentException.class, () -> store().resetFailedToPending(allJobs, 1001));
  }

  @Test
  void retryOpenBatchChildDecrementsFailures() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    JobEntity child =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    batchStore().incrementFailedAtomic(parent.getId(), 0L);

    assertTrue(store().resetFailedToPending(child.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(child.getId()));
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertFalse(store().resetFailedToPending(child.getId()));
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void retriesOfPausedBatchChildrenStayPausedUntilResume() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    JobEntity single =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    JobEntity bulk =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    batchStore().incrementFailedAtomic(parent.getId(), 0L);
    batchStore().incrementFailedAtomic(parent.getId(), 0L);
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));

    assertTrue(store().resetFailedToPending(single.getId()));
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertEquals(
        1,
        store().resetFailedToPending(JobFilter.builder().parentJobId(parent.getId()).build(), 100));
    for (JobEntity child : List.of(single, bulk)) {
      JobEntity reset = store().findById(child.getId()).orElseThrow();
      assertEquals(JobStatus.PAUSED, reset.getStatus());
      assertEquals(JobStatus.PENDING, reset.getPausedFromStatus());
    }
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(2, batchStore().resumeBatchChildren(parent.getId()));
    for (JobEntity child : List.of(single, bulk)) {
      assertEquals(JobStatus.PENDING, store().getJobStatus(child.getId()));
    }
  }

  @Test
  void retryChildOfCancelledOpenBatchChangesNothing() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    JobEntity child =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    batchStore().incrementFailedAtomic(parent.getId(), 0L);
    assertTrue(store().cancelJob(parent.getId()));

    assertFalse(store().resetFailedToPending(child.getId()));
    assertEquals(
        0,
        store().resetFailedToPending(JobFilter.builder().parentJobId(parent.getId()).build(), 100));
    assertEquals(JobStatus.FAILED, store().getJobStatus(child.getId()));
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertEquals(
        Boolean.FALSE,
        batchStore().findBatchById(parent.getId()).orElseThrow().getCompletionProcessed());
  }

  @Test
  void retryClosedBatchChildChangesNothing() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    JobEntity child =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    batchStore().incrementFailedAtomic(parent.getId(), 0L);
    assertTrue(batchStore().markBatchCompleteIfReady(parent.getId()));

    assertFalse(store().resetFailedToPending(child.getId()));
    assertEquals(JobStatus.FAILED, store().getJobStatus(child.getId()));
    BatchEntity batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(1, batch.getFailedItems());
    assertEquals(Boolean.TRUE, batch.getCompletionProcessed());
  }

  @Test
  void retryBatchParentChangesNothing() {
    batchStore();
    JobEntity parent = failedBatchJob(null, JobExecutionType.BATCH_PARENT, JobPriority.NORMAL);
    persistBatch(parent.getId(), 1);

    assertFalse(store().resetFailedToPending(parent.getId()));
    assertEquals(JobStatus.FAILED, store().getJobStatus(parent.getId()));
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void retryChildFailureCounterIsFlooredAtZero() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    JobEntity child =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);

    assertTrue(store().resetFailedToPending(child.getId()));
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void bulkRetryLimitCountsOnlyEligibleRowsAndGroupsChildDecrement() {
    batchStore();
    JobEntity failedParent = failedBatchJob(null, JobExecutionType.BATCH_PARENT, JobPriority.HIGH);
    JobEntity closedParent = persist(newBatchParentJob());
    persistBatch(closedParent.getId(), 1);
    JobEntity closedChild =
        failedBatchJob(closedParent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.HIGH);
    batchStore().incrementFailedAtomic(closedParent.getId(), 0L);
    assertTrue(batchStore().markBatchCompleteIfReady(closedParent.getId()));
    JobEntity openParent = persist(newBatchParentJob());
    persistBatch(openParent.getId(), 3);
    JobEntity first =
        failedBatchJob(openParent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    JobEntity second =
        failedBatchJob(openParent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    batchStore().incrementFailedAtomic(openParent.getId(), 0L);
    batchStore().incrementFailedAtomic(openParent.getId(), 0L);

    JobFilter filter =
        JobFilter.builder()
            .tags("batch-retry")
            .sortField(JobQuerySortField.PRIORITY)
            .sortAscending(false)
            .build();
    assertEquals(2, store().resetFailedToPending(filter, 2));
    assertEquals(JobStatus.FAILED, store().getJobStatus(failedParent.getId()));
    assertEquals(JobStatus.FAILED, store().getJobStatus(closedChild.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(first.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(second.getId()));
    assertEquals(0, batchStore().findBatchById(openParent.getId()).orElseThrow().getFailedItems());
    assertEquals(
        1, batchStore().findBatchById(closedParent.getId()).orElseThrow().getFailedItems());
  }

  private JobEntity failedBatchJob(UUID parentId, JobExecutionType type, JobPriority priority) {
    JobEntity job = type == JobExecutionType.BATCH_PARENT ? newBatchParentJob() : newPendingJob();
    job.setJobType(type);
    job.setDependsOn(parentId);
    job.setPriority(priority);
    job.setTags(List.of("batch-retry"));
    job.setStatus(JobStatus.FAILED);
    job.setLastError("batch retry fixture");
    return persist(job);
  }

  private JobEntity failedJob(String tag) {
    JobEntity saved = persist(newPendingJob(tag));
    assertTrue(
        store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    assertEquals(1, store().incrementRetryAttempt(saved.getId(), null, null));
    assertTrue(
        store()
            .compareAndSwapStatus(
                saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, "bulk retry fixture"));
    return saved;
  }

  @Test
  void staleClaimCannotMutateRetryOrTerminalState() {
    var saved = persist(newPendingJob());
    var first = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    var current = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals(-1, store().incrementRetryAttempt(saved.getId(), first.claimSeq(), null));
    assertFalse(
        store().scheduleJobRetry(saved.getId(), "stale", Instant.now(), 99, first.claimSeq()));
    assertFalse(store().markJobFailedTerminal(saved.getId(), "stale", 99, first.claimSeq()));
    var untouched = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, untouched.getStatus());
    assertEquals(0, untouched.getAttempts());
    assertNull(untouched.getLastError());
    assertEquals(current.claimSeq(), untouched.getClaimSeq().longValue());
    assertEquals(1, store().incrementRetryAttempt(saved.getId(), current.claimSeq(), null));
    assertTrue(
        store().scheduleJobRetry(saved.getId(), "current", Instant.now(), 1, current.claimSeq()));
  }

  @Test
  void manualDlqRetryStartsWithFreshCrashBudget() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    assertEquals(1, store().resetOrphanJobsForNode("dead", 1, 500).reset());
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    long seq = store().findById(job.getId()).orElseThrow().getClaimSeq();
    assertTrue(store().markJobFailedTerminal(job.getId(), "crash limit", 0, seq));
    assertTrue(store().resetFailedToPending(job.getId()));
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    var recovery = store().resetOrphanJobsBefore(Instant.now().plusSeconds(1), 0, 500);
    var recoveryExhausted = recovery.exhausted();
    assertEquals(0, recoveryExhausted.get(0).crashCount());
  }

  @Test
  void bulkManualDlqRetryStartsWithFreshCrashBudget() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    assertEquals(1, store().resetOrphanJobsForNode("dead", 1, 500).reset());
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    long seq = store().findById(job.getId()).orElseThrow().getClaimSeq();
    assertTrue(store().markJobFailedTerminal(job.getId(), "crash limit", 0, seq));
    assertEquals(1, store().resetFailedToPending(JobFilter.builder().build(), 100));
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    var recovery = store().resetOrphanJobsBefore(Instant.now().plusSeconds(1), 0, 500);
    var recoveryExhausted = recovery.exhausted();
    assertEquals(0, recoveryExhausted.get(0).crashCount());
  }

  @Test
  void resetAfterTerminalFailure_keepsClaimSeqAboveStaleOwner() {
    assertResetKeepsClaimSequence(false, false, false);
  }

  @Test
  void resetAfterSavedTerminalFailure_keepsClaimSeqAboveStaleOwner() {
    assertResetKeepsClaimSequence(true, false, false);
  }

  @Test
  void bulkResetAfterTerminalFailure_keepsClaimSeqAboveStaleOwner() {
    assertResetKeepsClaimSequence(false, true, false);
  }

  @Test
  void bulkResetAfterSavedTerminalFailure_keepsClaimSeqAboveStaleOwner() {
    assertResetKeepsClaimSequence(true, true, false);
  }

  @Test
  void resetAfterTerminalFailureCas_keepsClaimSeqAboveStaleOwner() {
    assertResetKeepsClaimSequence(false, false, true);
  }

  @Test
  void incrementRetryAttemptRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-a"));
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    assertEquals(1, store().incrementRetryAttempt(job.getId(), stale.getClaimSeq(), null));
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(job.getId()).orElseThrow();
    assertEquals(1, after.getAttempts());
    assertEquals(JobStatus.RUNNING, after.getStatus());
    assertEquals("node-a", after.getPickedBy());
  }

  @Test
  void scheduleJobRetryRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-a"));
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    Instant retryTime = Instant.now().plusSeconds(300);
    assertTrue(
        store()
            .scheduleJobRetry(job.getId(), "transient error", retryTime, 1, stale.getClaimSeq()));
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, after.getStatus());
    assertEquals(1, after.getAttempts());
    assertNull(after.getPickedBy());
    assertEquals("transient error", after.getLastError());
  }

  @Test
  void retryIntoPausedBatchRejectsStaleSave() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child.setAttempts(2);
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    JobEntity stale = store().findById(child.getId()).orElseThrow();
    long claimSeq = stale.getClaimSeq();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));
    assertTrue(
        store()
            .scheduleJobRetry(
                child.getId(), "parent paused", Instant.now().minusSeconds(1), 1, claimSeq));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.PAUSED, store().getJobStatus(child.getId()));
  }

  @Test
  void releaseClaimRejectsStaleSave() {
    JobEntity stale = newReleaseClaim();
    Instant releaseTime = Instant.now().plusSeconds(300).truncatedTo(ChronoUnit.MILLIS);
    assertTrue(
        store().releaseClaim(stale.getId(), "released", releaseTime, 2, stale.getClaimSeq()));
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(stale.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, after.getStatus());
    assertEquals(releaseTime, after.getScheduledTime());
    assertEquals(2, after.getAttempts());
    assertNull(after.getPickedBy());
    assertEquals("released", after.getLastError());
  }

  @Test
  void releaseIntoPausedBatchRejectsStaleSave() {
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child.setAttempts(2);
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    JobEntity stale = store().findById(child.getId()).orElseThrow();
    long claimSeq = stale.getClaimSeq();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));
    assertTrue(
        store()
            .releaseClaim(
                child.getId(), "parent paused", Instant.now().minusSeconds(1), 2, claimSeq));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.PAUSED, store().getJobStatus(child.getId()));
  }

  @Test
  void retryIntoPausedBatchIncrementsTheVersionForThePause() {
    // The reset and the pause of the retried child run in one transaction, so no stale save can
    // tell the pause's increment apart from the reset's. The stored version can: a child reset into
    // a paused batch ends one version past a child reset while its batch runs.
    batchStore();
    JobEntity parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);
    JobEntity running =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    JobEntity single =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    JobEntity bulk =
        failedBatchJob(parent.getId(), JobExecutionType.BATCH_CHILD, JobPriority.NORMAL);
    Integer failedVersion = store().findById(running.getId()).orElseThrow().getVersion();
    for (JobEntity child : List.of(single, bulk)) {
      assertEquals(failedVersion, store().findById(child.getId()).orElseThrow().getVersion());
    }

    assertTrue(store().resetFailedToPending(running.getId()));
    int runningReset = store().findById(running.getId()).orElseThrow().getVersion();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertTrue(store().resetFailedToPending(single.getId()));
    assertEquals(
        1,
        store().resetFailedToPending(JobFilter.builder().parentJobId(parent.getId()).build(), 100));

    for (JobEntity child : List.of(single, bulk)) {
      JobEntity reset = store().findById(child.getId()).orElseThrow();
      assertEquals(JobStatus.PAUSED, reset.getStatus());
      assertEquals(runningReset + 1, reset.getVersion().intValue());
    }
  }

  @Test
  void resetFailedToPendingRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    assertTrue(
        store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    assertTrue(
        store().compareAndSwapStatus(job.getId(), JobStatus.RUNNING, JobStatus.FAILED, "boom"));
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    assertTrue(store().resetFailedToPending(job.getId()));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.PENDING, store().getJobStatus(job.getId()));
  }

  private void assertResetKeepsClaimSequence(boolean viaSave, boolean bulk, boolean viaCas) {
    var saved = persist(newPendingJob());
    var first = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals(saved.getId(), first.id());
    long staleClaimSeq = first.claimSeq();
    String error = "terminal failure " + "x".repeat(40_000);
    if (viaSave) {
      var failed = store().findById(saved.getId()).orElseThrow();
      failed.setStatus(JobStatus.FAILED);
      failed.setLastError(error);
      store().save(failed);
    } else if (viaCas) {
      assertTrue(
          store().compareAndSwapStatus(saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, error));
    } else {
      assertTrue(store().markJobFailedTerminal(saved.getId(), error, 1, staleClaimSeq));
    }
    var failed = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.FAILED, failed.getStatus());
    assertEquals(error, failed.getLastError());
    if (bulk) {
      assertEquals(1, store().resetFailedToPending(JobFilter.builder().build(), 10));
    } else {
      assertTrue(store().resetFailedToPending(saved.getId()));
    }
    var current = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals(saved.getId(), current.id());
    assertTrue(current.claimSeq() > staleClaimSeq, "Reset must preserve the owner fence");
    assertFalse(store().markJobFailedTerminal(saved.getId(), "stale owner", 99, staleClaimSeq));
    var untouched = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, untouched.getStatus());
    assertEquals(current.claimSeq(), untouched.getClaimSeq().longValue());
    assertNull(untouched.getLastError());
  }
}
