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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobRetryStore.RetryDisposition;

/** Contract for exact execution auditing in the bundled SQL stores. */
public abstract class AbstractSqlClaimExecutionAuditContract extends AbstractJobAuditStoreContract {
  @Test
  void continuationReleaseRejectsAnExhaustedOrphanWithTheSameLiveClaim() {
    var claim = claim("exhausted-continuation-owner");
    var now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var executionId = startExecution(claim, now.minusSeconds(5));

    var recovery = store().resetOrphanJobsBefore(now.plusSeconds(30), 0, 1);
    assertEquals(1, recovery.exhausted().size());
    assertEquals(claim.getId(), recovery.exhausted().get(0).jobId());
    assertEquals(ExecutionStatus.FAILED, execution(claim.getId(), executionId).getStatus());
    var before = store().currentClaim(claim.getId());
    assertTrue(before.isPresent());
    assertEquals(claim.getClaimSeq(), before.orElseThrow().claimSeq());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(claim.getId()));

    var success = new SucceededExecution(executionId, claim.getId(), now, 5_000L);
    assertEquals(
        Optional.of(false),
        claimExecutionAuditStore()
            .releaseClaimWithSucceededExecution(
                success, now, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(claim.getId()));
    assertEquals(before, store().currentClaim(claim.getId()));
    assertEquals(ExecutionStatus.FAILED, execution(claim.getId(), executionId).getStatus());
  }

  @Test
  void missingContinuationAuditRejectsTrackedReleaseAndStillAllowsPlainRelease() {
    var claim = claim("untracked-continuation-owner");
    var now = Instant.now();
    var success = new SucceededExecution(UUID.randomUUID(), claim.getId(), now, 0);
    assertEquals(
        Optional.of(false),
        claimExecutionAuditStore()
            .releaseClaimWithSucceededExecution(
                success, now, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(claim.getId()));
    assertTrue(
        store().releaseClaim(claim.getId(), null, now, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(claim.getId()));
    assertEquals(0, auditStore().countExecutionAttempts(claim.getId()));
  }

  @Test
  void continuationReleaseClosesAuditOnlyWhenTheAttemptFenceMatches() {
    var claim = claim("continuation-attempt-owner");
    var now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var executionId = startExecution(claim, now.minusSeconds(5));
    var success = new SucceededExecution(executionId, claim.getId(), now, 5_000L);
    var audit = claimExecutionAuditStore();

    assertEquals(
        Optional.of(false),
        audit.releaseClaimWithSucceededExecution(
            success, now, claim.getAttempts() + 1, claim.getClaimSeq()));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(claim.getId()));
    assertEquals(ExecutionStatus.RUNNING, execution(claim.getId(), executionId).getStatus());

    assertEquals(
        Optional.of(true),
        audit.releaseClaimWithSucceededExecution(
            success, now, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(claim.getId()));
    assertEquals(ExecutionStatus.SUCCEEDED, execution(claim.getId(), executionId).getStatus());
  }

  @Test
  void succeededClaimsProvideDurableSupersessionProof() {
    assertTerminalClaimProof(JobStatus.SUCCEEDED);
  }

  @Test
  void failedClaimsProvideDurableSupersessionProof() {
    assertTerminalClaimProof(JobStatus.FAILED);
  }

  @Test
  void canceledClaimsProvideDurableSupersessionProof() {
    assertTerminalClaimProof(JobStatus.CANCELED);
  }

  private void assertTerminalClaimProof(JobStatus status) {
    String owner = "terminal-owner";
    Instant start = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.SECONDS);
    var old = claim(owner);
    startExecution(old, start);
    assertTrue(
        store().releaseClaim(old.getId(), null, start, old.getAttempts(), old.getClaimSeq()));
    assertTrue(store().tryPickUpJob(old.getId(), owner));
    var current = store().findById(old.getId()).orElseThrow();
    switch (status) {
      case SUCCEEDED ->
          assertTrue(
              store().markJobSucceededMinimal(old.getId(), start, start.plusSeconds(1), 1000L, 0L));
      case FAILED ->
          assertTrue(
              store()
                  .markJobFailedTerminal(
                      old.getId(), "failed", current.getAttempts(), current.getClaimSeq()));
      case CANCELED -> assertTrue(store().cancelJob(old.getId()));
      default -> throw new AssertionError(status);
    }

    assertTrue(store().currentClaim(old.getId()).isEmpty());
    assertTrue(claimExecutionAuditStore().hasClaimAfter(old.getId(), old.getClaimSeq()));
    assertFalse(claimExecutionAuditStore().hasClaimAfter(old.getId(), current.getClaimSeq()));
    assertFalse(claimExecutionAuditStore().hasClaimAfter(UUID.randomUUID(), old.getClaimSeq()));
    assertEquals(1, auditStore().countExecutionAttempts(old.getId()));
    var terminal = store().findById(old.getId()).orElseThrow();
    assertEquals(
        1,
        archiveStore().archiveAndDeleteJobsBatch(List.of(terminal.getId()), "retention", "test"));
    assertEquals(0, auditStore().countExecutionAttempts(old.getId()));
    assertFalse(claimExecutionAuditStore().hasClaimAfter(old.getId(), old.getClaimSeq()));
  }

  private enum QueuedCancel {
    DIRECT,
    TAG,
    BATCH
  }

  @Test
  void directQueuedCancellationPreservesClaimProof() {
    assertQueuedCancellationClaimProof(QueuedCancel.DIRECT);
  }

  @Test
  void cancelByTagPreservesQueuedClaimProof() {
    assertQueuedCancellationClaimProof(QueuedCancel.TAG);
  }

  @Test
  void cancelBatchChildrenPreservesQueuedClaimProof() {
    assertQueuedCancellationClaimProof(QueuedCancel.BATCH);
  }

  private void assertQueuedCancellationClaimProof(QueuedCancel cancellation) {
    String owner = "released-owner";
    Instant start = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.SECONDS);
    var pending = newPendingJob();
    UUID parentId = null;
    if (cancellation == QueuedCancel.TAG) {
      pending.setTags(List.of("audit-proof-tag"));
    } else if (cancellation == QueuedCancel.BATCH) {
      parentId = persist(newBatchParentJob()).getId();
      persistBatch(parentId, 1);
      pending.setJobType(JobExecutionType.BATCH_CHILD);
      pending.setDependsOn(parentId);
    }
    var jobId = persist(pending).getId();
    assertTrue(store().tryPickUpJob(jobId, owner));
    var old = store().findById(jobId).orElseThrow();
    startExecution(old, start);
    assertTrue(store().releaseClaim(jobId, null, start, old.getAttempts(), old.getClaimSeq()));
    assertTrue(store().tryPickUpJob(jobId, owner));
    var current = store().findById(jobId).orElseThrow();
    assertTrue(
        store().releaseClaim(jobId, null, start, current.getAttempts(), current.getClaimSeq()));
    switch (cancellation) {
      case DIRECT -> assertTrue(store().cancelJob(jobId));
      case TAG -> assertEquals(1, store().cancelJobsByTag("audit-proof-tag"));
      case BATCH -> assertEquals(1, batchStore().cancelBatchChildren(parentId));
    }

    assertTrue(store().currentClaim(jobId).isEmpty());
    assertFalse(store().wasCanceledUnderClaim(jobId, current.getClaimSeq()));
    assertTrue(claimExecutionAuditStore().hasClaimAfter(jobId, old.getClaimSeq()));
    assertFalse(claimExecutionAuditStore().hasClaimAfter(jobId, current.getClaimSeq()));
    assertEquals(1, auditStore().countExecutionAttempts(jobId));
  }

  @Test
  void timeoutRetryClosesAnExistingAudit() {
    assertTimeoutRetryAudit(true);
  }

  @Test
  void timeoutRetryDoesNotInsertAnUnstartedExecution() {
    assertTimeoutRetryAudit(false);
  }

  private void assertTimeoutRetryAudit(boolean started) {
    var job = claim("timeout-owner");
    var time = Instant.now().minusSeconds(5).truncatedTo(ChronoUnit.SECONDS);
    var id = started ? startExecution(job, time) : UUID.randomUUID();
    var failure =
        new FailedExecution(
            id,
            job.getId(),
            1,
            job.getPickedBy(),
            time,
            time.plusSeconds(2),
            "timeout",
            "expired",
            true);
    assertEquals(
        RetryDisposition.SCHEDULED,
        store()
            .retryClaim(
                new ClaimRetry(
                    job.getId(),
                    job.getClaimSeq(),
                    0,
                    false,
                    "timeout",
                    time.plusSeconds(5),
                    failure))
            .disposition());
    if (started) {
      var saved = execution(job.getId(), id);
      assertEquals(ExecutionStatus.FAILED, saved.getStatus());
      assertEquals("timeout", saved.getErrorClass());
      assertEquals(2_000L, saved.getDurationMs());
    } else {
      assertFalse(
          claimExecutionAuditStore()
              .beginClaimExecution(id, job.getId(), job.getClaimSeq(), job.getPickedBy(), 1, time));
      assertEquals(0, auditStore().countExecutionAttempts(job.getId()));
    }
  }

  private enum Cancellation {
    DIRECT,
    RUNNING,
    COMPARE_AND_SWAP,
    PLAN,
    SAVE
  }

  @Test
  void directCancellationMarksOnlyTheCurrentClaim() {
    assertCurrentClaimCancellation(Cancellation.DIRECT);
  }

  @Test
  void runningCancellationMarksOnlyTheCurrentClaim() {
    assertCurrentClaimCancellation(Cancellation.RUNNING);
  }

  @Test
  void conditionalCancellationMarksOnlyTheCurrentClaim() {
    assertCurrentClaimCancellation(Cancellation.COMPARE_AND_SWAP);
  }

  @Test
  void completionPlanCancellationMarksOnlyTheCurrentClaim() {
    assertCurrentClaimCancellation(Cancellation.PLAN);
  }

  @Test
  void wholeRowCancellationMarksOnlyTheCurrentClaim() {
    assertCurrentClaimCancellation(Cancellation.SAVE);
  }

  private void assertCurrentClaimCancellation(Cancellation cancellation) {
    String owner = "current-claim";
    Instant start = Instant.now().minusSeconds(300).truncatedTo(ChronoUnit.SECONDS);
    var oldClaim = claim(owner);
    var priorId = startExecution(oldClaim, start);
    assertTrue(
        store()
            .releaseClaim(
                oldClaim.getId(), null, start, oldClaim.getAttempts(), oldClaim.getClaimSeq()));
    assertTrue(store().tryPickUpJob(oldClaim.getId(), owner));
    var current = store().findById(oldClaim.getId()).orElseThrow();
    var execution = startExecution(current, start.plusSeconds(1));
    var audit = claimExecutionAuditStore();
    assertFalse(
        audit.beginClaimExecution(
            priorId, current.getId(), oldClaim.getClaimSeq(), owner, 1, start));
    assertFalse(
        audit.beginClaimExecution(
            UUID.randomUUID(), current.getId(), current.getClaimSeq(), owner, 3, start));
    assertFalse(
        audit.finishCanceledExecution(execution, current.getId(), current.getClaimSeq(), start));
    assertFalse(
        store().compareAndSwapStatus(current.getId(), JobStatus.WAITING, JobStatus.CANCELED, null));
    assertFalse(
        audit.finishCanceledExecution(execution, current.getId(), current.getClaimSeq(), start));

    switch (cancellation) {
      case DIRECT -> assertTrue(store().cancelJob(current.getId()));
      case RUNNING -> assertTrue(store().cancelRunningJob(current.getId(), null));
      case COMPARE_AND_SWAP ->
          assertTrue(
              store()
                  .compareAndSwapStatus(
                      current.getId(), JobStatus.RUNNING, JobStatus.CANCELED, null));
      case PLAN -> {
        var plan =
            AbstractJobTerminalStoreContract.completionPlan(
                current, JobStatus.RUNNING, JobStatus.CANCELED, null, List.of(), List.of());
        assertTrue(store().commitCompletion(plan).committed());
      }
      case SAVE -> {
        current.setStatus(JobStatus.CANCELED);
        store().save(current);
      }
    }

    var staleUpdate = execution(current.getId(), execution);
    staleUpdate.setNodeId("different-owner");
    staleUpdate.markFailed("Discarded", "Ignored stale audit update", start.plusSeconds(20));
    assertEquals(ExecutionStatus.RUNNING, auditStore().saveExecution(staleUpdate).getStatus());
    assertFalse(
        audit.finishCanceledExecution(priorId, current.getId(), oldClaim.getClaimSeq(), start));
    assertFalse(
        audit.finishCanceledExecution(execution, current.getId(), oldClaim.getClaimSeq(), start));
    assertTrue(
        audit.finishCanceledExecution(execution, current.getId(), current.getClaimSeq(), start));
    assertTrue(
        audit.finishCanceledExecution(
            execution, current.getId(), current.getClaimSeq(), start.plusSeconds(100)));
    var finished = auditStore().saveExecution(staleUpdate);
    assertEquals(ExecutionStatus.CANCELED, finished.getStatus());
    assertEquals(owner, finished.getNodeId());
    assertEquals(start, finished.getEndedAt());
    assertEquals(0L, finished.getDurationMs());
    assertEquals(ExecutionStatus.RUNNING, execution(current.getId(), priorId).getStatus());
  }

  @Test
  void canceledClaimCannotBeginAnExecutionAfterAcceptance() {
    var claim = claim("late-start");
    assertTrue(store().cancelJob(claim.getId()));
    assertFalse(
        claimExecutionAuditStore()
            .beginClaimExecution(
                UUID.randomUUID(),
                claim.getId(),
                claim.getClaimSeq(),
                "late-start",
                1,
                Instant.now()));
    assertEquals(0, auditStore().countExecutionAttempts(claim.getId()));
  }

  @Test
  void recoveryUsesOwnerAndLimitAndLeavesUnacceptedHistoryToTheLegacySweep() {
    Instant start = Instant.now().minusSeconds(300).truncatedTo(ChronoUnit.SECONDS);
    Instant cutoff = Instant.now().plusSeconds(60);
    String live = "live-owner";
    store().upsertHeartbeat(live, cutoff.plusSeconds(60));
    var liveClaim = claim(live);
    var liveExecution = startExecution(liveClaim, start);
    assertTrue(store().cancelJob(liveClaim.getId()));
    var abandoned = claim("missing-node");
    var abandonedExecution = startExecution(abandoned, start);
    assertTrue(store().cancelJob(abandoned.getId()));
    var legacy = store().create(newPendingJob());
    var legacyExecution = JobExecutionEntity.start(legacy.getId(), 1, "missing-node");
    legacyExecution.setStartedAt(start);
    UUID legacyId = auditStore().saveExecution(legacyExecution).getId();

    assertEquals(1, store().closeStaleExecutions(cutoff, 1));
    assertEquals(
        ExecutionStatus.CANCELED, execution(abandoned.getId(), abandonedExecution).getStatus());
    assertEquals(ExecutionStatus.RUNNING, execution(liveClaim.getId(), liveExecution).getStatus());
    assertEquals(ExecutionStatus.RUNNING, execution(legacy.getId(), legacyId).getStatus());

    var anotherLiveClaim = claim(live);
    var anotherLiveExecution = startExecution(anotherLiveClaim, start);
    assertTrue(store().cancelJob(anotherLiveClaim.getId()));
    Instant startup = start.plusSeconds(500);
    assertEquals(
        0, claimExecutionAuditStore().closeCanceledExecutionsForNode("unrelated-node", startup, 1));
    assertEquals(
        0, claimExecutionAuditStore().closeCanceledExecutionsForNode(live + " ", startup, 1));
    assertEquals(0, claimExecutionAuditStore().closeCanceledExecutionsForNode(live, startup, 0));
    assertEquals(1, claimExecutionAuditStore().closeCanceledExecutionsForNode(live, startup, 1));
    assertEquals(1, claimExecutionAuditStore().closeCanceledExecutionsForNode(live, startup, 1));
    assertEquals(0, claimExecutionAuditStore().closeCanceledExecutionsForNode(live, startup, 1));
    assertEquals(startup, execution(liveClaim.getId(), liveExecution).getEndedAt());
    assertEquals(startup, execution(anotherLiveClaim.getId(), anotherLiveExecution).getEndedAt());
    assertNull(execution(legacy.getId(), legacyId).getEndedAt());
    assertEquals(1, store().closeStaleExecutions(cutoff, 1));
    assertEquals(ExecutionStatus.FAILED, execution(legacy.getId(), legacyId).getStatus());
  }

  private JobEntity claim(String owner) {
    UUID id = store().create(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(id, owner));
    return store().findById(id).orElseThrow();
  }

  private UUID startExecution(JobEntity claim, Instant start) {
    UUID execution = UUID.randomUUID();
    var audit = claimExecutionAuditStore();
    assertFalse(
        audit.beginClaimExecution(
            execution, claim.getId(), claim.getClaimSeq(), "wrong-owner", 1, start));
    assertFalse(
        audit.beginClaimExecution(
            execution, claim.getId(), claim.getClaimSeq(), claim.getPickedBy() + " ", 1, start));
    assertTrue(
        audit.beginClaimExecution(
            execution, claim.getId(), claim.getClaimSeq(), claim.getPickedBy(), 1, start));
    assertTrue(
        audit.beginClaimExecution(
            execution,
            claim.getId(),
            claim.getClaimSeq(),
            claim.getPickedBy(),
            2,
            start.plusSeconds(1)));
    assertEquals(start, execution(claim.getId(), execution).getStartedAt());
    assertEquals(1, execution(claim.getId(), execution).getAttempt());
    return execution;
  }

  private JobExecutionEntity execution(UUID jobId, UUID executionId) {
    return auditStore().findExecutionsByJobId(jobId, 10, 0).stream()
        .filter(row -> row.getId().equals(executionId))
        .findFirst()
        .orElseThrow();
  }
}
