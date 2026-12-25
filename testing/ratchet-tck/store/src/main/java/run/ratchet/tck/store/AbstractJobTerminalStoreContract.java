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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.BatchAssociationChanged;
import run.ratchet.store.dto.JobCompletionPlan.BatchCompletion;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.dto.OutboxEvent;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;

/** Base contract tests for {@code JobTerminalStore}. */
public abstract class AbstractJobTerminalStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupTerminalFixture() {
    cleanupStore();
  }

  /**
   * SQL adapters open separate transactions before the contender barrier. Mongo opens its own
   * sessions.
   */
  protected void inCompletionTransaction(Runnable work) {
    work.run();
  }

  /** Builds a terminal plan shared with the outbox capability contract. */
  protected static JobCompletionPlan completionPlan(
      JobEntity job,
      JobStatus expected,
      JobStatus terminal,
      BatchCompletion completedBatch,
      List<DependencyTransition> dependencies,
      List<OutboxEvent> events) {
    Instant now = Instant.now();
    return new JobCompletionPlan(
        job.getId(),
        expected,
        terminal,
        null,
        null,
        "completion",
        1,
        now,
        now,
        0L,
        0L,
        null,
        completedBatch,
        dependencies,
        null,
        null,
        events,
        null,
        null);
  }

  private JobEntity attributionClaim() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "cancel-attribution"));
    return store().findById(job.getId()).orElseThrow();
  }

  private void assertExactCancel(JobEntity claim) {
    assertTrue(store().wasCanceledUnderClaim(claim.getId(), claim.getClaimSeq()));
    assertFalse(store().wasCanceledUnderClaim(claim.getId(), claim.getClaimSeq() - 1));
    assertFalse(store().wasCanceledUnderClaim(claim.getId(), claim.getClaimSeq() + 1));
    assertFalse(store().wasCanceledUnderClaim(claim.getId(), 0));
    assertFalse(store().wasCanceledUnderClaim(claim.getId(), -1));
  }

  @Test
  void terminalCommitTokenAttributesOnlyTheExactWrite() {
    for (JobStatus status : List.of(JobStatus.FAILED, JobStatus.SUCCEEDED)) {
      JobEntity claim = attributionClaim();
      UUID token = UUID.randomUUID();
      Instant now = Instant.now();
      JobCompletionPlan plan =
          new JobCompletionPlan(
                  claim.getId(),
                  JobStatus.RUNNING,
                  status,
                  null,
                  null,
                  "failure",
                  0,
                  now,
                  now,
                  0L,
                  0L,
                  null,
                  null,
                  List.of(),
                  claim.getClaimSeq(),
                  null,
                  List.of(),
                  null,
                  null)
              .withCommitToken(token);
      assertFalse(
          store().wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq(), token));
      assertTrue(store().commitCompletion(plan).committed());
      assertTrue(store().wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq(), token));
      UUID competingToken = UUID.randomUUID();
      assertFalse(store().commitCompletion(plan.withCommitToken(competingToken)).committed());
      assertTrue(store().wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq(), token));
      assertFalse(
          store()
              .wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq(), competingToken));
      assertFalse(
          store().wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq() + 1, token));
      if (status == JobStatus.FAILED) {
        assertTrue(store().resetFailedToPending(claim.getId()));
        assertFalse(
            store().wasCompletionCommitted(claim.getId(), status, claim.getClaimSeq(), token));
      }
    }
  }

  @Test
  void guardedFailureReceiptsSurviveSingleAndBulkResetAndLaterCompletions() {
    JobEntity original = attributionClaim();
    UUID id = original.getId();
    UUID firstToken = UUID.randomUUID();
    assertFalse(
        store().wasCompletionCommitted(id, JobStatus.FAILED, original.getClaimSeq(), firstToken));
    assertTrue(store().commitCompletion(guardedClaimFailure(original, firstToken)).committed());
    assertTrue(store().resetFailedToPending(id));
    assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    assertTrue(
        store().wasCompletionCommitted(id, JobStatus.FAILED, original.getClaimSeq(), firstToken));

    assertTrue(store().tryPickUpJob(id, "retry-after-single-reset"));
    JobEntity second = store().findById(id).orElseThrow();
    assertTrue(second.getClaimSeq() > original.getClaimSeq());
    UUID secondToken = UUID.randomUUID();
    assertTrue(store().commitCompletion(guardedClaimFailure(second, secondToken)).committed());
    assertEquals(1, store().resetFailedToPending(JobFilter.builder().build(), 1));
    assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    assertTrue(
        store().wasCompletionCommitted(id, JobStatus.FAILED, second.getClaimSeq(), secondToken));

    assertTrue(store().tryPickUpJob(id, "retry-after-bulk-reset"));
    JobEntity latest = store().findById(id).orElseThrow();
    assertTrue(latest.getClaimSeq() > second.getClaimSeq());
    UUID latestToken = UUID.randomUUID();
    assertTrue(
        store()
            .commitCompletion(claimCompletion(latest, JobStatus.SUCCEEDED, latestToken))
            .committed());
    assertTrue(
        store().wasCompletionCommitted(id, JobStatus.SUCCEEDED, latest.getClaimSeq(), latestToken));
    assertTrue(
        store().wasCompletionCommitted(id, JobStatus.FAILED, original.getClaimSeq(), firstToken));
    assertTrue(
        store().wasCompletionCommitted(id, JobStatus.FAILED, second.getClaimSeq(), secondToken));
    assertFalse(
        store().wasCompletionCommitted(id, JobStatus.FAILED, second.getClaimSeq(), firstToken));
    assertFalse(
        store()
            .wasCompletionCommitted(id, JobStatus.SUCCEEDED, original.getClaimSeq(), firstToken));
    assertFalse(
        store()
            .wasCompletionCommitted(
                UUID.randomUUID(), JobStatus.FAILED, original.getClaimSeq(), firstToken));
    assertFalse(
        store()
            .wasCompletionCommitted(
                id, JobStatus.FAILED, original.getClaimSeq(), UUID.randomUUID()));

    store().delete(id);
    assertFalse(
        store().wasCompletionCommitted(id, JobStatus.FAILED, original.getClaimSeq(), firstToken));
    assertFalse(
        store().wasCompletionCommitted(id, JobStatus.FAILED, second.getClaimSeq(), secondToken));
  }

  private static JobCompletionPlan guardedClaimFailure(JobEntity claim, UUID token) {
    return claimCompletion(claim, JobStatus.FAILED, token).withBatchAssociationGuard();
  }

  private static JobCompletionPlan claimCompletion(JobEntity claim, JobStatus status, UUID token) {
    Instant now = Instant.now();
    return new JobCompletionPlan(
        claim.getId(),
        JobStatus.RUNNING,
        status,
        null,
        null,
        status == JobStatus.FAILED ? "failure" : null,
        claim.getAttempts(),
        now,
        now,
        0L,
        0L,
        null,
        null,
        List.of(),
        claim.getClaimSeq(),
        claim.getAttempts(),
        List.of(),
        token,
        null);
  }

  @Test
  void runningCancelRecordsOnlyTheClaimItEnded() {
    JobEntity claim = attributionClaim();
    assertTrue(store().cancelRunningJob(claim.getId(), null));
    assertExactCancel(claim);
  }

  @Test
  void ordinaryRunningCancelAndSavePreserveAttribution() {
    JobEntity claim = attributionClaim();
    assertTrue(store().cancelJob(claim.getId()));
    assertExactCancel(claim);
    JobEntity canceled = store().findById(claim.getId()).orElseThrow();
    canceled.setJobResult("\"saved\"");
    store().save(canceled);
    assertExactCancel(claim);
  }

  @Test
  void terminalSaveRecordsTheRunningClaim() {
    JobEntity claim = attributionClaim();
    claim.setStatus(JobStatus.CANCELED);
    store().save(claim);
    assertExactCancel(claim);
  }

  @Test
  void casCancelRecordsOnlyRunningClaims() {
    JobEntity claim = attributionClaim();
    assertTrue(
        store().compareAndSwapStatus(claim.getId(), JobStatus.RUNNING, JobStatus.CANCELED, null));
    assertExactCancel(claim);
    for (JobStatus status : List.of(JobStatus.PENDING, JobStatus.PAUSED, JobStatus.WAITING)) {
      JobEntity pending = newPendingJob();
      pending.setStatus(status);
      pending = persist(pending);
      assertTrue(store().compareAndSwapStatus(pending.getId(), status, JobStatus.CANCELED, null));
      assertFalse(store().wasCanceledUnderClaim(pending.getId(), 1));
    }
  }

  @Test
  void pendingCancelDoesNotAttributeTheOrphanedClaim() {
    JobEntity claim = attributionClaim();
    assertTrue(store().resetRunningJob(claim.getId(), "cancel-attribution", claim.getClaimSeq()));
    assertTrue(store().cancelJob(claim.getId()));
    assertFalse(store().wasCanceledUnderClaim(claim.getId(), claim.getClaimSeq()));
  }

  @Test
  void reclaimedCancelBelongsOnlyToTheNewClaim() {
    JobEntity first = attributionClaim();
    long oldClaim = first.getClaimSeq();
    assertTrue(store().resetRunningJob(first.getId(), "cancel-attribution", oldClaim));
    assertTrue(store().tryPickUpJob(first.getId(), "cancel-attribution"));
    JobEntity next = store().findById(first.getId()).orElseThrow();
    assertTrue(next.getClaimSeq() > oldClaim);
    assertTrue(store().cancelJob(next.getId()));
    assertFalse(store().wasCanceledUnderClaim(next.getId(), oldClaim));
    assertExactCancel(next);
  }

  @Test
  void completionCancelRecordsTheClaim() {
    JobEntity claim = attributionClaim();
    Instant now = Instant.now();
    JobCompletionPlan plan =
        new JobCompletionPlan(
            claim.getId(),
            JobStatus.RUNNING,
            JobStatus.CANCELED,
            null,
            null,
            null,
            claim.getAttempts(),
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(),
            claim.getClaimSeq(),
            claim.getAttempts(),
            List.of(),
            null,
            null);
    assertTrue(store().commitCompletion(plan).committed());
    assertExactCancel(claim);
  }

  @Test
  void completionCancelOfOrphanedDependencyRecordsNoClaim() {
    assertDependencyCancellation(null);
  }

  @Test
  void completionCancelStoresWorkflowError() {
    assertDependencyCancellation("condition could not be loaded");
  }

  private void assertDependencyCancellation(String error) {
    JobEntity parent = attributionClaim();
    JobEntity orphan = attributionClaim();
    assertTrue(store().resetRunningJob(orphan.getId(), "cancel-attribution", orphan.getClaimSeq()));
    JobEntity pending = store().findById(orphan.getId()).orElseThrow();
    var change =
        new DependencyTransition(
            pending.getId(),
            JobStatus.PENDING,
            pending.getVersion(),
            pending.getScheduledTime(),
            JobStatus.CANCELED,
            pending.getScheduledTime(),
            pending.getJobType(),
            null,
            null,
            error);
    assertTrue(
        store()
            .commitCompletion(
                completionPlan(
                    parent,
                    JobStatus.RUNNING,
                    JobStatus.SUCCEEDED,
                    null,
                    List.of(change),
                    List.of()))
            .committed());
    assertEquals(JobStatus.CANCELED, store().getJobStatus(pending.getId()));
    assertFalse(store().wasCanceledUnderClaim(pending.getId(), orphan.getClaimSeq()));
    assertEquals(error, store().findById(pending.getId()).orElseThrow().getLastError());
  }

  @Test
  void missingAndNonCanceledJobsHaveNoCancelAttribution() {
    assertFalse(store().wasCanceledUnderClaim(UUID.randomUUID(), 1));
    JobEntity pending = persist(newPendingJob());
    assertTrue(store().cancelJob(pending.getId()));
    assertFalse(store().wasCanceledUnderClaim(pending.getId(), 1));
    for (JobStatus status : List.of(JobStatus.RUNNING, JobStatus.SUCCEEDED, JobStatus.FAILED)) {
      JobEntity claim = attributionClaim();
      if (status != JobStatus.RUNNING) {
        assertTrue(
            store()
                .commitCompletion(
                    completionPlan(claim, JobStatus.RUNNING, status, null, List.of(), List.of()))
                .committed());
      }
      assertFalse(store().wasCanceledUnderClaim(claim.getId(), claim.getClaimSeq()));
    }
  }

  @Test
  void matchingAttemptCountCommitsCompletion() {
    var job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-1"));
    var claim = store().findById(job.getId()).orElseThrow();
    Instant now = Instant.now();
    var plan =
        new JobCompletionPlan(
            job.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            "\"result\"",
            "java.lang.String",
            null,
            claim.getAttempts(),
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(),
            claim.getClaimSeq(),
            claim.getAttempts(),
            List.of(),
            null,
            null);

    assertTrue(store().commitCompletion(plan).committed());
    var completed = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, completed.getStatus());
    assertEquals(claim.getAttempts(), completed.getAttempts());
    assertEquals("\"result\"", completed.getJobResult());
  }

  @Test
  void timeoutChargeRejectsSuccessUnderSameClaim() {
    assertTimeoutChargeRejectsCompletion(JobStatus.SUCCEEDED);
  }

  @Test
  void timeoutChargeRejectsFailureUnderSameClaim() {
    assertTimeoutChargeRejectsCompletion(JobStatus.FAILED);
  }

  private void assertTimeoutChargeRejectsCompletion(JobStatus terminal) {
    var job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-1"));
    var claim = store().findById(job.getId()).orElseThrow();
    int baseline = claim.getAttempts();
    assertEquals(
        baseline + 1, store().incrementRetryAttempt(job.getId(), claim.getClaimSeq(), null));
    var before = store().findById(job.getId()).orElseThrow();
    Instant now = Instant.now();
    var plan =
        new JobCompletionPlan(
            job.getId(),
            JobStatus.RUNNING,
            terminal,
            "\"late result\"",
            "java.lang.String",
            "late failure",
            baseline,
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(),
            claim.getClaimSeq(),
            baseline,
            List.of(),
            null,
            null);

    assertFalse(store().commitCompletion(plan).committed());
    var untouched = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, untouched.getStatus());
    assertEquals(baseline + 1, untouched.getAttempts());
    assertEquals(before.getClaimSeq(), untouched.getClaimSeq());
    assertEquals(before.getVersion(), untouched.getVersion());
    assertEquals(before.getJobResult(), untouched.getJobResult());
    assertEquals(before.getLastError(), untouched.getLastError());
    assertEquals(before.getExecutionEndTime(), untouched.getExecutionEndTime());
    assertEquals(before.getTerminalStatus(), untouched.getTerminalStatus());
  }

  @Test
  void releasedDependencyRecordsDatabaseTime() throws InterruptedException {
    var parent = attributionClaim();
    var child = newPendingJob();
    child.setStatus(JobStatus.WAITING);
    child.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    child.setDependsOn(parent.getId());
    child.setScheduledTime(Instant.parse("2099-01-01T00:00:00Z"));
    var saved = persist(child);
    var snapshot = store().findById(saved.getId()).orElseThrow();
    Instant releaseTime = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    var release =
        new DependencyTransition(
            snapshot.getId(),
            JobStatus.WAITING,
            snapshot.getVersion(),
            snapshot.getScheduledTime(),
            JobStatus.PENDING,
            releaseTime,
            snapshot.getJobType());
    var plan =
        completionPlan(
            parent, JobStatus.RUNNING, JobStatus.SUCCEEDED, null, List.of(release), List.of());

    // Separate insertion and release by at least one stored timestamp tick.
    Instant readyBy = Instant.now().plusSeconds(5);
    while (!store().getDatabaseTime().isAfter(snapshot.getUpdatedAt().plusMillis(1))) {
      assertTrue(Instant.now().isBefore(readyBy), "Database clock did not advance past insertion");
      Thread.sleep(2);
    }
    Instant before = store().getDatabaseTime();
    assertTrue(store().commitCompletion(plan).committed());
    Instant after = store().getDatabaseTime();
    var released = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, released.getStatus());
    assertEquals(releaseTime, released.getScheduledTime());
    Instant updated = released.getUpdatedAt();
    // Account for differing precision in the database clock query and updated_at column.
    assertTrue(
        !updated.isBefore(before.minusSeconds(1)) && !updated.isAfter(after.plusSeconds(1)),
        () ->
            "Released dependent updatedAt="
                + updated
                + ", database UTC interval=["
                + before
                + ", "
                + after
                + "]");
    assertTrue(
        updated.isAfter(snapshot.getUpdatedAt()), "Release must advance the dependent timestamp");
  }

  @Test
  void completionWritesDependencyPayloadOnlyUnderItsSnapshotGuard() {
    var parent = persist(newPendingJob());
    var child = persist(newPendingJob());
    var original = store().findById(child.getId()).orElseThrow();
    assertTrue(
        store().compareAndSwapStatus(parent.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    String argument = "é".repeat(40000); // Exercises Oracle's direct large-CLOB assignment.
    JobPayload rewritten =
        new JobPayload(
            "example.BatchCallback",
            "accept",
            "(Ljava/lang/String;)V",
            true,
            List.of(argument),
            null);
    String json = PayloadSerializerHolder.get().serialize(rewritten);
    Instant now = Instant.now();
    var transition =
        new DependencyTransition(
            child.getId(),
            original.getStatus(),
            original.getVersion(),
            original.getScheduledTime(),
            JobStatus.PENDING,
            original.getScheduledTime(),
            original.getJobType(),
            json,
            null,
            null);
    var wrongParent =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.PENDING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(transition),
            null,
            null,
            List.of(),
            null,
            null);
    assertFalse(store().commitCompletion(wrongParent).committed());
    assertEquals(original.getPayload(), store().findById(child.getId()).orElseThrow().getPayload());
    var correct =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(transition),
            null,
            null,
            List.of(),
            null,
            null);
    assertTrue(store().commitCompletion(correct).committed());
    assertEquals(rewritten, store().findById(child.getId()).orElseThrow().getPayload());
  }

  @Test
  void markJobSucceeded_roundTripsLargeMultibyteResult() {
    String resultJson = "\"" + "é".repeat(128 * 1024) + "\"";
    var saved = persist(newPendingJob());
    assertTrue(
        store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    Instant now = Instant.now();
    assertTrue(
        store().markJobSucceeded(saved.getId(), resultJson, "java.lang.String", now, now, 0L, 0L));
    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, found.getStatus());
    assertEquals(resultJson, found.getJobResult());
  }

  @Test
  void competingCompletionsApplyBatchAndDependencyEffectsOnce() throws Exception {
    var batch = persist(newBatchParentJob());
    persistBatch(batch.getId(), 1);
    var child = persist(newPendingJob());
    var dependent = newPendingJob();
    dependent.setScheduledTime(Instant.parse("2099-01-01T00:00:00Z"));
    dependent = persist(dependent);
    var snapshot = store().findById(dependent.getId()).orElseThrow();
    store().compareAndSwapStatus(child.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    Instant now = Instant.now();
    var transition =
        new DependencyTransition(
            snapshot.getId(),
            snapshot.getStatus(),
            snapshot.getVersion(),
            snapshot.getScheduledTime(),
            JobStatus.PENDING,
            Instant.parse("2026-01-01T00:00:00Z"),
            snapshot.getJobType());
    var plan =
        new JobCompletionPlan(
            child.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            1L,
            0L,
            batch.getId(),
            null,
            List.of(transition),
            null,
            null,
            List.of(),
            null,
            null);
    var bothInTransaction = new CountDownLatch(2);
    var executor = Executors.newFixedThreadPool(2);
    try {
      Callable<Boolean> complete =
          () -> {
            var committed = new AtomicBoolean();
            inCompletionTransaction(
                () -> {
                  bothInTransaction.countDown();
                  try {
                    assertTrue(
                        bothInTransaction.await(20, TimeUnit.SECONDS),
                        "both contenders must reach the transaction barrier");
                  } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                  }
                  committed.set(store().commitCompletion(plan).committed());
                });
            return committed.get();
          };
      var first = executor.submit(complete);
      var second = executor.submit(complete);
      assertEquals(
          1,
          (first.get(30, TimeUnit.SECONDS) ? 1 : 0) + (second.get(30, TimeUnit.SECONDS) ? 1 : 0));
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
    assertEquals(1, batchStore().findBatchById(batch.getId()).orElseThrow().getCompletedItems());
    var after = store().findById(snapshot.getId()).orElseThrow();
    assertEquals(transition.scheduledTime(), after.getScheduledTime());
    assertEquals(snapshot.getVersion() + 1, after.getVersion());
    assertEquals(JobStatus.SUCCEEDED, store().findById(child.getId()).orElseThrow().getStatus());
  }

  @Test
  void completionPreservesBothUnchangedAndChangedAttemptCounts() {
    for (JobStatus terminal : List.of(JobStatus.SUCCEEDED, JobStatus.FAILED)) {
      for (int plannedAttempts : new int[] {2, 5}) {
        var job = newPendingJob();
        job.setAttempts(2);
        job = persist(job);
        store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
        Instant now = Instant.now();
        var plan =
            new JobCompletionPlan(
                job.getId(),
                JobStatus.RUNNING,
                terminal,
                null,
                null,
                "test completion",
                plannedAttempts,
                now,
                now,
                0L,
                0L,
                null,
                null,
                List.of(),
                null,
                null,
                List.of(),
                null,
                null);

        assertTrue(store().commitCompletion(plan).committed());

        var completed = store().findById(job.getId()).orElseThrow();
        assertEquals(terminal, completed.getStatus());
        assertEquals(
            plannedAttempts,
            completed.getAttempts(),
            "Terminal history must retain the planned attempt count");
      }
    }
  }

  @Test
  void completionCommitsDependencyUnlockAndIsIdempotent() {
    var parent = persist(newPendingJob());
    var child = newPendingJob();
    child.setScheduledTime(Instant.parse("2099-01-01T00:00:00Z"));
    child = persist(child);
    store().compareAndSwapStatus(parent.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    var snapshot = store().findById(child.getId()).orElseThrow();
    Instant now = Instant.now();
    var transition =
        new DependencyTransition(
            child.getId(),
            snapshot.getStatus(),
            snapshot.getVersion(),
            snapshot.getScheduledTime(),
            JobStatus.PENDING,
            Instant.parse("2026-01-01T00:00:00Z"),
            snapshot.getJobType());
    var plan =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(transition),
            null,
            null,
            List.of(),
            null,
            null);
    assertTrue(store().commitCompletion(plan).committed());
    assertEquals(JobStatus.SUCCEEDED, store().findById(parent.getId()).orElseThrow().getStatus());
    assertEquals(
        transition.scheduledTime(),
        store().findById(child.getId()).orElseThrow().getScheduledTime());
    assertFalse(store().commitCompletion(plan).committed());
  }

  @Test
  void completionRollsBackTerminalMutationWhenBatchAccountingFails() {
    var job = persist(newPendingJob());
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    Instant now = Instant.now();
    var plan =
        new JobCompletionPlan(
            job.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            UUID.randomUUID(),
            null,
            List.of(),
            null,
            null,
            List.of(),
            null,
            null);
    Assertions.assertThrows(RuntimeException.class, () -> store().commitCompletion(plan));
    assertEquals(
        JobStatus.RUNNING,
        store().findById(job.getId()).orElseThrow().getStatus(),
        "Failure after the primary write must roll back the terminal transition");
  }

  @Test
  void completionRejectsStaleDependentWithoutFinishingParent() {
    var parent = persist(newPendingJob());
    var child = persist(newPendingJob());
    store().compareAndSwapStatus(parent.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    Instant now = Instant.now();
    var transition =
        new DependencyTransition(
            child.getId(),
            JobStatus.PAUSED,
            child.getVersion(),
            child.getScheduledTime(),
            JobStatus.PENDING,
            now,
            child.getJobType(),
            PayloadSerializerHolder.get()
                .serialize(
                    new JobPayload(
                        "example.Callback",
                        "accept",
                        "(Ljava/lang/String;)V",
                        true,
                        List.of("must not be written"),
                        null)),
            null,
            null);
    var plan =
        completionPlan(
            parent, JobStatus.RUNNING, JobStatus.FAILED, null, List.of(transition), List.of());
    Assertions.assertThrows(RuntimeException.class, () -> store().commitCompletion(plan));
    assertEquals(JobStatus.RUNNING, store().findById(parent.getId()).orElseThrow().getStatus());
    assertEquals(child.getPayload(), store().findById(child.getId()).orElseThrow().getPayload());
  }

  @Test
  void orphanRecoveryAndSignalTimeoutAddNoRunTime() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, 3);
    batchStore().incrementCompletedAtomic(id, 17L);
    for (var status : List.of(JobStatus.RUNNING, JobStatus.WAITING)) {
      var child = newPendingJob();
      child.setJobType(JobExecutionType.BATCH_CHILD);
      child.setDependsOn(id);
      if (status == JobStatus.WAITING) child.setStatus(status);
      var childId = persist(child).getId();
      if (status == JobStatus.RUNNING) assertTrue(store().tryPickUpJob(childId, "node-1"));
      var plan =
          new JobCompletionPlan(
              childId,
              status,
              JobStatus.FAILED,
              null,
              null,
              "timeout",
              1,
              null,
              null,
              status == JobStatus.WAITING ? 999L : null,
              null,
              id,
              null,
              List.of(),
              null,
              null,
              List.of(),
              null,
              null);
      assertTrue(store().commitCompletion(plan).committed());
    }
    var batch = batchStore().findBatchById(id).orElseThrow();
    assertEquals(2, batch.getFailedItems());
    assertEquals(17L, batch.getChildRunTimeMs());
  }

  @Test
  void replayReplacesOnlyTheFailedAttemptTime() {
    assertReplayTime(false, 12345L, 43L);
  }

  @Test
  void bulkReplayReplacesOnlyTheFailedAttemptTime() {
    assertReplayTime(true, 12345L, 43L);
  }

  @Test
  void negativeDurationsLeaveBatchTimeUnchangedAcrossReplay() {
    assertReplayTime(false, -5L, -3L);
  }

  @Test
  void directSuccessPreservesNegativeDurationWithoutReducingBatchTime() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, 2);
    batchStore().incrementCompletedAtomic(id, 17L);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(id);
    var childId = persist(child).getId();
    assertTrue(store().tryPickUpJob(childId, "node-1"));
    var end = Instant.now();
    assertTrue(
        store()
            .markJobSucceededAndUpdateBatch(
                childId, null, null, end.plusMillis(5), end, -5L, 0L, id));
    assertEquals(-5L, store().findById(childId).orElseThrow().getExecutionDurationMs());
    var batch = batchStore().findBatchById(id).orElseThrow();
    assertEquals(2, batch.getCompletedItems());
    assertEquals(17L, batch.getChildRunTimeMs());
  }

  private void assertReplayTime(boolean bulk, long failedDuration, long successDuration) {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, 3);
    batchStore().incrementCompletedAtomic(id, 17L);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(id);
    var childId = persist(child).getId();
    for (var status : List.of(JobStatus.FAILED, JobStatus.SUCCEEDED)) {
      assertTrue(store().tryPickUpJob(childId, "node-1"));
      var claimed = store().findById(childId).orElseThrow();
      var end = Instant.now();
      long duration = status == JobStatus.FAILED ? failedDuration : successDuration;
      var plan =
          new JobCompletionPlan(
              childId,
              JobStatus.RUNNING,
              status,
              null,
              null,
              status == JobStatus.FAILED ? "failure" : null,
              claimed.getAttempts(),
              end.minusMillis(duration),
              end,
              duration,
              0L,
              id,
              null,
              List.of(),
              claimed.getClaimSeq(),
              null,
              List.of(),
              null,
              null);
      assertTrue(store().commitCompletion(plan).committed());
      assertFalse(store().commitCompletion(plan).committed());
      var batch = batchStore().findBatchById(id).orElseThrow();
      assertEquals(duration, store().findById(childId).orElseThrow().getExecutionDurationMs());
      assertEquals(17L + Math.max(0L, duration), batch.getChildRunTimeMs());
      assertEquals(status == JobStatus.FAILED ? 1 : 0, batch.getFailedItems());
      assertEquals(status == JobStatus.FAILED ? 1 : 2, batch.getCompletedItems());
      if (status == JobStatus.FAILED) {
        if (bulk) assertEquals(1, store().resetFailedToPending(JobFilter.builder().build(), 1));
        else assertTrue(store().resetFailedToPending(childId));
        assertEquals(17L, batchStore().findBatchById(id).orElseThrow().getChildRunTimeMs());
      }
    }
  }

  @Test
  void canceledCompletionReturnsBatchProgressAndCountsChildExactlyOnce() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child.setBusinessKey("fenced-cancel-" + parent.getId());
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    var claimed = store().findById(child.getId()).orElseThrow();
    Instant now = Instant.now();
    var plan =
        new JobCompletionPlan(
            child.getId(),
            JobStatus.RUNNING,
            JobStatus.CANCELED,
            null,
            null,
            null,
            claimed.getAttempts(),
            now,
            now,
            0L,
            0L,
            parent.getId(),
            null,
            List.of(),
            claimed.getClaimSeq(),
            null,
            List.of(),
            null,
            null);
    var stale =
        new JobCompletionPlan(
            plan.jobId(),
            plan.expectedStatus(),
            plan.terminalStatus(),
            null,
            null,
            null,
            plan.attempts(),
            now,
            now,
            0L,
            0L,
            parent.getId(),
            null,
            List.of(),
            claimed.getClaimSeq() - 1,
            null,
            List.of(),
            plan.commitToken(),
            plan.expectedWaitingVersion());
    assertFalse(store().commitCompletion(stale).committed());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(child.getId()));
    assertTrue(store().findBusinessKeyHolder(child.getBusinessKey()).isPresent());
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    var completed = store().commitCompletion(plan);
    assertTrue(completed.committed());
    assertNotNull(completed.batchProgress());
    assertEquals(parent.getId(), completed.batchProgress().batchId());
    assertEquals(1, completed.batchProgress().totalItems());
    assertEquals(0, completed.batchProgress().completedItems());
    assertEquals(1, completed.batchProgress().failedItems());
    assertEquals(JobStatus.CANCELED, store().findById(child.getId()).orElseThrow().getStatus());
    assertTrue(store().findBusinessKeyHolder(child.getBusinessKey()).isEmpty());
    assertFalse(store().commitCompletion(plan).committed());
    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(0, batch.getCompletedItems());
    assertEquals(1, batch.getFailedItems());
    assertEquals(0L, batch.getChildRunTimeMs());
  }

  @Test
  void guardedCompletionRejectsAStaleBatchAssociationBeforeWriting() {
    var parent = persist(newBatchParentJob());
    var staleParent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    persistBatch(staleParent.getId(), 1);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    var claimed = store().findById(child.getId()).orElseThrow();
    var dependent = newPendingJob();
    dependent.setStatus(JobStatus.WAITING);
    dependent.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    dependent.setDependsOn(claimed.getId());
    dependent = persist(dependent);
    var waiting = store().findById(dependent.getId()).orElseThrow();
    Instant end = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    var transition =
        new DependencyTransition(
            waiting.getId(),
            waiting.getStatus(),
            waiting.getVersion(),
            waiting.getScheduledTime(),
            JobStatus.PENDING,
            end,
            waiting.getJobType());

    for (UUID staleBatchId : new UUID[] {staleParent.getId(), null}) {
      var plan = guardedBatchCompletion(claimed, staleBatchId, transition, end);
      assertThrows(BatchAssociationChanged.class, () -> store().commitCompletion(plan));
      var unchanged = store().findById(claimed.getId()).orElseThrow();
      assertEquals(JobStatus.RUNNING, unchanged.getStatus());
      assertEquals(claimed.getVersion(), unchanged.getVersion());
      assertEquals(claimed.getAttempts(), unchanged.getAttempts());
      assertEquals(claimed.getExecutionStartTime(), unchanged.getExecutionStartTime());
      assertEquals(claimed.getExecutionEndTime(), unchanged.getExecutionEndTime());
      assertEquals(claimed.getExecutionDurationMs(), unchanged.getExecutionDurationMs());
      assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
      assertEquals(
          0, batchStore().findBatchById(staleParent.getId()).orElseThrow().getFailedItems());
      var unreleased = store().findById(waiting.getId()).orElseThrow();
      assertEquals(JobStatus.WAITING, unreleased.getStatus());
      assertEquals(waiting.getVersion(), unreleased.getVersion());
      assertEquals(waiting.getScheduledTime(), unreleased.getScheduledTime());
    }

    assertTrue(
        store()
            .commitCompletion(guardedBatchCompletion(claimed, parent.getId(), transition, end))
            .committed());
    assertEquals(JobStatus.FAILED, store().getJobStatus(claimed.getId()));
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertEquals(0, batchStore().findBatchById(staleParent.getId()).orElseThrow().getFailedItems());
    assertEquals(JobStatus.PENDING, store().getJobStatus(waiting.getId()));
  }

  private static JobCompletionPlan guardedBatchCompletion(
      JobEntity claimed, UUID batchId, DependencyTransition transition, Instant end) {
    return new JobCompletionPlan(
            claimed.getId(),
            JobStatus.RUNNING,
            JobStatus.FAILED,
            null,
            null,
            "failure",
            claimed.getAttempts() + 1,
            end.minusMillis(500),
            end,
            500L,
            null,
            batchId,
            null,
            List.of(transition),
            claimed.getClaimSeq(),
            claimed.getAttempts(),
            List.of(),
            null,
            null)
        .withBatchAssociationGuard();
  }

  @Test
  void completionCountsBatchChildOnceAndCompletesSyntheticParentAtomically() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    var child = persist(newPendingJob());
    store().compareAndSwapStatus(child.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    Instant now = Instant.now();
    var childPlan =
        new JobCompletionPlan(
            child.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            parent.getId(),
            null,
            List.of(),
            null,
            null,
            List.of(),
            null,
            null);
    var completed = store().commitCompletion(childPlan);
    assertTrue(completed.committed());
    assertEquals(1, completed.batchProgress().completedItems());
    assertFalse(store().commitCompletion(childPlan).committed());
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getCompletedItems());
    var parentPlan = parentCompletion(parent.getId(), now, 0L);
    assertTrue(store().commitCompletion(parentPlan).committed());
    assertFalse(store().commitCompletion(parentPlan).committed());
    assertEquals(JobStatus.SUCCEEDED, store().findById(parent.getId()).orElseThrow().getStatus());
    assertTrue(batchStore().findBatchById(parent.getId()).orElseThrow().getCompletionProcessed());
  }

  @Test
  void parentCompletionRejectsOnlyStaleChildRunTime() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, 1);
    batchStore().incrementCompletedAtomic(id, 17L);
    var now = Instant.now();
    assertThrows(
        RatchetTransientStoreException.class,
        () -> store().commitCompletion(parentCompletion(id, now, 16L)));
    assertFalse(batchStore().findBatchById(id).orElseThrow().getCompletionProcessed());
    assertEquals(JobStatus.PENDING, store().findById(id).orElseThrow().getStatus());
    assertTrue(store().commitCompletion(parentCompletion(id, now, 17L)).committed());
    assertTrue(batchStore().findBatchById(id).orElseThrow().getCompletionProcessed());
  }

  private JobCompletionPlan parentCompletion(UUID parentId, Instant now, long duration) {
    return new JobCompletionPlan(
        parentId,
        JobStatus.PENDING,
        JobStatus.SUCCEEDED,
        null,
        null,
        null,
        0,
        now,
        now,
        0L,
        0L,
        null,
        new BatchCompletion(1, 1, 0, duration),
        List.of(),
        null,
        null,
        List.of(),
        null,
        null);
  }

  @Test
  void markJobSucceeded_updatesStatusAndResult() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Instant start = Instant.now().minusSeconds(5);
    Instant end = Instant.now();
    boolean marked =
        store()
            .markJobSucceeded(
                saved.getId(), "{\"ok\":true}", "java.lang.String", start, end, 5000L, 100L);

    assertTrue(marked, "markJobSucceeded should return true for a running job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, reloaded.getStatus());
    assertNotNull(reloaded.getJobResult(), "Result JSON should be persisted");
  }

  @Test
  void markJobSucceededMinimal_updatesStatusWithoutResult() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Instant start = Instant.now().minusSeconds(5);
    Instant end = Instant.now();
    boolean marked = store().markJobSucceededMinimal(saved.getId(), start, end, 5000L, 100L);

    assertTrue(marked, "markJobSucceededMinimal should return true for a running job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, reloaded.getStatus());
    assertNull(reloaded.getJobResult(), "Minimal success should not persist result JSON");
  }

  @Test
  void markJobFailedTerminal_usesCallerAttemptsAndPersistsTimingFields() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    boolean marked = store().markJobFailedTerminal(saved.getId(), "permanent", 3, null);

    assertTrue(marked, "markJobFailedTerminal should return true for a running job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.FAILED, reloaded.getStatus());
    assertEquals(3, reloaded.getAttempts(), "Caller totalAttempts must be persisted");
    assertTerminalTiming(reloaded.getExecutionStartTime(), reloaded.getExecutionEndTime());
    assertNotNull(reloaded.getExecutionDurationMs(), "Terminal duration should be persisted");
  }

  @Test
  void compareAndSwapStatus_runningToFailedPreservesHotAttemptsAndTimingFields() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    assertEquals(1, store().incrementRetryAttempt(saved.getId(), null, null));

    boolean marked =
        store().compareAndSwapStatus(saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, "boom");

    assertTrue(marked, "RUNNING to FAILED CAS should succeed");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.FAILED, reloaded.getStatus());
    assertEquals(1, reloaded.getAttempts(), "Terminal row must preserve hot-row attempts");
    assertTerminalTiming(reloaded.getExecutionStartTime(), reloaded.getExecutionEndTime());
    assertNotNull(reloaded.getExecutionDurationMs(), "Terminal duration should be persisted");
  }

  @Test
  void cancelJob_pausedDependantReleasesReservation() {
    var root = persist(newBatchParentJob());
    var callback = newPendingJob();
    callback.setDependsOn(root.getId());
    callback.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    callback.setBusinessKey("paused-callback-" + root.getId());
    callback = persist(callback);
    assertTrue(store().transitionToPaused(callback.getId(), JobStatus.PENDING));
    assertTrue(store().findBusinessKeyHolder(callback.getBusinessKey()).isPresent());

    assertTrue(store().cancelJob(callback.getId()));

    assertEquals(JobStatus.CANCELED, store().getJobStatus(callback.getId()));
    assertTrue(store().findBusinessKeyHolder(callback.getBusinessKey()).isEmpty());
    var replacement = newPendingJob();
    replacement.setBusinessKey(callback.getBusinessKey());
    persist(replacement);
  }

  @Test
  void cancelJob_runningJobPersistsTimingFields() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    boolean canceled = store().cancelJob(saved.getId());

    assertTrue(canceled, "cancelJob should return true for a running job");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.CANCELED, reloaded.getStatus());
    assertTerminalTiming(reloaded.getExecutionStartTime(), reloaded.getExecutionEndTime());
    assertNotNull(reloaded.getExecutionDurationMs(), "Terminal duration should be persisted");
  }

  @Test
  void compareAndSwapStatus_runningToCanceledPersistsTimingFields() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    boolean canceled =
        store().compareAndSwapStatus(saved.getId(), JobStatus.RUNNING, JobStatus.CANCELED, null);

    assertTrue(canceled, "RUNNING to CANCELED CAS should succeed");
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.CANCELED, reloaded.getStatus());
    assertTerminalTiming(reloaded.getExecutionStartTime(), reloaded.getExecutionEndTime());
    assertNotNull(reloaded.getExecutionDurationMs(), "Terminal duration should be persisted");
  }

  private static void assertTerminalTiming(Instant start, Instant end) {
    assertNotNull(start, "Terminal start time should be persisted");
    assertNotNull(end, "Terminal end time should be persisted");
    assertFalse(end.isBefore(start), "Terminal end time should not precede start time");
  }

  @Test
  void staleCompletionLeavesPrimaryAndDependentUntouched() {
    var parent = persist(newPendingJob());
    var first = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    var child = newPendingJob();
    child.setDependsOn(parent.getId());
    child.setStatus(JobStatus.WAITING);
    child = persist(child);
    var beforeChild = store().findById(child.getId()).orElseThrow();
    var dependency =
        new DependencyTransition(
            child.getId(),
            beforeChild.getStatus(),
            beforeChild.getVersion(),
            beforeChild.getScheduledTime(),
            JobStatus.PENDING,
            Instant.now(),
            beforeChild.getJobType());
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    var current = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    var before = store().findById(parent.getId()).orElseThrow();
    var stale =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.RUNNING,
            JobStatus.FAILED,
            null,
            null,
            "stale",
            99,
            Instant.now(),
            Instant.now(),
            1L,
            1L,
            null,
            null,
            List.of(dependency),
            first.claimSeq(),
            null,
            List.of(),
            null,
            null);
    assertFalse(store().commitCompletion(stale).committed());
    var untouched = store().findById(parent.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, untouched.getStatus());
    assertEquals(before.getAttempts(), untouched.getAttempts());
    assertEquals(before.getTerminalStatus(), untouched.getTerminalStatus());
    assertEquals(before.getVersion(), untouched.getVersion());
    assertEquals(before.getClaimSeq(), untouched.getClaimSeq());
    assertEquals(before.getPickedBy(), untouched.getPickedBy());
    assertEquals(before.getPickedAt(), untouched.getPickedAt());
    assertEquals(before.getScheduledTime(), untouched.getScheduledTime());
    assertEquals(before.getQueueWaitMs(), untouched.getQueueWaitMs());
    assertEquals(before.getResultType(), untouched.getResultType());
    assertEquals(before.getLastError(), untouched.getLastError());
    assertEquals(before.getExecutionEndTime(), untouched.getExecutionEndTime());
    assertEquals(before.getExecutionDurationMs(), untouched.getExecutionDurationMs());
    assertEquals(before.getJobResult(), untouched.getJobResult());
    var untouchedChild = store().findById(child.getId()).orElseThrow();
    assertEquals(beforeChild.getStatus(), untouchedChild.getStatus());
    assertEquals(beforeChild.getVersion(), untouchedChild.getVersion());
    assertEquals(beforeChild.getScheduledTime(), untouchedChild.getScheduledTime());
    var valid =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            "\"result\"",
            null,
            null,
            1,
            Instant.now(),
            Instant.now(),
            1L,
            1L,
            null,
            null,
            List.of(dependency),
            current.claimSeq(),
            null,
            List.of(),
            null,
            null);
    assertTrue(store().commitCompletion(valid).committed());
    assertEquals(JobStatus.SUCCEEDED, store().findById(parent.getId()).orElseThrow().getStatus());
    assertEquals(JobStatus.PENDING, store().findById(child.getId()).orElseThrow().getStatus());
  }

  @Test
  void canceledRunningBatchChildIsCountedOnce() throws Exception {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child = persist(child);
    assertTrue(store().tryPickUpJob(child.getId(), "node-1"));
    UUID childId = child.getId();
    var ready = new CountDownLatch(2);
    var executor = Executors.newFixedThreadPool(2);
    try {
      Callable<Boolean> cancel =
          () -> {
            ready.countDown();
            assertTrue(ready.await(20, TimeUnit.SECONDS));
            return store()
                .compareAndSwapStatus(childId, JobStatus.RUNNING, JobStatus.CANCELED, null);
          };
      var first = executor.submit(cancel);
      var second = executor.submit(cancel);
      assertEquals(
          1,
          (first.get(30, TimeUnit.SECONDS) ? 1 : 0) + (second.get(30, TimeUnit.SECONDS) ? 1 : 0));
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
    assertEquals(JobStatus.CANCELED, store().getJobStatus(childId));
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
    assertFalse(store().cancelJob(childId));
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void cancelRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    assertTrue(store().cancelJob(job.getId()));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.CANCELED, store().getJobStatus(job.getId()));
  }

  @Test
  void terminalFailureRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-a"));
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    assertTrue(store().markJobFailedTerminal(job.getId(), "boom", 1, stale.getClaimSeq()));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.FAILED, store().getJobStatus(job.getId()));
  }
}
