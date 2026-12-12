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

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.unset;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCEL_ACCEPTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.ORIGINAL_JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;

import com.mongodb.MongoTimeoutException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobRetryStore.RetryDisposition;
import run.ratchet.store.spi.JobStore;

class MongoClaimExecutionAuditContractTest {

  private static final MongoTestFixture FIXTURE = new MongoTestFixture();
  private static final String OWNER = "execution-audit-owner";
  private static final String OTHER = "other-execution-audit-owner";

  private final JobStore store = FIXTURE.store();
  private final ClaimExecutionAuditStore claims =
      store.capability(ClaimExecutionAuditStore.class).orElseThrow();
  private final JobAuditStore audit = store.capability(JobAuditStore.class).orElseThrow();

  @BeforeEach
  void clean() {
    FIXTURE.cleanupStore();
  }

  @AfterAll
  static void close() {
    FIXTURE.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void newlyArchivedJobProvesANewerClaimThatNeverStartedAudit(boolean batch) {
    var old = running(OWNER);
    var start = startTime();
    assertTrue(
        claims.beginClaimExecution(
            UUID.randomUUID(), old.getId(), old.getClaimSeq(), OWNER, 1, start));
    assertTrue(store.releaseClaim(old.getId(), null, start, old.getAttempts(), old.getClaimSeq()));
    assertTrue(store.tryPickUpJob(old.getId(), OTHER));
    var current = store.findById(old.getId()).orElseThrow();
    assertTrue(
        store.markJobFailedTerminal(
            current.getId(), "failed", current.getAttempts(), current.getClaimSeq()));
    assertTrue(store.currentClaim(old.getId()).isEmpty());
    assertTrue(claims.hasClaimAfter(old.getId(), old.getClaimSeq()));
    assertFalse(claims.hasClaimAfter(old.getId(), current.getClaimSeq()));

    var terminal = store.findById(current.getId()).orElseThrow();
    // Neither archive API can establish proof from a caller-provided sequence.
    terminal.setClaimSeq(current.getClaimSeq() + 10);
    var archives = store.capability(ArchiveStore.class).orElseThrow();
    if (batch) {
      assertEquals(1, archives.archiveAndDeleteJobsBatch(List.of(terminal), "retention", "test"));
    } else {
      archives.archiveJob(terminal, "retention", "test");
    }

    assertTrue(store.findById(old.getId()).isEmpty());
    assertEquals(1, audit.countExecutionAttempts(old.getId()));
    assertTrue(claims.hasClaimAfter(old.getId(), old.getClaimSeq()));
    assertFalse(claims.hasClaimAfter(old.getId(), current.getClaimSeq()));
    assertFalse(claims.hasClaimAfter(UUID.randomUUID(), old.getClaimSeq()));
  }

  @Test
  void historicalArchiveNeedsIndependentEvidenceOfTheNewerClaim() {
    var old = running(OWNER);
    var start = startTime();
    assertTrue(
        claims.beginClaimExecution(
            UUID.randomUUID(), old.getId(), old.getClaimSeq(), OWNER, 1, start));
    assertTrue(store.releaseClaim(old.getId(), null, start, old.getAttempts(), old.getClaimSeq()));
    assertTrue(store.tryPickUpJob(old.getId(), OTHER));
    var current = store.findById(old.getId()).orElseThrow();
    UUID newerExecution = UUID.randomUUID();
    assertTrue(
        claims.beginClaimExecution(
            newerExecution,
            current.getId(),
            current.getClaimSeq(),
            OTHER,
            1,
            start.plusSeconds(1)));
    assertTrue(store.cancelJob(current.getId()));
    var terminal = store.findById(old.getId()).orElseThrow();
    store.capability(ArchiveStore.class).orElseThrow().archiveJob(terminal, "retention", "test");

    FIXTURE
        .database()
        .getCollection("scheduler_job_archive")
        .updateOne(eq(ORIGINAL_JOB_ID, old.getId()), unset(CLAIM_SEQ));
    assertTrue(claims.hasClaimAfter(old.getId(), old.getClaimSeq()));
    assertFalse(claims.hasClaimAfter(old.getId(), current.getClaimSeq()));
    FIXTURE.database().getCollection("scheduler_job_execution").deleteOne(eq(ID, newerExecution));
    assertFalse(claims.hasClaimAfter(old.getId(), old.getClaimSeq()));
  }

  @Test
  void startsOnlyTheExactLiveClaimAndPreservesTheFirstRecord() {
    var job = running(OWNER);
    UUID execution = UUID.randomUUID();
    Instant start = startTime();
    assertFalse(
        claims.beginClaimExecution(execution, job.getId(), job.getClaimSeq(), OTHER, 1, start));
    assertFalse(
        claims.beginClaimExecution(execution, job.getId(), job.getClaimSeq() + 1, OWNER, 1, start));
    assertTrue(
        claims.beginClaimExecution(execution, job.getId(), job.getClaimSeq(), OWNER, 1, start));
    assertTrue(
        claims.beginClaimExecution(
            execution, job.getId(), job.getClaimSeq(), OWNER, 2, start.plusSeconds(9)));
    assertFalse(
        claims.beginClaimExecution(
            UUID.randomUUID(), job.getId(), job.getClaimSeq(), OWNER, 1, start));
    assertEquals(job.getVersion(), store.findById(job.getId()).orElseThrow().getVersion());
    assertEquals(start, history(job).getStartedAt());
    assertEquals(1, history(job).getAttempt());
    assertEquals(1, audit.countExecutionAttempts(job.getId()));
    assertFalse(claims.finishCanceledExecution(execution, job.getId(), job.getClaimSeq(), start));
  }

  enum CancelPath {
    DIRECT,
    RUNNING_ONLY,
    CAS,
    SAVE,
    COMPLETION,
    DEPENDENCY
  }

  @ParameterizedTest
  @EnumSource(CancelPath.class)
  void recordsAcceptedCancellationAndFinishesItOnce(CancelPath path) {
    var job = running(OWNER);
    var startedAt = startTime();
    UUID execution = begin(job, startedAt);
    switch (path) {
      case DIRECT -> assertTrue(store.cancelJob(job.getId()));
      case RUNNING_ONLY ->
          assertTrue(store.cancelRunningJob(job.getId(), Instant.now().plusSeconds(30)));
      case CAS ->
          assertTrue(
              store.compareAndSwapStatus(
                  job.getId(), JobStatus.RUNNING, JobStatus.CANCELED, "canceled"));
      case SAVE -> {
        job.setStatus(JobStatus.CANCELED);
        store.save(job);
      }
      case COMPLETION ->
          assertTrue(
              store.commitCompletion(completion(job, JobStatus.CANCELED, List.of())).committed());
      case DEPENDENCY -> {
        var parent = running(OTHER);
        var dependent =
            new DependencyTransition(
                job.getId(),
                JobStatus.RUNNING,
                job.getVersion(),
                job.getScheduledTime(),
                JobStatus.CANCELED,
                job.getScheduledTime(),
                job.getJobType());
        assertTrue(
            store
                .commitCompletion(completion(parent, JobStatus.SUCCEEDED, List.of(dependent)))
                .committed());
      }
    }
    assertNotNull(document(execution).getDate(CANCEL_ACCEPTED_AT));
    assertFalse(
        claims.beginClaimExecution(
            UUID.randomUUID(), job.getId(), job.getClaimSeq(), OWNER, 2, startedAt));
    var stale = history(job);
    stale.markFailed("stale", "should not replace cancel", startedAt.plusSeconds(5));
    audit.saveExecution(stale);
    assertEquals(ExecutionStatus.RUNNING, history(job).getStatus());
    assertFalse(
        claims.finishCanceledExecution(execution, job.getId(), job.getClaimSeq() + 1, startedAt));
    Instant endedAt = startedAt.plusSeconds(20);
    assertTrue(claims.finishCanceledExecution(execution, job.getId(), job.getClaimSeq(), endedAt));
    assertTrue(
        claims.finishCanceledExecution(
            execution, job.getId(), job.getClaimSeq(), endedAt.plusSeconds(10)));
    audit.saveExecution(stale);
    var canceled = history(job);
    assertEquals(ExecutionStatus.CANCELED, canceled.getStatus());
    assertEquals(endedAt, canceled.getEndedAt());
    assertEquals(20_000L, canceled.getDurationMs());
    assertEquals(job.getClaimSeq(), document(execution).getLong(CLAIM_SEQ));
  }

  @Test
  void cancelBeforeExecutionAdmissionLeavesLegacyHistoryUnattributed() {
    var job = store.create(FIXTURE.newPendingJob());
    var legacy = JobExecutionEntity.start(job.getId(), 1, OWNER);
    audit.saveExecution(legacy);
    assertTrue(store.cancelJob(job.getId()));
    assertFalse(
        claims.beginClaimExecution(UUID.randomUUID(), job.getId(), 1L, OWNER, 1, startTime()));
    assertNull(document(legacy.getId()).get(CLAIM_SEQ));
    assertNull(document(legacy.getId()).get(CANCEL_ACCEPTED_AT));
    assertFalse(claims.finishCanceledExecution(legacy.getId(), job.getId(), 1L, startTime()));
  }

  @Test
  void retryHistoryUpdatePreservesExactExecutionIdentity() {
    var job = running(OWNER);
    var startedAt = startTime();
    var execution = begin(job, startedAt);
    var snapshot =
        new FailedExecution(
            execution,
            job.getId(),
            9,
            OTHER,
            startedAt.plusSeconds(1),
            startedAt.plusSeconds(5),
            "retry",
            "the attempt failed");
    assertEquals(
        RetryDisposition.SCHEDULED,
        store
            .retryClaim(
                new ClaimRetry(
                    job.getId(),
                    job.getClaimSeq(),
                    0,
                    false,
                    "retry",
                    Instant.now().plusSeconds(1),
                    snapshot))
            .disposition());
    var saved = history(job);
    assertEquals(ExecutionStatus.FAILED, saved.getStatus());
    assertEquals(OWNER, saved.getNodeId());
    assertEquals(1, saved.getAttempt());
    assertEquals(startedAt, saved.getStartedAt());
    assertEquals(job.getClaimSeq(), document(execution).getLong(CLAIM_SEQ));
  }

  @Test
  void trackedClaimReleaseClosesOnlyTheReleasedClaim() {
    var job = running(OWNER);
    var time = startTime();
    var id = begin(job, time);
    var releaseAt = time.plusSeconds(2);
    var failure =
        new FailedExecution(id, job.getId(), 1, OWNER, time, releaseAt, "circuit", "open", true);

    assertTrue(
        claims.releaseClaimWithFailedExecution(
            failure, "open", releaseAt, job.getAttempts(), job.getClaimSeq()));
    assertEquals(JobStatus.PENDING, store.getJobStatus(job.getId()));
    assertEquals("FAILED", document(id).getString(STATUS));
    assertTrue(store.tryPickUpJob(job.getId(), OTHER));
    var nextClaim = store.findById(job.getId()).orElseThrow();
    var nextId = begin(nextClaim, time.plusSeconds(3));

    assertFalse(
        claims.releaseClaimWithFailedExecution(
            failure, "open", releaseAt, job.getAttempts(), job.getClaimSeq()));

    assertEquals(JobStatus.RUNNING, store.getJobStatus(job.getId()));
    assertEquals("FAILED", document(id).getString(STATUS));
    assertEquals("RUNNING", document(nextId).getString(STATUS));
    assertEquals(2, audit.countExecutionAttempts(job.getId()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void continuationReleasePreservesSuccessfulAuditOnReplay(boolean cancelPending) {
    var job = running(OWNER);
    var time = startTime();
    var id = begin(job, time);
    var releaseAt = time.plusSeconds(2);
    var success = new SucceededExecution(id, job.getId(), releaseAt, 2_000L);

    assertEquals(
        Boolean.TRUE,
        claims
            .releaseClaimWithSucceededExecution(
                success, releaseAt, job.getAttempts(), job.getClaimSeq())
            .orElseThrow());
    assertEquals(JobStatus.PENDING, store.getJobStatus(job.getId()));
    assertEquals("SUCCEEDED", document(id).getString(STATUS));
    UUID nextId = null;
    if (cancelPending) {
      assertTrue(store.cancelJob(job.getId()));
      assertFalse(store.wasCanceledUnderClaim(job.getId(), job.getClaimSeq()));
    } else {
      assertTrue(store.tryPickUpJob(job.getId(), OTHER));
      var nextClaim = store.findById(job.getId()).orElseThrow();
      nextId = begin(nextClaim, time.plusSeconds(3));
    }

    assertEquals(
        Boolean.FALSE,
        claims
            .releaseClaimWithSucceededExecution(
                success, releaseAt, job.getAttempts(), job.getClaimSeq())
            .orElseThrow());
    assertEquals(
        cancelPending ? JobStatus.CANCELED : JobStatus.RUNNING, store.getJobStatus(job.getId()));
    assertEquals("SUCCEEDED", document(id).getString(STATUS));
    if (nextId != null) assertEquals("RUNNING", document(nextId).getString(STATUS));
    assertEquals(cancelPending ? 1 : 2, audit.countExecutionAttempts(job.getId()));
  }

  @Test
  void continuationReleaseRejectsAnExhaustedOrphanWithTheSameLiveClaim() {
    var job = running(OWNER);
    var now = Instant.now();
    var id = begin(job, now.minusSeconds(5));

    var recovery = store.resetOrphanJobsBefore(now.plusSeconds(30), 0, 1);
    assertEquals(1, recovery.exhausted().size());
    assertEquals(job.getId(), recovery.exhausted().get(0).jobId());
    assertEquals("FAILED", document(id).getString(STATUS));
    var before = store.currentClaim(job.getId());
    assertTrue(before.isPresent());
    assertEquals(job.getClaimSeq(), before.orElseThrow().claimSeq());
    assertEquals(JobStatus.RUNNING, store.getJobStatus(job.getId()));

    var success = new SucceededExecution(id, job.getId(), now, 5_000L);
    assertEquals(
        Optional.of(false),
        claims.releaseClaimWithSucceededExecution(
            success, now, job.getAttempts(), job.getClaimSeq()));
    assertEquals(JobStatus.RUNNING, store.getJobStatus(job.getId()));
    assertEquals(before, store.currentClaim(job.getId()));
    assertEquals("FAILED", document(id).getString(STATUS));
  }

  @Test
  void missingContinuationAuditRejectsTrackedReleaseAndStillAllowsPlainRelease() {
    var job = running(OWNER);
    var now = Instant.now();
    var success = new SucceededExecution(UUID.randomUUID(), job.getId(), now, 0);
    assertEquals(
        Optional.of(false),
        claims.releaseClaimWithSucceededExecution(
            success, now, job.getAttempts(), job.getClaimSeq()));
    assertEquals(JobStatus.RUNNING, store.getJobStatus(job.getId()));
    assertTrue(store.releaseClaim(job.getId(), null, now, job.getAttempts(), job.getClaimSeq()));
    assertEquals(JobStatus.PENDING, store.getJobStatus(job.getId()));
    assertEquals(0, audit.countExecutionAttempts(job.getId()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timeoutRetryClosesAnExistingAuditWithoutInsertingAnUnstartedExecution(boolean started) {
    var job = running(OWNER);
    var time = startTime();
    var id = started ? begin(job, time) : UUID.randomUUID();
    var failure =
        new FailedExecution(
            id, job.getId(), 1, OWNER, time, time.plusSeconds(2), "timeout", "expired", true);
    assertEquals(
        RetryDisposition.SCHEDULED,
        store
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
      var saved = history(job);
      assertEquals(ExecutionStatus.FAILED, saved.getStatus());
      assertEquals("timeout", saved.getErrorClass());
      assertEquals(2_000L, saved.getDurationMs());
      assertEquals(job.getClaimSeq(), document(id).getLong(CLAIM_SEQ));
    } else {
      assertFalse(claims.beginClaimExecution(id, job.getId(), job.getClaimSeq(), OWNER, 1, time));
      assertEquals(0, audit.countExecutionAttempts(job.getId()));
    }
  }

  @Test
  void cappedRecoveryPreservesLiveCanceledAuditAndClosesAnAbandonedOwner() {
    var live = running(OWNER);
    var abandoned = running(OTHER);
    var legacyJob = store.create(FIXTURE.newPendingJob());
    var legacy = JobExecutionEntity.start(legacyJob.getId(), 1, OTHER);
    legacy.setStartedAt(startTime());
    audit.saveExecution(legacy);
    var liveExecution = begin(live, startTime());
    begin(abandoned, startTime());
    assertTrue(store.cancelJob(live.getId()));
    assertTrue(store.cancelJob(abandoned.getId()));
    Instant cutoff = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    store.upsertHeartbeat(OWNER, cutoff);
    assertEquals(1, store.closeStaleExecutions(cutoff, 1));
    assertEquals(ExecutionStatus.CANCELED, history(abandoned).getStatus());
    assertTrue(store.findNodeById(OTHER).isEmpty());
    assertEquals(ExecutionStatus.RUNNING, history(live).getStatus());
    assertEquals(ExecutionStatus.RUNNING, history(legacyJob).getStatus());
    assertNotNull(document(liveExecution).getDate(CANCEL_ACCEPTED_AT));
    assertEquals(1, store.closeStaleExecutions(cutoff, 1));
    assertEquals(ExecutionStatus.FAILED, history(legacyJob).getStatus());
    assertEquals(0, store.closeStaleExecutions(cutoff, 1));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void heartbeatBetweenSelectionAndFencePreservesTheExecution(boolean missingOwner) {
    var job = running(OWNER);
    begin(job, startTime());
    assertTrue(store.cancelJob(job.getId()));
    Instant cutoff = Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MILLIS);
    if (!missingOwner) {
      store.upsertHeartbeat(OWNER, cutoff.minusSeconds(1));
    }

    var refreshed = new AtomicBoolean();
    String fenceCommand = missingOwner ? "insert" : "update";
    try {
      assertEquals(
          0,
          FIXTURE.observeCommandEvents(
              event -> {
                if (fenceCommand.equals(event.getCommandName())
                    && "scheduler_node"
                        .equals(event.getCommand().getString(fenceCommand).getValue())
                    && refreshed.compareAndSet(false, true)) {
                  CompletableFuture.runAsync(() -> store.upsertHeartbeat(OWNER, cutoff))
                      .orTimeout(5, TimeUnit.SECONDS)
                      .join();
                }
              },
              () -> store.closeStaleExecutions(cutoff, 1)));
    } catch (RatchetTransientStoreException race) {
      // A first registration may report a duplicate key instead of a retryable write conflict.
      assertTrue(missingOwner, race::toString);
      assertEquals(0, store.closeStaleExecutions(cutoff, 1));
    }
    assertTrue(refreshed.get());
    assertEquals(ExecutionStatus.RUNNING, history(job).getStatus());
  }

  @Test
  void newlyAcceptedCancelWaitsForAnAbandonmentWindow() {
    var job = running(OWNER);
    var execution = begin(job, startTime());
    assertTrue(store.cancelJob(job.getId()));
    Instant acceptedAt = document(execution).getDate(CANCEL_ACCEPTED_AT).toInstant();

    assertEquals(0, store.closeStaleExecutions(acceptedAt, 1));
    assertEquals(ExecutionStatus.RUNNING, history(job).getStatus());
    assertEquals(1, store.closeStaleExecutions(acceptedAt.plusMillis(1), 1));
    var canceled = history(job);
    assertEquals(ExecutionStatus.CANCELED, canceled.getStatus());
    assertFalse(canceled.getEndedAt().isBefore(acceptedAt));
  }

  @Test
  void aNewerClaimResetKeepsAcceptedHistoryForExclusiveSameNodeRecovery() {
    var oldClaim = running(OWNER);
    var startedAt = startTime();
    var oldExecution = begin(oldClaim, startedAt);
    assertTrue(store.cancelJob(oldClaim.getId()));
    var job = store.findById(oldClaim.getId()).orElseThrow();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now());
    store.save(job);
    assertTrue(store.tryPickUpJob(job.getId(), OWNER));
    var newClaim = store.findById(job.getId()).orElseThrow();
    var newExecution = begin(newClaim, startedAt);
    assertTrue(newClaim.getClaimSeq() > oldClaim.getClaimSeq());
    assertEquals(1, store.resetRunningJobs(OWNER));
    assertEquals("RUNNING", document(oldExecution).getString("status"));
    assertEquals("FAILED", document(newExecution).getString("status"));

    Instant endedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    store.upsertHeartbeat(OWNER, endedAt);
    assertEquals(0, claims.closeCanceledExecutionsForNode(OTHER, endedAt, 1));
    assertEquals(0, claims.closeCanceledExecutionsForNode(OWNER, endedAt, 0));
    assertEquals(1, claims.closeCanceledExecutionsForNode(OWNER, endedAt, 1));
    assertEquals(0, claims.closeCanceledExecutionsForNode(OWNER, endedAt.plusSeconds(1), 1));
    assertEquals("CANCELED", document(oldExecution).getString("status"));
    assertEquals(endedAt, document(oldExecution).getDate("ended_at").toInstant());
    assertTrue(
        claims.finishCanceledExecution(
            oldExecution, job.getId(), oldClaim.getClaimSeq(), endedAt.plusSeconds(3)));
  }

  @Test
  void startupCleanupReturnsTheCommittedPageEvenIfMetricsThrows() {
    var job = running(OWNER);
    UUID execution = begin(job, startTime());
    assertTrue(store.cancelJob(job.getId()));
    var metrics = failingStoreMetrics();
    var recoveryStore =
        new MongoJobStoreImpl(
            FIXTURE.database(), FIXTURE::startSession, RatchetOptions.defaults(), metrics);

    assertEquals(
        1, recoveryStore.closeCanceledExecutionsForNode(OWNER, startTime().plusSeconds(4), 1));
    assertEquals("CANCELED", document(execution).getString(STATUS));
    assertEquals(
        0, recoveryStore.closeCanceledExecutionsForNode(OWNER, startTime().plusSeconds(5), 1));
    verify(metrics)
        .storeOperation(
            argThat("mongodb"::equals), argThat("close_canceled_executions_for_node"::equals),
            argThat("closed"::equals), anyLong());
    verify(metrics)
        .storeOperation(
            argThat("mongodb"::equals), argThat("close_canceled_executions_for_node"::equals),
            argThat("miss"::equals), anyLong());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void startupCleanupStillReportsStoreFailuresWhenMetricsThrows(boolean transientFailure) {
    RuntimeException storeFailure =
        transientFailure
            ? new MongoTimeoutException("no connection for startup cleanup")
            : new IllegalStateException("startup store failure");
    var metrics = failingStoreMetrics();
    var recoveryStore =
        new MongoJobStoreImpl(
            FIXTURE.database(),
            () -> {
              throw storeFailure;
            },
            RatchetOptions.defaults(),
            metrics);

    var failure =
        assertThrows(
            RuntimeException.class,
            () -> recoveryStore.closeCanceledExecutionsForNode(OWNER, startTime(), 1));
    if (transientFailure) {
      assertSame(
          storeFailure, assertInstanceOf(RatchetTransientStoreException.class, failure).getCause());
    } else {
      assertSame(storeFailure, failure);
    }
    String outcome = transientFailure ? "transient_failure" : "failure";
    verify(metrics)
        .storeOperation(
            argThat("mongodb"::equals), argThat("close_canceled_executions_for_node"::equals),
            argThat(outcome::equals), anyLong());
  }

  @Test
  void beginClaimReturnsTheCommittedResultEvenIfMetricsThrows() {
    var claim = running(OWNER);
    var execution = UUID.randomUUID();
    var metrics = failingStoreMetrics();
    var auditStore =
        new MongoJobStoreImpl(
            FIXTURE.database(), FIXTURE::startSession, RatchetOptions.defaults(), metrics);

    try {
      assertTrue(
          auditStore.beginClaimExecution(
              execution, claim.getId(), claim.getClaimSeq(), OWNER, 1, startTime()));
    } finally {
      assertEquals("RUNNING", document(execution).getString(STATUS));
    }
    assertFalse(
        auditStore.beginClaimExecution(
            UUID.randomUUID(), claim.getId(), claim.getClaimSeq(), OTHER, 1, startTime()));

    assertEquals(1, audit.countExecutionAttempts(claim.getId()));
    verifyBeginMetric(metrics, "recorded");
    verifyBeginMetric(metrics, "miss");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void beginClaimPreservesStoreFailuresWhenMetricsThrows(boolean transientFailure) {
    RuntimeException storeFailure =
        transientFailure
            ? new MongoTimeoutException("no connection for audit start")
            : new IllegalStateException("audit start failed");
    var metrics = failingStoreMetrics();
    var auditStore =
        new MongoJobStoreImpl(
            FIXTURE.database(),
            () -> {
              throw storeFailure;
            },
            RatchetOptions.defaults(),
            metrics);

    var failure =
        assertThrows(
            RuntimeException.class,
            () ->
                auditStore.beginClaimExecution(
                    UUID.randomUUID(), UUID.randomUUID(), 7L, OWNER, 1, startTime()));
    if (transientFailure) {
      assertSame(
          storeFailure, assertInstanceOf(RatchetTransientStoreException.class, failure).getCause());
    } else {
      assertSame(storeFailure, failure);
    }
    verifyBeginMetric(metrics, transientFailure ? "transient_failure" : "failure");
  }

  private static void verifyBeginMetric(MetricsCollector metrics, String outcome) {
    verify(metrics)
        .storeOperation(
            argThat("mongodb"::equals), argThat("begin_claim_execution"::equals),
            argThat(outcome::equals), anyLong());
  }

  private static MetricsCollector failingStoreMetrics() {
    var metrics = mock(MetricsCollector.class);
    doThrow(new IllegalStateException("store metric rejected"))
        .when(metrics)
        .storeOperation(anyString(), anyString(), anyString(), anyLong());
    return metrics;
  }

  private JobEntity running(String node) {
    var job = store.create(FIXTURE.newPendingJob());
    assertTrue(store.tryPickUpJob(job.getId(), node));
    return store.findById(job.getId()).orElseThrow();
  }

  private UUID begin(JobEntity job, Instant startedAt) {
    UUID execution = UUID.randomUUID();
    assertTrue(
        claims.beginClaimExecution(
            execution, job.getId(), job.getClaimSeq(), job.getPickedBy(), 1, startedAt));
    return execution;
  }

  private static Instant startTime() {
    return Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
  }

  private JobExecutionEntity history(JobEntity job) {
    return audit.findExecutionsByJobId(job.getId(), 1, 0).get(0);
  }

  private static Document document(UUID id) {
    return FIXTURE.database().getCollection("scheduler_job_execution").find(eq(ID, id)).first();
  }

  private static JobCompletionPlan completion(
      JobEntity job, JobStatus status, List<DependencyTransition> dependencies) {
    Instant now = Instant.now();
    return new JobCompletionPlan(
        job.getId(),
        JobStatus.RUNNING,
        status,
        null,
        null,
        "completion",
        1,
        now,
        now,
        0L,
        0L,
        null,
        null,
        dependencies,
        job.getClaimSeq(),
        null,
        List.of(),
        null,
        null);
  }
}
