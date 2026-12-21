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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.tck.util.ConcurrentTestRunner;

/** Base contract tests for {@code BatchStore}, including batch metrics. */
public abstract class AbstractBatchStoreContract implements JobStoreContractFixture {

  private static void assertReducerJsonEquals(String expected, String actual) {
    Object expectedValue = PayloadSerializerHolder.get().deserialize(expected, Object.class);
    Object actualValue = PayloadSerializerHolder.get().deserialize(actual, Object.class);
    assertEquals(expectedValue, actualValue);
  }

  @Test
  void createBatchStoresEverythingOrLeavesEveryWriteToTheCaller() {
    var creation = newBatchCreation();
    var parent = creation.parent();
    if (!batchStore().createBatch(creation)) {
      assertBatchAbsent(creation);
      assertTrue(store().findOriginalJobIdByIdempotencyKey(parent.getIdempotencyKey()).isEmpty());
      return;
    }

    assertEquals(
        JobExecutionType.BATCH_PARENT, store().findById(parent.getId()).orElseThrow().getJobType());
    assertEquals(2, batchStore().findBatchById(parent.getId()).orElseThrow().getTotalItems());
    assertEquals(
        parent.getId(),
        store().findOriginalJobIdByIdempotencyKey(parent.getIdempotencyKey()).orElseThrow());
    for (var child : creation.children()) {
      var saved = store().findById(child.getId()).orElseThrow();
      assertEquals(JobExecutionType.BATCH_CHILD, saved.getJobType());
      assertEquals(parent.getId(), saved.getDependsOn());
    }
    for (var callback : creation.callbacks()) {
      var saved = store().findById(callback.getId()).orElseThrow();
      assertEquals(JobExecutionType.WORKFLOW_BRANCH, saved.getJobType());
      assertEquals(parent.getId(), saved.getDependsOn());
      var condition =
          workflowConditionStore().findConditionById(creation.conditions().get(0).getId());
      assertNotNull(condition);
      assertEquals(parent.getId(), condition.getParentJobId());
      assertEquals(callback.getId(), condition.getChildJobId());
      assertEquals(WorkflowCondition.ConditionType.BATCH_SUCCESS, condition.getConditionType());
    }
  }

  @Test
  void aHeldParentKeyLeavesNoPartOfTheNewBatch() {
    var original = newBatchCreation();
    if (!batchStore().createBatch(original)) {
      assertBatchAbsent(original);
      return;
    }
    var creation = newBatchCreation();
    String key = original.parent().getIdempotencyKey();
    creation.parent().setIdempotencyKey(key);

    assertThrows(DuplicateIdempotencyKeyException.class, () -> batchStore().createBatch(creation));

    assertBatchAbsent(creation);
    assertEquals(
        original.parent().getId(), store().findOriginalJobIdByIdempotencyKey(key).orElseThrow());
  }

  private BatchCreation newBatchCreation() {
    var parent = newBatchParentJob();
    parent.setId(UUID.randomUUID());
    parent.setIdempotencyKey(UUID.randomUUID().toString());
    var batch = new BatchEntity();
    batch.setId(parent.getId());
    batch.setTotalItems(2);
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    batch.setCompletionProcessed(false);
    var children =
        List.of(
            dependentJob(parent, JobExecutionType.BATCH_CHILD),
            dependentJob(parent, JobExecutionType.BATCH_CHILD));
    if (store().capability(WorkflowConditionStore.class).isEmpty()) {
      return new BatchCreation(parent, batch, List.of(), List.of(), children);
    }
    var callback = dependentJob(parent, JobExecutionType.WORKFLOW_BRANCH);
    var condition = new WorkflowConditionEntity();
    condition.setId(UUID.randomUUID());
    condition.setCreatedAt(Instant.now());
    condition.setParentJobId(parent.getId());
    condition.setChildJobId(callback.getId());
    condition.setConditionType(WorkflowCondition.ConditionType.BATCH_SUCCESS);
    condition.setConditionPriority(0);
    condition.setDefinitionOrder(0);
    return new BatchCreation(parent, batch, List.of(callback), List.of(condition), children);
  }

  private JobEntity dependentJob(JobEntity parent, JobExecutionType type) {
    var job = newPendingJob();
    job.setId(UUID.randomUUID());
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setJobType(type);
    job.setDependsOn(parent.getId());
    return job;
  }

  private void assertBatchAbsent(BatchCreation creation) {
    assertTrue(store().findById(creation.parent().getId()).isEmpty());
    assertTrue(batchStore().findBatchById(creation.parent().getId()).isEmpty());
    for (var child : creation.children()) {
      assertTrue(store().findById(child.getId()).isEmpty());
      assertTrue(store().findOriginalJobIdByIdempotencyKey(child.getIdempotencyKey()).isEmpty());
    }
    for (var callback : creation.callbacks()) {
      assertTrue(store().findById(callback.getId()).isEmpty());
      assertTrue(store().findOriginalJobIdByIdempotencyKey(callback.getIdempotencyKey()).isEmpty());
    }
    for (var condition : creation.conditions()) {
      assertNull(workflowConditionStore().findConditionById(condition.getId()));
    }
  }

  @Test
  void reducerAndFoldClaimRoundTrip() {
    var parent = persist(newBatchParentJob());
    var batch = persistBatch(parent.getId(), 2);
    String reducer = "{\"combiner\":{},\"identity\":0,\"type\":\"java.lang.Long\"}";
    batch.setReducer(reducer);
    batchStore().saveBatch(batch);
    assertReducerJsonEquals(
        reducer, batchStore().findBatchById(parent.getId()).orElseThrow().getReducer());
    Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    assertTrue(batchStore().claimFold(parent.getId(), now, now.minusSeconds(300)));
    assertFalse(batchStore().claimFold(parent.getId(), now.plusSeconds(1), now.minusSeconds(300)));
    assertEquals(now, batchStore().findBatchById(parent.getId()).orElseThrow().getFoldClaimedAt());
    assertTrue(batchStore().claimFold(parent.getId(), now.plusSeconds(600), now.plusSeconds(300)));
    batchStore().closeBatch(parent.getId());
    assertFalse(
        batchStore().claimFold(parent.getId(), now.plusSeconds(1200), now.plusSeconds(900)));
  }

  @Test
  void succeededPartialResultsArePagedOrderedAndFiltered() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 4);
    List<UUID> succeeded = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      var child = cascadeChild(parent.getId(), JobStatus.PENDING);
      assertTrue(store().tryPickUpJob(child.getId(), "result-worker"));
      Instant now = Instant.now();
      assertTrue(store().markJobSucceeded(child.getId(), "42", "java.lang.Long", now, now, 0L, 0L));
      succeeded.add(child.getId());
    }
    cascadeChild(parent.getId(), JobStatus.PENDING);
    var callback = newPendingJob();
    callback.setDependsOn(parent.getId());
    callback.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    callback = persist(callback);
    assertTrue(store().tryPickUpJob(callback.getId(), "result-worker"));
    Instant now = Instant.now();
    assertTrue(
        store().markJobSucceeded(callback.getId(), "99", "java.lang.Long", now, now, 0L, 0L));
    var other = persist(newBatchParentJob());
    persistBatch(other.getId(), 1);
    cascadeChild(other.getId(), JobStatus.PENDING);
    succeeded.sort(UUID::compareTo);
    var first = batchStore().findSucceededChildResults(parent.getId(), null, 2);
    assertEquals(succeeded.subList(0, 2), first.stream().map(ChildResult::jobId).toList());
    assertEquals("42", first.get(0).jobResult());
    assertEquals("java.lang.Long", first.get(0).resultType());
    var second = batchStore().findSucceededChildResults(parent.getId(), first.get(1).jobId(), 2);
    assertEquals(List.of(succeeded.get(2)), second.stream().map(ChildResult::jobId).toList());
    assertTrue(
        batchStore().findSucceededChildResults(parent.getId(), succeeded.get(2), 2).isEmpty());
  }

  @Test
  void unfinishedReducerPartialsAreExcludedFromBothArchiveQueries() {
    var parent = persist(newBatchParentJob());
    var batch = persistBatch(parent.getId(), 1);
    batch.setReducer("{}");
    batchStore().saveBatch(batch);
    var child = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().tryPickUpJob(child.getId(), "result-worker"));
    Instant now = Instant.now();
    assertTrue(store().markJobSucceeded(child.getId(), "42", "java.lang.Long", now, now, 0L, 0L));
    Instant cutoff = now.plusSeconds(3600);
    long before = archiveStore().countJobsForArchiving(cutoff);
    assertTrue(
        archiveStore().findJobIdsForArchiving(cutoff, 100).stream()
            .noneMatch(child.getId()::equals));
    batchStore().closeBatch(parent.getId());
    assertEquals(before + 1, archiveStore().countJobsForArchiving(cutoff));
    assertTrue(
        archiveStore().findJobIdsForArchiving(cutoff, 100).stream()
            .anyMatch(child.getId()::equals));
  }

  /** Verifies strict fold ownership against the physical timestamp on a stock SQL fixture. */
  protected final void assertSqlFoldClaimCutoffs(
      JpaContainerFixture fixture, ChronoUnit precision, Function<UUID, Object> encodeId)
      throws SQLException {
    Instant stored = Instant.parse("2020-01-02T03:04:05.123456Z").truncatedTo(precision);
    Instant now = stored.plusSeconds(60);
    long tick = precision.getDuration().toNanos();
    for (long offset : new long[] {-tick, -1, 0, 1, 499, 500, tick - 1, tick}) {
      UUID batchId = persist(newBatchParentJob()).getId();
      persistBatch(batchId, 1);
      assertSqlFoldClaim(fixture, batchId, stored, stored, true);
      assertEquals(stored, readSqlFoldClaim(fixture, batchId, encodeId));

      Instant cutoff = stored.plusNanos(offset);
      boolean stale = offset > 0;
      assertAll(
          "fold cutoff " + offset + "ns from the stored timestamp",
          () -> assertSqlFoldClaim(fixture, batchId, now, cutoff, stale),
          () -> assertEquals(stale ? now : stored, readSqlFoldClaim(fixture, batchId, encodeId)));
    }

    Instant claimedAt = stored.truncatedTo(ChronoUnit.MILLIS);
    Instant renewal = claimedAt.plusSeconds(60);
    UUID batchId = persist(newBatchParentJob()).getId();
    persistBatch(batchId, 1);
    assertSqlFoldClaim(fixture, batchId, claimedAt, claimedAt, true);
    assertSqlFoldClaim(fixture, batchId, renewal, claimedAt.plusMillis(1), true);
    assertSqlFoldClaim(fixture, batchId, renewal.plusSeconds(1), claimedAt.plusMillis(1), false);
    assertEquals(renewal, readSqlFoldClaim(fixture, batchId, encodeId));

    batchStore().closeBatch(batchId);
    assertSqlFoldClaim(fixture, batchId, renewal.plusSeconds(2), renewal.plusMillis(1), false);
    assertEquals(renewal, readSqlFoldClaim(fixture, batchId, encodeId));
    assertSqlFoldClaim(fixture, new UUID(0, Long.MAX_VALUE), renewal, renewal, false);
  }

  private void assertSqlFoldClaim(
      JpaContainerFixture fixture, UUID batchId, Instant now, Instant cutoff, boolean expected) {
    var affected = new ArrayList<Integer>();
    fixture.observeNativeQueries(
        (sql, event) -> {
          if (sql.contains("SET fold_claimed_at")
              && event.completed()
              && event.operation().equals("executeUpdate")) {
            affected.add(((Number) event.result()).intValue());
          }
        });
    boolean claimed;
    try {
      claimed = batchStore().claimFold(batchId, now, cutoff);
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
    }
    assertAll(
        () -> assertEquals(expected, claimed, "claim result"),
        () -> assertEquals(List.of(expected ? 1 : 0), affected, "affected rows"));
  }

  private static Instant readSqlFoldClaim(
      JpaContainerFixture fixture, UUID batchId, Function<UUID, Object> encodeId)
      throws SQLException {
    try (var connection = fixture.openConnection();
        var statement =
            connection.prepareStatement(
                "SELECT fold_claimed_at FROM scheduler_batch WHERE batch_id = ?")) {
      Object id = encodeId.apply(batchId);
      if (id instanceof byte[] bytes) {
        statement.setBytes(1, bytes);
      } else {
        statement.setObject(1, id);
      }
      try (var rows = statement.executeQuery()) {
        assertTrue(rows.next());
        var utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        return rows.getTimestamp(1, utc).toInstant();
      }
    }
  }

  @BeforeEach
  @AfterEach
  void cleanupBatchFixture() {
    cleanupStore();
  }

  @Test
  void cancelBatchChildrenOnlyCancelsEligibleChildrenAndReleasesReservations() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 6);
    var pending = cascadeChild(parent.getId(), JobStatus.PENDING);
    var paused = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().transitionToPaused(paused.getId(), JobStatus.PENDING));
    var waiting = cascadeChild(parent.getId(), JobStatus.WAITING);
    var running = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(
        store().compareAndSwapStatus(running.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    var terminal = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().cancelJob(terminal.getId()));
    var otherParent = persist(newBatchParentJob());
    persistBatch(otherParent.getId(), 1);
    var other = cascadeChild(otherParent.getId(), JobStatus.PENDING);
    var callback = newPendingJob();
    callback.setDependsOn(parent.getId());
    callback.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    callback = persist(callback);
    int failures = batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems();

    assertEquals(3, batchStore().cancelBatchChildren(parent.getId()));
    for (JobEntity child : List.of(pending, paused, waiting)) {
      assertEquals(JobStatus.CANCELED, store().getJobStatus(child.getId()));
      assertFalse(store().wasCanceledUnderClaim(child.getId(), 1));
      assertFalse(store().tryPickUpJob(child.getId(), "cascade-worker"));
      assertTrue(store().findBusinessKeyHolder(child.getBusinessKey()).isEmpty());
      var replacement = newPendingJob();
      replacement.setBusinessKey(child.getBusinessKey());
      assertDoesNotThrow(() -> persist(replacement));
    }
    assertEquals(JobStatus.RUNNING, store().getJobStatus(running.getId()));
    assertEquals(JobStatus.CANCELED, store().getJobStatus(terminal.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(other.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(callback.getId()));
    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(failures + 3, batch.getFailedItems());
    assertFalse(batch.getCompletionProcessed());
    assertEquals(0, batchStore().cancelBatchChildren(parent.getId()));
    assertEquals(
        failures + 3, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void pauseResumeAndCancelBatchChildrenDrainMultipleChunks() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1_001);
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < 1_001; i++) {
      ids.add(cascadeChild(parent.getId(), JobStatus.PENDING).getId());
    }
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1_001, batchStore().pauseBatchChildren(parent.getId()));
    for (UUID id : ids) {
      assertEquals(JobStatus.PAUSED, store().getJobStatus(id));
    }
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1_001, batchStore().resumeBatchChildren(parent.getId()));
    for (UUID id : ids) {
      assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    }
    assertTrue(store().cancelJob(parent.getId()));
    assertEquals(1_001, batchStore().cancelBatchChildren(parent.getId()));
    for (UUID id : ids) {
      assertEquals(JobStatus.CANCELED, store().getJobStatus(id));
    }
    assertEquals(1_001, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void pauseResumeAndCancelIncludeNilChildId() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 4);
    var nil = newPendingJob();
    nil.setId(new UUID(0L, 0L));
    nil.setDependsOn(parent.getId());
    nil.setJobType(JobExecutionType.BATCH_CHILD);
    // save() treats a job with an id as an update; bulkInsert keeps a caller-supplied id.
    store().bulkInsert(List.of(nil));
    for (int i = 0; i < 3; i++) cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(4, batchStore().pauseBatchChildren(parent.getId()));
    assertEquals(JobStatus.PAUSED, store().getJobStatus(nil.getId()));
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(4, batchStore().resumeBatchChildren(parent.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(nil.getId()));
    assertTrue(store().cancelJob(parent.getId()));
    assertEquals(4, batchStore().cancelBatchChildren(parent.getId()));
    assertEquals(JobStatus.CANCELED, store().getJobStatus(nil.getId()));
    assertEquals(4, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void pauseAndResumeBatchChildrenRestoresSourceStatusesAndSkipsRunning() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 4);
    var pending = cascadeChild(parent.getId(), JobStatus.PENDING);
    var individuallyPaused = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().transitionToPaused(individuallyPaused.getId(), JobStatus.PENDING));
    var running = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(
        store().compareAndSwapStatus(running.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    var waiting = cascadeChild(parent.getId(), JobStatus.WAITING);
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().pauseBatchChildren(parent.getId()));
    assertEquals(JobStatus.PAUSED, store().getJobStatus(pending.getId()));
    assertEquals(
        JobStatus.PENDING, store().findById(pending.getId()).orElseThrow().getPausedFromStatus());
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(2, batchStore().resumeBatchChildren(parent.getId()));
    for (JobEntity child : List.of(pending, individuallyPaused)) {
      var reloaded = store().findById(child.getId()).orElseThrow();
      assertEquals(JobStatus.PENDING, reloaded.getStatus());
      assertNull(reloaded.getPausedFromStatus());
    }
    assertEquals(JobStatus.RUNNING, store().getJobStatus(running.getId()));
    assertEquals(JobStatus.WAITING, store().getJobStatus(waiting.getId()));
    assertEquals(0, batchStore().resumeBatchChildren(parent.getId()));
    assertEquals(0, batchStore().findBatchById(parent.getId()).orElseThrow().getFailedItems());
  }

  @Test
  void repairSweepsRequireExpectedParentStatus() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    var child = cascadeChild(parent.getId(), JobStatus.PENDING);

    // A delayed pause sweep must not run after resume has made the parent PENDING.
    assertEquals(0, batchStore().pauseBatchChildren(parent.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(child.getId()));
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().pauseBatchChildren(parent.getId()));
    // A delayed resume sweep must not run after another pause has won.
    assertEquals(0, batchStore().resumeBatchChildren(parent.getId()));
    assertEquals(JobStatus.PAUSED, store().getJobStatus(child.getId()));
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().resumeBatchChildren(parent.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(child.getId()));
  }

  @Test
  void closeBatchPreservesFailuresAndRemovesItFromRecovery() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);
    batchStore().incrementFailedAtomic(parent.getId());
    batchStore().incrementCompletedAtomic(parent.getId());
    batchStore().closeBatch(parent.getId());
    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(1, batch.getFailedItems());
    assertEquals(1, batch.getCompletedItems());
    assertTrue(batch.getCompletionProcessed());
    assertFalse(batchStore().findRecoverableBatchIds(null, 100).contains(parent.getId()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(parent.getId()));
  }

  private JobEntity cascadeChild(UUID batchId, JobStatus status) {
    var child = newPendingJob();
    child.setDependsOn(batchId);
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setBusinessKey("cascade-" + UUID.randomUUID());
    child.setStatus(status);
    if (status == JobStatus.WAITING) {
      child.setSignalKey("cascade-signal-" + UUID.randomUUID());
    }
    return persist(child);
  }

  @Test
  void saveBatch_roundTripsLargeMultibyteProgressHook() {
    String value = "é".repeat(128 * 1024);
    var parent = persist(newBatchParentJob());
    var batch = new BatchEntity();
    batch.setId(parent.getId());
    batch.setTotalItems(3);
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    batch.setCompletionProcessed(false);
    JobPayload hook =
        new JobPayload(
            "java.lang.String",
            "valueOf",
            "(Ljava/lang/Object;)Ljava/lang/String;",
            true,
            List.of(value),
            null);
    batch.setProgressHook(hook);
    batchStore().saveBatch(batch);
    assertEquals(hook, batchStore().findBatchById(parent.getId()).orElseThrow().getProgressHook());
    batch.setProgressHook(hook);
    batchStore().saveBatch(batch);
    assertEquals(hook, batchStore().findBatchById(parent.getId()).orElseThrow().getProgressHook());
    batch.setProgressHook(null);
    batchStore().saveBatch(batch);
    assertNull(batchStore().findBatchById(parent.getId()).orElseThrow().getProgressHook());
  }

  @Test
  void incrementCompletedAtomic_returnsUpdatedSnapshot() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);

    var progress = batchStore().incrementCompletedAtomic(parent.getId());

    assertEquals(2, progress.totalItems());
    assertEquals(1, progress.completedItems());
    assertEquals(0, progress.failedItems());
  }

  @Test
  void markJobSucceededAndUpdateBatch_updatesJobAndBatchAtomically() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Instant start = Instant.now().minusSeconds(5);
    Instant end = Instant.now();
    boolean marked =
        store()
            .markJobSucceededAndUpdateBatch(
                saved.getId(),
                "{\"ok\":true}",
                "java.lang.String",
                start,
                end,
                5000L,
                100L,
                parent.getId());

    assertTrue(marked, "markJobSucceededAndUpdateBatch should return true for a running job");
    // Job-side transition is verified through the mandatory core read, so the atomic terminal
    // move is pinned regardless of how the batch counters are exposed.
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, reloaded.getStatus());
    assertNotNull(reloaded.getJobResult(), "Result JSON should be persisted");
    // Batch-side increment is the capability-specific half, asserted through the batch view.
    assertEquals(1, batchStore().findBatchById(parent.getId()).orElseThrow().getCompletedItems());
  }

  @Test
  void findRecoverableBatchIds_pagesThroughOnlyUnprocessedFinishedBatches() {
    Set<UUID> finished = new HashSet<>();
    for (int i = 0; i < 5; i++) {
      UUID id = persist(newBatchParentJob()).getId();
      persistBatch(id, 1);
      batchStore().incrementCompletedAtomic(id);
      finished.add(id);
    }
    UUID open = persist(newBatchParentJob()).getId();
    UUID unfinished = persist(newBatchParentJob()).getId();
    UUID processed = persist(newBatchParentJob()).getId();
    persistBatch(open, BatchEntity.OPEN_TOTAL_ITEMS);
    persistBatch(unfinished, 2);
    batchStore().incrementFailedAtomic(unfinished);
    persistBatch(processed, 1);
    batchStore().incrementCompletedAtomic(processed);
    assertTrue(batchStore().markBatchCompleteIfReady(processed));

    Set<UUID> created = new HashSet<>(finished);
    created.addAll(List.of(open, unfinished, processed));
    for (int limit : List.of(1, 2)) {
      Set<UUID> seen =
          readBatchPages(after -> batchStore().findRecoverableBatchIds(after, limit), limit);
      seen.retainAll(created);
      assertEquals(finished, seen);
    }
  }

  protected static Set<UUID> readBatchPages(Function<UUID, List<UUID>> query, int limit) {
    Set<UUID> seen = new HashSet<>();
    UUID after = null;
    while (true) {
      List<UUID> page = query.apply(after);
      if (page.isEmpty()) return seen;
      assertTrue(page.size() <= limit);
      for (UUID id : page) {
        assertTrue(seen.add(id), "Repeated batch id " + id);
        after = id;
      }
    }
  }

  @Test
  void findRecoverableBatchIds_exposesUnprocessedCompletedBatches() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    batchStore().incrementCompletedAtomic(parent.getId());
    batchStore().incrementCompletedAtomic(parent.getId());

    List<UUID> recoverable = batchStore().findRecoverableBatchIds(null, 10);

    assertTrue(
        recoverable.contains(parent.getId()),
        "Completed batch should be visible to recovery before completion is marked");
    assertTrue(batchStore().markBatchCompleteIfReady(parent.getId()));
    assertEquals(
        Boolean.TRUE,
        batchStore().findBatchById(parent.getId()).orElseThrow().getCompletionProcessed());
  }

  @Test
  void markBatchCompleteIfReady_isIdempotent_andLeavesRecoverableSet() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    batchStore().incrementCompletedAtomic(parent.getId());
    batchStore().incrementCompletedAtomic(parent.getId());

    // First finalization wins and flips completion_processed -> TRUE.
    assertTrue(batchStore().markBatchCompleteIfReady(parent.getId()));

    // A second call — from the recovery sweep on another node, or a redelivered child completion —
    // must no-op. The completion_processed = FALSE guard is the only thing stopping a duplicate
    // BatchCompletedEvent / parent-terminal transition across nodes.
    assertFalse(
        batchStore().markBatchCompleteIfReady(parent.getId()),
        "Second markBatchCompleteIfReady must no-op once completion is processed");
    assertFalse(
        batchStore().findRecoverableBatchIds(null, 10).contains(parent.getId()),
        "Finalized batch must leave the recoverable set so recovery cannot re-finalize it");
  }

  @Test
  void incrementFailedAtomic_returnsUpdatedSnapshot() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);

    var progress = batchStore().incrementFailedAtomic(parent.getId());

    assertEquals(2, progress.totalItems());
    assertEquals(0, progress.completedItems());
    assertEquals(1, progress.failedItems());
  }

  @Test
  void incrementCompletedAtomic_unknownBatch_throwsIllegalStateException() {
    assertThrows(
        IllegalStateException.class,
        () -> batchStore().incrementCompletedAtomic(new UUID(0L, Long.MAX_VALUE)),
        "Missing batch increments should fail with the BatchStore contract exception");
  }

  @Test
  void incrementCompletedAtomic_concurrent_allCountsCaptured() {
    int threadCount = 10;
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), threadCount);

    Runnable[] tasks = new Runnable[threadCount];
    for (int i = 0; i < threadCount; i++) {
      tasks[i] = () -> batchStore().incrementCompletedAtomic(parent.getId());
    }
    ConcurrentTestRunner.runAll(Duration.ofSeconds(10), tasks);

    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(
        threadCount,
        batch.getCompletedItems(),
        "All concurrent increments must be captured — server-side atomicity required");
  }

  @Test
  void markBatchCompleteIfReady_returnsFalseWhenIncomplete() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);
    batchStore().incrementCompletedAtomic(parent.getId());

    boolean ready = batchStore().markBatchCompleteIfReady(parent.getId());

    assertFalse(ready, "markBatchCompleteIfReady should return false when batch is not complete");
  }

  @Test
  void findBatchById_unknownId_returnsEmpty() {
    var result = batchStore().findBatchById(new UUID(0L, Long.MAX_VALUE));

    assertTrue(result.isEmpty(), "findBatchById with unknown ID should return empty");
  }

  @Test
  void openBatch_isNeverReadyWhileItsChildrenFinish() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    assertTrue(batchStore().findBatchById(parent.getId()).orElseThrow().isOpen());

    // The scan must not see the batch before a child has finished, or after one has.
    assertFalse(batchStore().findRecoverableBatchIds(null, 10).contains(parent.getId()));
    batchStore().incrementCompletedAtomic(parent.getId());
    batchStore().incrementFailedAtomic(parent.getId());

    assertFalse(
        batchStore().markBatchCompleteIfReady(parent.getId()),
        "A batch that is still open must not complete");
    assertFalse(
        batchStore().findRecoverableBatchIds(null, 10).contains(parent.getId()),
        "Recovery must leave an open batch alone");
    assertEquals(
        Boolean.FALSE,
        batchStore().findBatchById(parent.getId()).orElseThrow().getCompletionProcessed());
  }

  @Test
  void updateBatchTotalItems_sealsAnOpenBatchAndKeepsTheCounts() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    batchStore().incrementCompletedAtomic(parent.getId());

    assertTrue(batchStore().updateBatchTotalItems(parent.getId(), 2));

    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertFalse(batch.isOpen());
    assertEquals(2, batch.getTotalItems());
    assertEquals(1, batch.getCompletedItems());
    assertFalse(batchStore().markBatchCompleteIfReady(parent.getId()), "One child is unfinished");
    batchStore().incrementCompletedAtomic(parent.getId());
    assertTrue(batchStore().markBatchCompleteIfReady(parent.getId()));
  }

  @Test
  void updateBatchTotalItems_whenEveryChildHasFinished_makesTheBatchReady() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    batchStore().incrementCompletedAtomic(parent.getId());
    batchStore().incrementFailedAtomic(parent.getId());

    assertTrue(batchStore().updateBatchTotalItems(parent.getId(), 2));

    assertEquals(
        Boolean.FALSE,
        batchStore().findBatchById(parent.getId()).orElseThrow().getCompletionProcessed(),
        "The seal itself completes nothing");
    assertTrue(batchStore().findRecoverableBatchIds(null, 10).contains(parent.getId()));
    assertTrue(batchStore().markBatchCompleteIfReady(parent.getId()));
  }

  @Test
  void updateBatchTotalItems_worksOnceAndOnlyOnAnOpenBatch() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    var fixed = persist(newBatchParentJob());
    persistBatch(fixed.getId(), 5);

    assertTrue(batchStore().updateBatchTotalItems(parent.getId(), 3));
    assertFalse(batchStore().updateBatchTotalItems(parent.getId(), 4), "Already sealed");
    assertFalse(batchStore().updateBatchTotalItems(parent.getId(), 3), "Same total again");
    assertFalse(batchStore().updateBatchTotalItems(fixed.getId(), 10), "Never open");
    assertFalse(batchStore().updateBatchTotalItems(new UUID(0L, Long.MAX_VALUE), 1), "Unknown");

    assertEquals(3, batchStore().findBatchById(parent.getId()).orElseThrow().getTotalItems());
    assertEquals(5, batchStore().findBatchById(fixed.getId()).orElseThrow().getTotalItems());
  }

  @Test
  void openBatchThatIsCancelledPartWay_isClosedAndNeverBecomesReady() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    batchStore().incrementCompletedAtomic(parent.getId());
    var unfinished = cascadeChild(parent.getId(), JobStatus.PENDING);

    assertEquals(1, batchStore().cancelBatchChildren(parent.getId()));
    batchStore().closeBatch(parent.getId());

    assertEquals(JobStatus.CANCELED, store().getJobStatus(unfinished.getId()));
    var batch = batchStore().findBatchById(parent.getId()).orElseThrow();
    assertEquals(1, batch.getCompletedItems());
    assertEquals(1, batch.getFailedItems());
    assertFalse(batchStore().findRecoverableBatchIds(null, 10).contains(parent.getId()));
    assertFalse(batchStore().markBatchCompleteIfReady(parent.getId()));
  }

  @Test
  void saveBatchMetrics_andFindByBatchId() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);

    BatchMetricsEntity metrics = new BatchMetricsEntity();
    metrics.setBatchId(parent.getId());
    metrics.setChildCount(0);
    metrics.setSuccessCount(0);
    metrics.setFailureCount(0);
    metrics.setStartedAt(Instant.now());

    batchStore().saveBatchMetrics(metrics);

    var found = batchStore().findBatchMetrics(parent.getId());
    assertTrue(found.isPresent(), "findBatchMetrics should return the persisted metrics");
    assertEquals(parent.getId(), found.get().getBatchId());
  }

  @Test
  void addChildExecutionTime_accumulates() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);

    BatchMetricsEntity metrics = new BatchMetricsEntity();
    metrics.setBatchId(parent.getId());
    metrics.setChildCount(0);
    metrics.setSuccessCount(0);
    metrics.setFailureCount(0);
    metrics.setStartedAt(Instant.now());

    batchStore().saveBatchMetrics(metrics);

    batchStore().addChildExecutionTime(parent.getId(), 100L);
    batchStore().addChildExecutionTime(parent.getId(), 250L);

    var found = batchStore().findBatchMetrics(parent.getId());
    assertTrue(found.isPresent(), "Metrics should still exist after adding execution times");
    assertEquals(
        350L,
        found.get().getChildExecutionMs(),
        "childExecutionMs should accumulate both additions");
  }

  @Test
  void findBatchMetrics_unknownBatch_returnsEmpty() {
    var result = batchStore().findBatchMetrics(new UUID(0L, Long.MAX_VALUE));

    assertTrue(result.isEmpty(), "findBatchMetrics for unknown batch should return empty");
  }

  @Test
  void finalizeBatchMetrics_setsCompletionFields() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    batchStore().saveBatchMetrics(metrics);

    batchStore().finalizeBatchMetrics(parent.getId());

    var found = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertNotNull(found.getCompletedAt(), "finalizeBatchMetrics should set completedAt");
  }

  @Test
  void finalizeBatchMetrics_preservesSubSecondPrecision() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    metrics.setStartedAt(Instant.now().minusMillis(1_500));
    batchStore().saveBatchMetrics(metrics);
    batchStore().addChildExecutionTime(parent.getId(), 250L);

    batchStore().finalizeBatchMetrics(parent.getId());

    var found = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertTrue(
        found.getTotalDurationMs() >= 1_200L,
        "finalizeBatchMetrics should preserve elapsed milliseconds, not truncate to seconds");
    assertEquals(
        found.getTotalDurationMs() - 250L,
        found.getOverheadMs(),
        "overheadMs should be totalDurationMs minus accumulated child execution time");
  }

  @Test
  void finalizeBatchMetrics_isIdempotent() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 1);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    metrics.setStartedAt(Instant.now().minusSeconds(5));
    batchStore().saveBatchMetrics(metrics);
    batchStore().addChildExecutionTime(parent.getId(), 100L);

    batchStore().finalizeBatchMetrics(parent.getId());
    var first = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    Instant completedAt = first.getCompletedAt();
    Long totalDurationMs = first.getTotalDurationMs();
    Long overheadMs = first.getOverheadMs();
    assertNotNull(completedAt, "first finalize must record completedAt");

    // Mutate an input that feeds overheadMs (overhead = totalDuration - childExecutionMs) BETWEEN
    // the two finalize calls. A store that re-derives on the second finalize would recompute a
    // smaller overhead from the now-larger childExecutionMs; a store that honors idempotency leaves
    // every finalized field at its first-call value. This catches a rewrite without depending on
    // clock resolution, so a second-truncating store cannot hide the regression behind a rounded
    // timestamp.
    batchStore().addChildExecutionTime(parent.getId(), 500L);
    batchStore().finalizeBatchMetrics(parent.getId());

    var second = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertEquals(completedAt, second.getCompletedAt(), "completedAt should not be rewritten");
    assertEquals(
        totalDurationMs, second.getTotalDurationMs(), "totalDurationMs should not be rewritten");
    assertEquals(
        overheadMs,
        second.getOverheadMs(),
        "overheadMs must stay sticky even after childExecutionMs changes between finalize calls");
  }

  @Test
  void finalizeBatchMetrics_unknownBatch_isNoOp() {
    assertDoesNotThrow(
        () -> batchStore().finalizeBatchMetrics(new UUID(0L, Long.MAX_VALUE)),
        "finalizeBatchMetrics for unknown batch should not throw");
  }

  @Test
  void updateBatchMetricsChildCount_updatesCount() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 5);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    batchStore().saveBatchMetrics(metrics);

    batchStore().updateBatchMetricsChildCount(parent.getId(), 5);

    var found = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertEquals(5, found.getChildCount(), "childCount should be updated");
  }

  @Test
  void addChildExecutionTime_concurrent_allTimesAccumulated() {
    int threadCount = 10;
    long timePerThread = 100L;
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), threadCount);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    batchStore().saveBatchMetrics(metrics);

    Runnable[] tasks = new Runnable[threadCount];
    for (int i = 0; i < threadCount; i++) {
      tasks[i] = () -> batchStore().addChildExecutionTime(parent.getId(), timePerThread);
    }
    ConcurrentTestRunner.runAll(Duration.ofSeconds(10), tasks);

    var found = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertEquals(
        threadCount * timePerThread,
        found.getChildExecutionMs(),
        "All concurrent time additions must be captured — server-side atomicity required");
  }

  @Test
  void saveBatchMetrics_idempotentOnDuplicate() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 3);

    BatchMetricsEntity metrics = newMetrics(parent.getId());
    batchStore().saveBatchMetrics(metrics);
    batchStore().addChildExecutionTime(parent.getId(), 500L);

    // Second save should not lose accumulated data
    var existing = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    batchStore().saveBatchMetrics(existing);

    var found = batchStore().findBatchMetrics(parent.getId()).orElseThrow();
    assertEquals(
        500L, found.getChildExecutionMs(), "Second save should not reset accumulated data");
  }

  @Test
  void addChildExecutionTime_unknownBatch_isNoOp() {
    assertDoesNotThrow(
        () -> batchStore().addChildExecutionTime(new UUID(0L, Long.MAX_VALUE), 100L),
        "addChildExecutionTime for unknown batch should not throw");
  }

  @Test
  void pauseBatchChildrenRejectsStaleSave() {
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = cascadeChild(parent.getId(), JobStatus.PENDING);
    JobEntity stale = store().findById(child.getId()).orElseThrow();
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().pauseBatchChildren(parent.getId()));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.PAUSED, store().getJobStatus(child.getId()));
  }

  @Test
  void resumeBatchChildrenRejectsStaleSave() {
    JobEntity parent = persist(newBatchParentJob());
    JobEntity child = cascadeChild(parent.getId(), JobStatus.PENDING);
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().pauseBatchChildren(parent.getId()));
    JobEntity stale = store().findById(child.getId()).orElseThrow();
    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().resumeBatchChildren(parent.getId()));
    assertStaleSaveRejected(stale);
    assertEquals(JobStatus.PENDING, store().getJobStatus(child.getId()));
  }

  private BatchMetricsEntity newMetrics(UUID batchId) {
    BatchMetricsEntity metrics = new BatchMetricsEntity();
    metrics.setBatchId(batchId);
    metrics.setChildCount(0);
    metrics.setSuccessCount(0);
    metrics.setFailureCount(0);
    metrics.setStartedAt(Instant.now());
    return metrics;
  }

  @Test
  void abandonedBatch_cannotBeSealedOrCompleted() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, BatchEntity.ABANDONED_TOTAL_ITEMS);
    assertTrue(batchStore().findBatchById(id).orElseThrow().isOpen());
    assertFalse(batchStore().updateBatchTotalItems(id, 0));
    assertFalse(batchStore().markBatchCompleteIfReady(id));
    assertFalse(batchStore().findRecoverableBatchIds(null, 10).contains(id));
  }
}
