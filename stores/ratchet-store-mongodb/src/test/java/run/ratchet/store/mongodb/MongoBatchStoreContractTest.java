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
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PAUSED_FROM_STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractBatchStoreContract;

/** MongoDB contract test for {@code BatchStore} operations. */
class MongoBatchStoreContractTest extends AbstractBatchStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @Test
  void cancelledOpenBatchIsRepairableUntilClosed() {
    var cancelled = persist(newBatchParentJob());
    persistBatch(cancelled.getId(), 4);
    var active = persist(newBatchParentJob());
    persistBatch(active.getId(), 4);
    assertTrue(store().cancelJob(cancelled.getId()));
    assertEquals(List.of(cancelled.getId()), batchStore().findCancelledOpenBatchIds(null, 1));
    assertEquals(JobStatus.PENDING, store().getJobStatus(active.getId()));
    batchStore().closeBatch(cancelled.getId());
    assertTrue(batchStore().findCancelledOpenBatchIds(null, 100).isEmpty());
  }

  @Test
  void pagesThroughCancelledOpenBatchesOnly() {
    UUID first = openBatch();
    UUID active = openBatch();
    UUID second = openBatch();
    UUID closed = openBatch();
    UUID third = openBatch();
    for (UUID id : List.of(first, second, closed, third)) assertTrue(store().cancelJob(id));
    batchStore().closeBatch(closed);

    Set<UUID> seen = readBatchPages(after -> batchStore().findCancelledOpenBatchIds(after, 1), 1);
    seen.retainAll(Set.of(first, active, second, closed, third));
    assertEquals(Set.of(first, second, third), seen);
  }

  @Test
  void resumeLeavesAChildPausedFromAnUnknownStatusPaused() {
    var parent = persist(newBatchParentJob());
    persistBatch(parent.getId(), 2);
    List<UUID> children = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      var child = newPendingJob();
      child.setDependsOn(parent.getId());
      child.setJobType(JobExecutionType.BATCH_CHILD);
      children.add(persist(child).getId());
    }
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(2, batchStore().pauseBatchChildren(parent.getId()));
    var jobs = fixture.database().getCollection("scheduler_job");
    jobs.updateOne(eq(ID, children.get(0)), set(PAUSED_FROM_STATUS, "PARKED"));

    assertTrue(store().transitionFromPaused(parent.getId(), JobStatus.PENDING));
    assertEquals(1, batchStore().resumeBatchChildren(parent.getId()));
    var unknown = jobs.find(eq(ID, children.get(0))).first();
    assertEquals("PAUSED", unknown.get(STATUS));
    assertEquals("PARKED", unknown.get(PAUSED_FROM_STATUS));
    assertEquals(JobStatus.PENDING, store().getJobStatus(children.get(1)));
    assertEquals(0, batchStore().resumeBatchChildren(parent.getId()));
  }

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }

  private UUID openBatch() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, BatchEntity.OPEN_TOTAL_ITEMS);
    return id;
  }

  @Test
  void closingPreventsSealingAndLeavesCancellationToRecovery() {
    var id = openBatch();
    assertTrue(batchStore().closeOpenBatch(id));
    assertFalse(batchStore().closeOpenBatch(id));
    assertFalse(batchStore().updateBatchTotalItems(id, 3));
    var batch = batchStore().findBatchById(id).orElseThrow();
    assertEquals(BatchEntity.ABANDONED_TOTAL_ITEMS, batch.getTotalItems());
    assertFalse(batch.getCompletionProcessed());
  }

  @Test
  void sealingPreventsClosing() {
    var id = openBatch();
    assertTrue(batchStore().updateBatchTotalItems(id, 3));
    assertFalse(batchStore().closeOpenBatch(id));
    assertEquals(3, batchStore().findBatchById(id).orElseThrow().getTotalItems());
  }

  @Test
  void finderPagesThroughUnsealedBatchesWithLiveParents() {
    var pending = openBatch();
    var paused = openBatch();
    assertTrue(store().compareAndSwapStatus(paused, JobStatus.PENDING, JobStatus.PAUSED, null));
    assertTrue(batchStore().closeOpenBatch(paused));
    assertTrue(batchStore().updateBatchTotalItems(openBatch(), 3));
    assertTrue(store().cancelJob(openBatch()));
    batchStore().closeBatch(openBatch());

    var expected =
        List.of(pending, paused).stream()
            .sorted((a, b) -> a.toString().compareTo(b.toString()))
            .toList();
    assertEquals(expected, batchStore().findUnsealedBatchIds(null, 10));
    assertEquals(List.of(), batchStore().findUnsealedBatchIds(null, 0));
    assertEquals(List.of(expected.get(0)), batchStore().findUnsealedBatchIds(null, 1));
    assertEquals(List.of(expected.get(1)), batchStore().findUnsealedBatchIds(expected.get(0), 1));
    assertEquals(List.of(), batchStore().findUnsealedBatchIds(expected.get(1), 1));
  }
}
