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
package run.ratchet.store.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import run.ratchet.store.dto.PartitionGenerationWrite;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractPartitionStoreContract;

class MysqlPartitionStoreContractTest extends AbstractPartitionStoreContract {

  private final Fixture fixture = new Fixture();

  @Test
  void occupiedSetIdWithOtherKeyFails() {
    var original = generation(this, "original-key", 1);
    assertTrue(partitionStore().createOrAdvance(original));
    var collision = generationWithId("unrelated-key", original.set().getSetId());

    assertThrows(
        IllegalStateException.class,
        () -> fixture.runInTransaction(() -> partitionStore().createOrAdvance(collision)));

    assertTrue(partitionStore().findPartitionSet(collision.set().getSetKey()).isEmpty());
    assertWinnerUnchanged(original);
    assertParentRolledBack(collision);
  }

  @Test
  void duplicateSetKeyTakesPrecedenceWhenSetIdAlsoExists() {
    var idWinner = generation(this, "original-id-key", 1);
    var keyWinner = generation(this, "existing-set-key", 1);
    assertTrue(partitionStore().createOrAdvance(idWinner));
    assertTrue(partitionStore().createOrAdvance(keyWinner));
    var collision = generationWithId(keyWinner.set().getSetKey(), idWinner.set().getSetId());

    assertDuplicateAndRollback(collision);

    assertWinnerUnchanged(idWinner);
    assertWinnerUnchanged(keyWinner);
    assertParentRolledBack(collision);
  }

  @Test
  void concurrentDuplicateSetKeyKeepsCallerUsable() throws Exception {
    String key = "concurrent-set-key";
    var original = generation(this, key, 1);
    var duplicate = generation(this, key, 1);
    var openedSnapshot = new CountDownLatch(1);
    var committedWinner = new CountDownLatch(1);
    var workers = Executors.newSingleThreadExecutor();
    try {
      var loser =
          workers.submit(
              () ->
                  assertDuplicateAndRollback(
                      duplicate,
                      () -> {
                        assertTrue(partitionStore().findPartitionSet(key).isEmpty());
                        openedSnapshot.countDown();
                        await(committedWinner);
                      }));
      await(openedSnapshot);
      assertTrue(partitionStore().createOrAdvance(original));
      committedWinner.countDown();
      loser.get(15, TimeUnit.SECONDS);
    } finally {
      workers.shutdownNow();
    }

    assertWinnerUnchanged(original);
    assertTrue(partitionStore().findPartitionSetById(duplicate.set().getSetId()).isEmpty());
    assertParentRolledBack(duplicate);
  }

  private PartitionGenerationWrite generationWithId(String key, UUID id) {
    var write = generation(this, key, 1);
    write.set().setSetId(id);
    write.batch().setPartitionSetId(id);
    write.rows().forEach(row -> row.setSetId(id));
    return write;
  }

  private void assertDuplicateAndRollback(PartitionGenerationWrite duplicate) {
    assertDuplicateAndRollback(duplicate, () -> {});
  }

  private void assertDuplicateAndRollback(PartitionGenerationWrite duplicate, Runnable setup) {
    assertThrows(
        RollBackDuplicate.class,
        () ->
            fixture.runInTransaction(
                () -> {
                  setup.run();
                  assertFalse(partitionStore().createOrAdvance(duplicate));
                  fixture.assertOwnerUsable();
                  assertEquals(
                      duplicate.parent().getId(),
                      store()
                          .findOriginalJobIdByIdempotencyKey(duplicate.parent().getIdempotencyKey())
                          .orElseThrow());
                  throw new RollBackDuplicate();
                }));
  }

  private void assertWinnerUnchanged(PartitionGenerationWrite original) {
    var winner = partitionStore().findPartitionSet(original.set().getSetKey()).orElseThrow();
    assertEquals(original.set().getSetId(), winner.getSetId());
    assertEquals(original.parent().getId(), winner.getLatestBatchId());
    assertEquals(0, winner.getVersion());
    assertEquals(
        original.rows().get(0).getChildJobId(),
        partitionStore().findPartitions(winner.getSetId(), -1, 10).get(0).getChildJobId());
  }

  private void assertParentRolledBack(PartitionGenerationWrite duplicate) {
    assertTrue(store().findById(duplicate.parent().getId()).isEmpty());
    assertTrue(batchStore().findBatchById(duplicate.batch().getId()).isEmpty());
    assertTrue(
        store()
            .findOriginalJobIdByIdempotencyKey(duplicate.parent().getIdempotencyKey())
            .isEmpty());
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS), "timed out waiting for partition transaction");
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new AssertionError("interrupted while waiting for partition transaction", ex);
    }
  }

  private static final class RollBackDuplicate extends RuntimeException {}

  private static final class Fixture extends MysqlTestFixture {

    private void assertOwnerUsable() {
      var entityManager = currentEntityManager();
      assertFalse(entityManager.getTransaction().getRollbackOnly());
      assertEquals(
          1, ((Number) entityManager.createNativeQuery("SELECT 1").getSingleResult()).intValue());
    }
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
}
