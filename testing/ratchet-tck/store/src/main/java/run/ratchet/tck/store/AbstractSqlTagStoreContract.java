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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;

/** SQL tag contracts that need two independent resource-local transactions. */
public abstract class AbstractSqlTagStoreContract extends AbstractTagStoreContract {

  private static final Duration LOCK_WAIT = Duration.ofSeconds(10);
  private static final String SHARED_TAG = "Mixed-Case";
  private static final String DISTINCT_TAG = "Other-Tag";

  protected abstract JpaContainerFixture fixture();

  protected abstract String sessionIdSql();

  protected abstract boolean awaitBlocked(long waiter, long holder, Duration timeout);

  protected abstract int nullTagErrorCode();

  @Override
  public final JobStore store() {
    return fixture().store();
  }

  @Override
  public final JobEntity newPendingJob() {
    return fixture().newPendingJob();
  }

  @Override
  public final JobEntity newBatchParentJob() {
    return fixture().newBatchParentJob();
  }

  @Override
  public final void cleanupStore() {
    fixture().cleanupStore();
  }

  @Test
  void sameTagAfterHolderCommitKeepsTheCallerTransactionUsable() throws Exception {
    assertConcurrentTagInsert(List.of(SHARED_TAG), false);
  }

  @Test
  void sameTagAfterHolderRollbackStillInserts() throws Exception {
    assertConcurrentTagInsert(List.of(SHARED_TAG), true);
  }

  @Test
  void aCompetingBatchKeepsItsDistinctTagAfterHolderCommit() throws Exception {
    assertConcurrentTagInsert(List.of(SHARED_TAG, DISTINCT_TAG, SHARED_TAG), false);
  }

  @Test
  void invalidTagStillFailsTheWholeBatch() {
    UUID jobId = persist(newPendingJob()).getId();

    RuntimeException failure =
        assertThrows(
            RuntimeException.class,
            () -> store().insertTags(jobId, Arrays.asList(SHARED_TAG, null, DISTINCT_TAG)));

    Throwable cause = failure;
    while (cause != null && !(cause instanceof SQLException)) {
      cause = cause.getCause();
    }
    assertTrue(cause instanceof SQLException, () -> "Expected a database exception: " + failure);
    assertEquals(nullTagErrorCode(), ((SQLException) cause).getErrorCode());
    assertEquals(0, store().deleteTagsByJobId(jobId), "A failed batch must leave no tags");
  }

  private void assertConcurrentTagInsert(List<String> waiterTags, boolean rollBackHolder)
      throws Exception {
    UUID jobId = persist(newPendingJob()).getId();
    var holderReady = new CompletableFuture<Long>();
    var waiterReady = new CompletableFuture<Long>();
    var releaseHolder = new CountDownLatch(1);
    var workers = Executors.newFixedThreadPool(2);
    try {
      var holder =
          workers.submit(
              () -> {
                try {
                  fixture()
                      .runInTransaction(
                          () -> {
                            long sessionId = fixture().currentSessionId(sessionIdSql());
                            store().insertTags(jobId, List.of(SHARED_TAG));
                            holderReady.complete(sessionId);
                            awaitRelease(releaseHolder);
                            if (rollBackHolder) {
                              throw new RollBackHolder();
                            }
                          });
                } catch (RollBackHolder expected) {
                  assertTrue(rollBackHolder);
                } catch (RuntimeException | Error failure) {
                  holderReady.completeExceptionally(failure);
                  throw failure;
                }
              });
      long holderId = holderReady.get(15, TimeUnit.SECONDS);
      var waiter =
          workers.submit(
              () -> {
                var markers = new UUID[2];
                try {
                  fixture()
                      .runInTransaction(
                          () -> {
                            markers[0] = persist(newPendingJob()).getId();
                            waiterReady.complete(fixture().currentSessionId(sessionIdSql()));
                            store().insertTags(jobId, waiterTags);
                            markers[1] = persist(newPendingJob()).getId();
                          });
                } catch (RuntimeException | Error failure) {
                  waiterReady.completeExceptionally(failure);
                  throw failure;
                }
                return markers;
              });
      long waiterId = waiterReady.get(15, TimeUnit.SECONDS);
      assertTrue(awaitBlocked(waiterId, holderId, LOCK_WAIT));
      releaseHolder.countDown();

      holder.get(15, TimeUnit.SECONDS);
      UUID[] markers = waiter.get(15, TimeUnit.SECONDS);
      for (UUID marker : markers) {
        assertTrue(store().findById(marker).isPresent(), "Both caller writes must commit");
      }
      var storedTags = store().findById(jobId).orElseThrow().getTags();
      Set<String> expectedTags = Set.copyOf(waiterTags);
      assertEquals(expectedTags.size(), storedTags.size());
      assertEquals(expectedTags, Set.copyOf(storedTags), "Stored tag spellings must match");
    } finally {
      releaseHolder.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(20, TimeUnit.SECONDS), "Tag workers must stop");
    }
  }

  private static void awaitRelease(CountDownLatch releaseHolder) {
    try {
      assertTrue(releaseHolder.await(25, TimeUnit.SECONDS), "Holder release timed out");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Holder interrupted", e);
    }
  }

  private static final class RollBackHolder extends RuntimeException {}
}
