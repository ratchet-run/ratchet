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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.tck.store.sql.SqlRaceFailures.isConnectionFailure;
import static run.ratchet.tck.store.sql.SqlRaceFailures.isLockFailure;
import static run.ratchet.tck.store.sql.SqlRaceFailures.rootMessage;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.tck.store.JpaContainerFixture;

/** Two-writer races for claim release and retry in the bundled SQL stores. */
public abstract class AbstractSqlClaimReleaseRaceTest {
  protected abstract JpaContainerFixture fixture();

  @BeforeEach
  @AfterEach
  void clean() {
    fixture().cleanupStore();
  }

  @Test
  void releaseClaimRacesChargeUnderSameClaim() throws Exception {
    var store = fixture().store();
    for (int round = 1; round <= 200; round++) {
      JobEntity claim = claimNewJob(null);
      var released = new AtomicBoolean();
      var charged = new AtomicInteger(-2);
      race(
          () ->
              released.set(
                  store.releaseClaim(
                      claim.getId(), "release", Instant.now(), 2, claim.getClaimSeq())),
          () -> charged.set(store.incrementRetryAttempt(claim.getId(), claim.getClaimSeq(), null)));
      JobEntity after = store.findById(claim.getId()).orElseThrow();
      assertTrue(released.get() ^ (charged.get() == 3), "exactly one writer wins, round " + round);
      if (released.get()) {
        assertEquals(-1, charged.get());
        assertEquals(JobStatus.PENDING, after.getStatus());
        assertEquals(2, after.getAttempts());
      } else {
        assertEquals(3, charged.get());
        assertEquals(JobStatus.RUNNING, after.getStatus());
        assertEquals(3, after.getAttempts());
        assertTrue(
            store.scheduleJobRetry(
                claim.getId(), "timeout", Instant.now(), 3, claim.getClaimSeq()));
      }
    }
  }

  @Test
  void releaseClaimRacesParentPause() throws Exception {
    var store = fixture().store();
    var batches = fixture().batchStore();
    for (int round = 1; round <= 200; round++) {
      var parent = store.create(fixture().newBatchParentJob());
      fixture().persistBatch(parent.getId(), 1);
      JobEntity claim = claimNewJob(parent);
      race(
          () ->
              assertTrue(
                  store.releaseClaim(
                      claim.getId(), "release", Instant.now(), 2, claim.getClaimSeq())),
          () -> {
            assertTrue(store.transitionToPaused(parent.getId(), JobStatus.PENDING));
            batches.pauseBatchChildren(parent.getId());
          });
      assertEquals(JobStatus.PAUSED, store.getJobStatus(parent.getId()));
      JobEntity after = store.findById(claim.getId()).orElseThrow();
      assertFalse(
          after.getStatus() == JobStatus.PENDING,
          "child runnable under paused parent, round " + round);
      assertEquals(JobStatus.PAUSED, after.getStatus());
      assertEquals(JobStatus.PENDING, after.getPausedFromStatus());
      assertEquals(2, after.getAttempts());
      assertTrue(store.transitionFromPaused(parent.getId(), JobStatus.PENDING));
      assertEquals(1, batches.resumeBatchChildren(parent.getId()));
      assertEquals(JobStatus.PENDING, store.getJobStatus(claim.getId()));
    }
  }

  @Test
  void retryUsesTheNewBatchParentAfterAnOverlappingSave() throws Exception {
    var store = fixture().store();
    var original = store.create(fixture().newBatchParentJob());
    var paused = store.create(fixture().newBatchParentJob());
    assertTrue(store.transitionToPaused(paused.getId(), JobStatus.PENDING));
    JobEntity child = claimNewJob(original);
    var moved = new AtomicBoolean();
    var restarts = new AtomicInteger();
    var executor = Executors.newSingleThreadExecutor();
    try {
      fixture()
          .observeTransientFailures(
              (method, error) -> {
                if (method.equals("retryClaim")) restarts.incrementAndGet();
              });
      fixture()
          .observeNativeQueries(
              (sql, event) -> {
                if (event.completed()
                    && event.operation().equals("getResultList")
                    && sql.equalsIgnoreCase(
                        "SELECT job_type, depends_on FROM scheduler_job WHERE job_id = ?")
                    && moved.compareAndSet(false, true)) {
                  CompletableFuture.runAsync(
                          () -> {
                            JobEntity latest = store.findById(child.getId()).orElseThrow();
                            latest.setDependsOn(paused.getId());
                            store.save(latest);
                          },
                          executor)
                      .orTimeout(15, TimeUnit.SECONDS)
                      .join();
                }
              });
      ClaimRetry retry =
          new ClaimRetry(
              child.getId(),
              child.getClaimSeq(),
              child.getAttempts(),
              false,
              "retry",
              Instant.now());
      assertEquals(ClaimRetryResult.SCHEDULED, store.retryClaim(retry));
      assertTrue(moved.get());
      assertEquals(1, restarts.get());
      JobEntity released = store.findById(child.getId()).orElseThrow();
      assertEquals(paused.getId(), released.getDependsOn());
      assertEquals(JobStatus.PAUSED, released.getStatus());
      assertEquals(JobStatus.PENDING, released.getPausedFromStatus());
      assertEquals(child.getAttempts() + 1, released.getAttempts());
      assertEquals(child.getVersion() + 2, released.getVersion());
    } finally {
      fixture().observeNativeQueries((sql, event) -> {});
      fixture().observeTransientFailures((method, error) -> {});
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void bulkResetLocksASelectedChildThatIsRunningAgain() throws Exception {
    var store = fixture().store();
    var parent = store.create(fixture().newBatchParentJob());
    fixture().persistBatch(parent.getId(), 1);
    var child = claimNewJob(parent);
    failChild(child, 17L);

    var resetThread = Thread.currentThread();
    var selected = new CountDownLatch(1);
    var running = new CountDownLatch(1);
    var lockRead = new CountDownLatch(1);
    var failing = new CountDownLatch(1);
    var committed = new CountDownLatch(1);
    var committedBeforeClear = new AtomicBoolean();
    var lockedRows = new AtomicInteger(-1);
    var executor = Executors.newSingleThreadExecutor();
    try {
      var worker =
          executor.submit(
              () -> {
                assertTrue(selected.await(10, TimeUnit.SECONDS));
                assertTrue(store.resetFailedToPending(child.getId()));
                assertTrue(store.tryPickUpJob(child.getId(), "node-2"));
                var claimed = store.findById(child.getId()).orElseThrow();
                assertEquals(JobStatus.RUNNING, claimed.getStatus());
                running.countDown();
                assertTrue(lockRead.await(10, TimeUnit.SECONDS));
                failChild(claimed, 83L);
                committed.countDown();
                return null;
              });
      fixture()
          .observeNativeQueries(
              (sql, event) -> {
                if (Thread.currentThread() != resetThread) {
                  if (lockRead.getCount() == 0
                      && event.completed()
                      && sql.contains("scheduler_job_queue")) {
                    failing.countDown();
                  }
                  return;
                }
                if (!event.completed() || !event.operation().equals("getResultList")) return;
                try {
                  if (sql.contains("BATCH_PARENT")) {
                    assertEquals(1, ((List<?>) event.result()).size());
                    selected.countDown();
                    assertTrue(running.await(10, TimeUnit.SECONDS));
                  } else if (sql.contains("scheduler_job") && sql.contains("BATCH_CHILD")) {
                    lockedRows.set(((List<?>) event.result()).size());
                    lockRead.countDown();
                    assertTrue(failing.await(10, TimeUnit.SECONDS));
                    // Give the failure time to commit if the child is unlocked.
                    committedBeforeClear.set(committed.await(1, TimeUnit.SECONDS));
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              });
      try {
        // Own the transaction so the fixture cannot retry with a fresh selection.
        var failure =
            assertThrows(
                RatchetTransientStoreException.class,
                () ->
                    fixture()
                        .runInTransaction(
                            () -> store.resetFailedToPending(JobFilter.builder().build(), 1)));
        assertTrue(failure.getMessage().contains("selected 1 jobs but reset 0"));
      } finally {
        worker.get(15, TimeUnit.SECONDS);
      }
      assertEquals(1, lockedRows.get());
      assertFalse(committedBeforeClear.get());
      assertEquals(JobStatus.FAILED, store.getJobStatus(child.getId()));
      var batch = fixture().batchStore().findBatchById(parent.getId()).orElseThrow();
      assertEquals(1, batch.getFailedItems());
      assertEquals(83L, batch.getChildRunTimeMs());
    } finally {
      fixture().observeNativeQueries((sql, event) -> {});
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private void failChild(JobEntity child, long duration) {
    var end = Instant.now();
    var plan =
        new JobCompletionPlan(
            child.getId(),
            JobStatus.RUNNING,
            JobStatus.FAILED,
            null,
            null,
            "failure",
            child.getAttempts(),
            end.minusMillis(duration),
            end,
            duration,
            0L,
            child.getDependsOn(),
            null,
            List.of(),
            child.getClaimSeq(),
            null,
            List.of(),
            null,
            null);
    assertTrue(fixture().store().commitCompletion(plan).committed());
  }

  private JobEntity claimNewJob(JobEntity parent) {
    var store = fixture().store();
    JobEntity child = fixture().newPendingJob();
    child.setAttempts(2);
    if (parent != null) {
      child.setJobType(JobExecutionType.BATCH_CHILD);
      child.setDependsOn(parent.getId());
    }
    child = store.create(child);
    assertTrue(store.tryPickUpJob(child.getId(), "node-1"));
    return store.findById(child.getId()).orElseThrow();
  }

  private void race(Runnable first, Runnable second) throws Exception {
    var failures = new ConcurrentLinkedQueue<Throwable>();
    var start = new CountDownLatch(1);
    var executor = Executors.newFixedThreadPool(2);
    try {
      var a = executor.submit(() -> participate(start, first, failures));
      var b = executor.submit(() -> participate(start, second, failures));
      start.countDown();
      a.get(30, TimeUnit.SECONDS);
      b.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
    if (!failures.isEmpty()) {
      var failure = new AssertionError("Claim release race failures: " + failures.size());
      for (Throwable cause : failures) {
        String kind =
            isConnectionFailure(cause)
                ? "connection setup"
                : isLockFailure(cause) ? "lock" : "unexpected";
        failure.addSuppressed(new AssertionError(kind + ": " + rootMessage(cause), cause));
      }
      throw failure;
    }
  }

  private static void participate(
      CountDownLatch start, Runnable operation, ConcurrentLinkedQueue<Throwable> failures) {
    try {
      assertTrue(start.await(30, TimeUnit.SECONDS), "timed out waiting for race barrier");
      operation.run();
    } catch (Throwable failure) {
      if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
      failures.add(failure);
    }
  }
}
