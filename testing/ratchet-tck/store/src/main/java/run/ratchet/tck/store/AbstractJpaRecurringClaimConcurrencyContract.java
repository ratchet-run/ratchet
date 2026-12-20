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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobFilter;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;

/**
 * SQL-only concurrency contract for {@link RecurringJobStore#claimRecurringExecutions}.
 *
 * <p>The SQL claim path is a pure {@code SELECT ... FOR UPDATE SKIP LOCKED}: it returns rows but
 * does not modify state. Mutex only holds for the lifetime of the transaction's row locks. The
 * common {@link AbstractRecurringJobStoreContract} cannot exercise this guarantee on a JPA store —
 * its proxy commits each store call, so a serial pair of calls would re-observe the same rows.
 *
 * <p>This contract uses {@link JpaContainerFixture#runInTransaction} to keep two transactions open
 * simultaneously: each worker thread opens a tx, runs the claim SELECT (acquiring row locks), waits
 * at a barrier, then commits. With both locks held in parallel, {@code SKIP LOCKED} forces each row
 * into exactly one claimant.
 *
 * <p>Note: if a store impl ever drops {@code SKIP LOCKED} from its claim SQL, the second worker's
 * SELECT will block on the first worker's row locks, the {@code bothInTx} latch will never reach
 * zero, and this test will fail on latch timeout rather than on the overlap assertion. The failure
 * is still a failure — just diagnosed via timeout rather than via the assertion message.
 */
public abstract class AbstractJpaRecurringClaimConcurrencyContract {

  private static final long LATCH_TIMEOUT_SECONDS = 15;

  /** Returns the JPA fixture so the test can open its own transactions across a barrier. */
  protected abstract JpaContainerFixture fixture();

  /** Returns the {@link RecurringJobStore} under test (typically {@code fixture().store()}). */
  protected abstract RecurringJobStore recurringStore();

  /** Builds a no-op {@link JobPayload} so the contract is store-impl agnostic. */
  protected abstract JobPayload noopPayload();

  /** Removes all rows from the recurring tables. */
  protected abstract void cleanupRecurringStore();

  @BeforeEach
  @AfterEach
  void clean() {
    cleanupRecurringStore();
  }

  /**
   * Two workers calling {@code claimRecurringExecutions} with their transactions held open across a
   * barrier must observe each due master exactly once. The barrier guarantees both lock-hold
   * windows overlap — without that, a serial BEGIN+SELECT+COMMIT pair on either thread would
   * re-observe every row.
   */
  @Test
  void forUpdateSkipLocked_isolatesConcurrentClaimers() throws Exception {
    int masterCount = 8;
    Instant pastDue = Instant.now().minusSeconds(60);
    for (int i = 0; i < masterCount; i++) {
      recurringStore()
          .createRecurring(definition(UuidV7Factory.create(), "0 * * * * ?", pastDue), List.of());
    }

    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch bothInTx = new CountDownLatch(2);
    CountDownLatch okToCommit = new CountDownLatch(1);
    try {
      Future<List<UUID>> futureA =
          executor.submit(() -> claimInsideTx("node-a", masterCount, bothInTx, okToCommit));
      Future<List<UUID>> futureB =
          executor.submit(() -> claimInsideTx("node-b", masterCount, bothInTx, okToCommit));

      assertTrue(
          bothInTx.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS),
          "both workers should be inside their tx with row locks held; if this times out, the"
              + " store impl probably lost FOR UPDATE SKIP LOCKED and one worker is blocked on"
              + " the other's row locks");
      okToCommit.countDown();

      List<UUID> idsA = futureA.get(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      List<UUID> idsB = futureB.get(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS);

      Set<UUID> overlap = new HashSet<>(idsA);
      overlap.retainAll(idsB);
      assertTrue(
          overlap.isEmpty(), () -> "two claimers must not share any master id; overlap=" + overlap);
      assertEquals(
          masterCount,
          idsA.size() + idsB.size(),
          "every master should appear in exactly one of the two batches");
    } catch (ExecutionException e) {
      throw new IllegalStateException("worker threw asynchronously", e.getCause());
    } catch (TimeoutException e) {
      throw new IllegalStateException("worker did not finish before the test timeout", e);
    } finally {
      executor.shutdown();
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void orphanCleanupRechecksAnnotationTagAfterWaitingForReplacement() throws Exception {
    UUID id = UuidV7Factory.create();
    Instant cutoff = Instant.now();
    recurringStore()
        .createRecurring(
            definition(
                id,
                "0 * * * * ?",
                cutoff.plusSeconds(60),
                "billing",
                cutoff.minusSeconds(60),
                RecurringOverlapPolicy.ALLOW),
            List.of(RecurringJobStore.ANNOTATION_TAG));

    var expected = recurringStore().getRecurring(id).orElseThrow();
    int deleted =
        callWhileAnotherTransactionHoldsTheMaster(
            () ->
                assertTrue(
                    recurringStore()
                        .replaceRecurringTags(expected, List.of("billing"))
                        .isPresent()),
            () -> recurringStore().cancelOrphanedRecurringAnnotationJobs(Set.of(), cutoff));

    assertEquals(0, deleted);
    assertTrue(recurringStore().getRecurring(id).isPresent());
  }

  @Test
  void tagReplacementReturnsTheDefinitionCommittedWhileItWaited() throws Exception {
    UUID id = UuidV7Factory.create();
    Instant fire = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", fire), List.of("old"));

    var expected = recurringStore().getRecurring(id).orElseThrow();
    var stored =
        callWhileAnotherTransactionHoldsTheMaster(
            () ->
                assertTrue(
                    recurringStore()
                        .updateRecurring(
                            id, definition(id, "0 0 * * * ?", fire), List.of("reports"))),
            () -> recurringStore().replaceRecurringTags(expected, List.of("billing")));

    assertEquals("0 0 * * * ?", stored.orElseThrow().cronExpr());
    assertEquals(1L, recurringStore().countRecurring(JobFilter.builder().tags("reports").build()));
    assertEquals(0L, recurringStore().countRecurring(JobFilter.builder().tags("billing").build()));
  }

  /**
   * At REPEATABLE READ, a plain read keeps showing the definition that the transaction read first.
   * The registration must still get its tags onto the definition that replaced it.
   */
  @Test
  void tagReplacementAcceptsTheDefinitionItReturnedInTheSameTransaction() {
    UUID id = UuidV7Factory.create();
    Instant fire = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", fire), List.of("old"));

    fixture()
        .runInTransaction(
            () -> {
              var read = recurringStore().getRecurring(id).orElseThrow();
              CompletableFuture.runAsync(
                      () ->
                          recurringStore()
                              .updateRecurring(
                                  id, definition(id, "0 0 * * * ?", fire), List.of("reports")))
                  .orTimeout(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                  .join();
              var tags = List.of("billing");
              var current = recurringStore().replaceRecurringTags(read, tags).orElseThrow();
              assertEquals("0 0 * * * ?", current.cronExpr());
              assertEquals(
                  current, recurringStore().replaceRecurringTags(current, tags).orElseThrow());
            });

    assertEquals(1L, recurringStore().countRecurring(JobFilter.builder().tags("billing").build()));
    assertEquals(0L, recurringStore().countRecurring(JobFilter.builder().tags("reports").build()));
  }

  @Test
  void anUpdateThatWaitedForAClaimKeepsTheFireTimeOfTheClaim() throws Exception {
    for (boolean preserveTarget : List.of(false, true)) {
      UUID id = UuidV7Factory.create();
      Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
      Instant next = due.plusSeconds(3600);
      recurringStore().createRecurring(definition(id, "0 * * * * ?", due), List.of());

      var read = recurringStore().getRecurring(id).orElseThrow();
      boolean updated =
          callWhileAnotherTransactionHoldsTheMaster(
              () -> {
                var claim = fixture().claimDueMasters(1, "node", NodeTagFilter.NONE).get(0);
                recurringStore()
                    .commitRecurringExecutions(
                        List.of(new RecurringExecutionPlan(claim, List.of(), next)));
              },
              () ->
                  preserveTarget
                      ? recurringStore()
                          .updateRecurringPreservingExecutionTarget(id, read, List.of())
                      : recurringStore().updateRecurring(id, read, List.of()));

      assertTrue(updated);
      assertEquals(
          next,
          recurringStore().getRecurring(id).orElseThrow().nextFire(),
          "preserveTarget=" + preserveTarget);
    }
  }

  /**
   * At REPEATABLE READ, the claim locks the current schedule, but its plain reads keep showing the
   * runs from before another node started one.
   */
  @Test
  void aScheduleThatSkipsSeesARunCommittedAfterTheClaimingTransactionBegan() {
    assumeTrue(
        recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP),
        "store under test refuses schedules that skip a run");
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    recurringStore()
        .createRecurring(
            definition(id, "0 * * * * ?", due, null, Instant.now(), RecurringOverlapPolicy.SKIP),
            List.of());
    List<UUID> runs = Collections.synchronizedList(new ArrayList<>());

    fixture()
        .runInTransaction(
            () -> {
              assertEquals(due, recurringStore().getRecurring(id).orElseThrow().nextFire());
              CompletableFuture.runAsync(
                      () -> fixture().runInTransaction(() -> assertEquals(1, startDueRuns(runs))))
                  .join();
              startDueRuns(runs);
            });
    assertEquals(1, stored(runs), "the second claim must not start a run");

    Instant left = recurringStore().getRecurring(id).orElseThrow().nextFire();
    fixture().runInTransaction(() -> assertEquals(1, startDueRuns(runs), "the next poll takes it"));
    assertEquals(left.plusSeconds(1), recurringStore().getRecurring(id).orElseThrow().nextFire());
    assertEquals(1, stored(runs));
  }

  /** Plans one run for each due schedule and moves it by one second, so that it stays due. */
  private int startDueRuns(List<UUID> runs) {
    var claims = fixture().claimDueMasters(10, "node", NodeTagFilter.NONE);
    recurringStore()
        .commitRecurringExecutions(
            claims.stream()
                .map(
                    claim -> {
                      JobEntity run = fixture().newPendingJob();
                      run.setId(UuidV7Factory.create());
                      runs.add(run.getId());
                      run.setRecurringMasterId(claim.definition().id());
                      return new RecurringExecutionPlan(
                          claim, List.of(run), claim.definition().nextFire().plusSeconds(1));
                    })
                .toList());
    return claims.size();
  }

  private long stored(List<UUID> runs) {
    return runs.stream().filter(run -> fixture().store().findById(run).isPresent()).count();
  }

  /** Commits {@code write} only after {@code blocked} has had time to wait for its row lock. */
  private <T> T callWhileAnotherTransactionHoldsTheMaster(Runnable write, Callable<T> blocked)
      throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch written = new CountDownLatch(1);
    CountDownLatch blockedStarted = new CountDownLatch(1);
    CountDownLatch okToCommit = new CountDownLatch(1);
    try {
      Future<?> writer =
          executor.submit(
              () ->
                  fixture()
                      .runInTransaction(
                          () -> {
                            write.run();
                            written.countDown();
                            try {
                              assertTrue(okToCommit.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                              Thread.currentThread().interrupt();
                              throw new IllegalStateException(
                                  "Interrupted while holding master lock", e);
                            }
                          }));
      assertTrue(written.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Future<T> waiting =
          executor.submit(
              () -> {
                blockedStarted.countDown();
                return blocked.call();
              });
      assertTrue(blockedStarted.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> waiting.get(500, TimeUnit.MILLISECONDS));
      okToCommit.countDown();
      writer.get(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      return waiting.get(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    } finally {
      okToCommit.countDown();
      executor.shutdown();
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    }
  }

  private List<UUID> claimInsideTx(
      String nodeId, int limit, CountDownLatch bothInTx, CountDownLatch okToCommit) {
    List<UUID> ids = new ArrayList<>();
    fixture()
        .runInTransaction(
            () -> {
              List<RecurringClaim> claimed =
                  fixture().claimDueMasters(limit, nodeId, NodeTagFilter.NONE);
              for (RecurringClaim claim : claimed) {
                ids.add(claim.definition().id());
              }
              bothInTx.countDown();
              try {
                if (!okToCommit.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                  throw new IllegalStateException("okToCommit latch timed out inside worker tx");
                }
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("worker interrupted while holding tx", e);
              }
            });
    return ids;
  }

  protected RecurringJobDefinition definition(UUID id, String cron, Instant nextFire) {
    return definition(id, cron, nextFire, null, Instant.now(), RecurringOverlapPolicy.ALLOW);
  }

  private RecurringJobDefinition definition(
      UUID id,
      String cron,
      Instant nextFire,
      String businessKey,
      Instant createdAt,
      RecurringOverlapPolicy overlapPolicy) {
    return new RecurringJobDefinition(
        id,
        cron,
        "UTC",
        nextFire,
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        noopPayload(),
        null,
        null,
        businessKey,
        null,
        null,
        createdAt,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        overlapPolicy);
  }
}
