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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.mongodb.MongoFieldNames.CRON_EXPR;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_TARGET;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.RECURRING_MASTER_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.tck.store.AbstractRecurringJobStoreContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class MongoRecurringJobStoreContractTest extends AbstractRecurringJobStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Override
  protected RecurringJobStore recurringStore() {
    return (RecurringJobStore) fixture.store();
  }

  @Override
  protected JobStoreContractFixture jobFixture() {
    return fixture;
  }

  @Override
  protected TagStore tagStore() {
    return (TagStore) fixture.store();
  }

  @Override
  protected JobPayload noopPayload() {
    return new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
  }

  @Override
  protected void cleanupRecurringStore() {
    fixture.cleanupStore();
  }

  @Test
  void recurringPreservationKeepsLiteralTargetAndTheLatestExplicitReplacement() {
    UUID id = UuidV7Factory.create();
    Instant nextFire = Instant.now().plusSeconds(60);
    String originalCron = "0 * * * * ?";
    String replacementCron = "0 15 * * * ?";
    String literalTarget = "\u2003virtual  ";
    recurringStore().createRecurring(definition(id, originalCron, nextFire), List.of());
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    var filter = eq(ID, id);
    assertEquals(1, rows.updateOne(filter, set(EXECUTION_TARGET, literalTarget)).getMatchedCount());
    var desired = recurringStore().getRecurring(id).orElseThrow();
    assertEquals(literalTarget, desired.executionTarget());
    assertEquals(1, rows.updateOne(filter, set(CRON_EXPR, replacementCron)).getMatchedCount());

    assertTrue(recurringStore().updateRecurringPreservingExecutionTarget(id, desired, List.of()));
    assertEquals(originalCron, recurringStore().getRecurring(id).orElseThrow().cronExpr());
    assertEquals(literalTarget, rows.find(filter).first().getString(EXECUTION_TARGET));

    assertTrue(
        recurringStore().updateRecurring(id, definition(id, replacementCron, nextFire), List.of()));
    assertTrue(recurringStore().updateRecurringPreservingExecutionTarget(id, desired, List.of()));
    assertEquals(originalCron, recurringStore().getRecurring(id).orElseThrow().cronExpr());
    assertNull(rows.find(filter).first().getString(EXECUTION_TARGET));
  }

  @Test
  void replacementBetweenReadAndTagWriteKeepsItsOwnTags() {
    var store = recurringStore();
    UUID id = UuidV7Factory.create();
    Instant fire = Instant.now().plusSeconds(60);
    var expected = definition(id, "0 * * * * ?", fire);
    var replacement = definition(id, "0 15 * * * ?", fire);
    store.createRecurring(expected, List.of("old"));
    var replaced = new AtomicBoolean();

    var result =
        fixture.observeCommands(
            command -> {
              if (command.equals("findAndModify") && replaced.compareAndSet(false, true)) {
                store.updateRecurring(id, replacement, List.of("reports"));
              }
            },
            () -> store.replaceRecurringTags(expected, List.of("billing")));

    assertTrue(replaced.get());
    assertEquals(replacement.cronExpr(), result.orElseThrow().cronExpr());
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    assertEquals(List.of("reports"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
  }

  @Test
  void changedOverlapPolicyBetweenReadAndTagWriteKeepsItsOwnTags() {
    var store = recurringStore();
    UUID id = UuidV7Factory.create();
    var expected = definition(id, "0 * * * * ?", Instant.now().plusSeconds(60));
    store.createRecurring(expected, List.of("old"));
    var replaced = new AtomicBoolean();

    var result =
        fixture.observeCommands(
            command -> {
              if (command.equals("findAndModify") && replaced.compareAndSet(false, true)) {
                store.updateRecurring(
                    id,
                    withOverlapPolicy(expected, RecurringOverlapPolicy.SKIP),
                    List.of("reports"));
              }
            },
            () -> store.replaceRecurringTags(expected, List.of("billing")));

    assertTrue(replaced.get());
    assertEquals(RecurringOverlapPolicy.SKIP, result.orElseThrow().overlapPolicy());
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    assertEquals(List.of("reports"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
  }

  @Test
  void updatesStoreTextThatLooksLikeAFieldPath() {
    UUID id = UuidV7Factory.create();
    var master = definition(id, "0 * * * * ?", Instant.now().plusSeconds(60));
    recurringStore().createRecurring(master, List.of());

    var tags = List.of("$cron_expr", "$$ROOT");
    assertTrue(recurringStore().updateRecurring(id, definitionWithResource(id, "$zone_id"), tags));

    assertEquals("$zone_id", recurringStore().getRecurring(id).orElseThrow().resourceName());
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    assertEquals(tags, rows.find(eq(ID, id)).first().getList(TAGS, String.class));
  }

  @Test
  void everyTagWriteStoresEachTagOnce() {
    UUID id = UuidV7Factory.create();
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    var store = recurringStore();
    var master = definition(id, "0 * * * * ?", Instant.now().plusSeconds(60));

    store.createRecurring(master, List.of("a", "b", "a"));
    assertEquals(List.of("a", "b"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
    store.updateRecurring(id, master, List.of("c", "d", "c"));
    assertEquals(List.of("c", "d"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
    store.updateRecurringPreservingExecutionTarget(id, master, List.of("e", "f", "e"));
    assertEquals(List.of("e", "f"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
    store.replaceRecurringTags(master, List.of("g", "h", "g"));
    assertEquals(List.of("g", "h"), rows.find(eq(ID, id)).first().getList(TAGS, String.class));
  }

  /**
   * Mongo-only TCK: per-row {@code findOneAndUpdate} stamps a {@code claim_token} + {@code
   * claim_expires_at} lease, so two workers calling {@code claimRecurringExecutions} in parallel
   * observe each due master exactly once regardless of thread interleaving. This is the
   * stateful-claim flavor of the contract; the SQL flavor (which requires explicit transaction
   * overlap to demonstrate {@code FOR UPDATE SKIP LOCKED}) lives in {@code
   * AbstractJpaRecurringClaimConcurrencyContract}.
   */
  @Test
  void claimRecurringExecutions_parallelClaimersDoNotDoubleObserve() throws Exception {
    int masterCount = 8;
    Instant pastDue = Instant.now().minusSeconds(60);
    for (int i = 0; i < masterCount; i++) {
      recurringStore()
          .createRecurring(definition(UuidV7Factory.create(), "0 * * * * ?", pastDue), List.of());
    }

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      CompletableFuture<List<RecurringClaim>> batchA =
          CompletableFuture.supplyAsync(
              () -> jobFixture().claimDueMasters(masterCount, "node-a", NodeTagFilter.NONE),
              executor);
      CompletableFuture<List<RecurringClaim>> batchB =
          CompletableFuture.supplyAsync(
              () -> jobFixture().claimDueMasters(masterCount, "node-b", NodeTagFilter.NONE),
              executor);

      List<UUID> idsA;
      List<UUID> idsB;
      try {
        idsA = batchA.get().stream().map(claim -> claim.definition().id()).toList();
        idsB = batchB.get().stream().map(claim -> claim.definition().id()).toList();
      } catch (ExecutionException e) {
        throw new IllegalStateException("claim threw asynchronously", e.getCause());
      }

      Set<UUID> overlap = new HashSet<>(idsA);
      overlap.retainAll(idsB);
      assertTrue(
          overlap.isEmpty(), () -> "two claimers must not share any master id; overlap=" + overlap);
      assertEquals(
          masterCount,
          idsA.size() + idsB.size(),
          "every master should appear in exactly one of the two batches");
    } finally {
      executor.shutdown();
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void staleRecurringClaimCannotReleaseOrCommitNewOwnersLease() {
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", due), List.of());
    var oldClaim = jobFixture().claimDueMasters(1, "old", NodeTagFilter.NONE).get(0);
    recurringStore().releaseClaim(oldClaim);
    var newClaim = jobFixture().claimDueMasters(1, "new", NodeTagFilter.NONE).get(0);
    recurringStore().releaseClaim(oldClaim);
    recurringStore().releaseClaim(id);
    Assertions.assertThrows(
        RatchetTransientStoreException.class,
        () -> recurringStore().advanceNextFire(id, due.plusSeconds(7200)));
    Assertions.assertThrows(
        RatchetTransientStoreException.class,
        () ->
            recurringStore()
                .commitRecurringExecutions(
                    List.of(
                        new RecurringExecutionPlan(oldClaim, List.of(), due.plusSeconds(3600)))));
    assertTrue(jobFixture().claimDueMasters(1, "third", NodeTagFilter.NONE).isEmpty());
    recurringStore()
        .commitRecurringExecutions(
            List.of(new RecurringExecutionPlan(newClaim, List.of(), due.plusSeconds(3600))));
    assertTrue(recurringStore().getRecurring(id).orElseThrow().nextFire().isAfter(Instant.now()));
  }

  @Test
  void aRepeatedCommitDecidesAgainWhetherARunIsActive() {
    UUID id = createSkippingSchedule();
    var earlier = runOf(id);
    earlier.setId(null);
    UUID active = fixture.persist(earlier).getId();
    var next = runOf(id);
    var claim = fixture.claimDueMasters(1, "node", NodeTagFilter.NONE).get(0);
    var plan = new RecurringExecutionPlan(claim, List.of(next), Instant.now().plusSeconds(3600));
    var masters = fixture.database().getCollection("scheduler_recurring_job");
    var attempts = new AtomicInteger();

    var skipped =
        fixture.observeCommandEvents(
            event -> {
              if (event.getCommandName().equals("find")
                  && event.getCommand().get("filter").toString().contains(RECURRING_MASTER_ID)
                  && attempts.incrementAndGet() == 1) {
                // The transaction still sees the active run. Its write to the master then
                // conflicts.
                assertTrue(fixture.store().cancelJob(active));
                masters.updateOne(eq(ID, id), set("conflict", true));
              }
            },
            () -> recurringStore().commitRecurringExecutions(List.of(plan)));

    assertEquals(2, attempts.get());
    assertEquals(Set.of(), skipped);
    assertTrue(fixture.store().findById(next.getId()).isPresent());
  }

  @Test
  void supportsSkippingOverlappingRuns() {
    assertTrue(recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP));
  }
}
