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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.TagStore;
import run.ratchet.tck.util.ConcurrentTestRunner;

/**
 * TCK contract for {@link RecurringJobStore} — the dedicated recurring-master store.
 *
 * <p>Covers the seven mandatory contracts:
 *
 * <ol>
 *   <li>Concurrent claim safety — exactly-once observation across nodes.
 *   <li>Atomic next-fire advance — successor claim cycle does not re-claim the master.
 *   <li>Catch-up correctness — bounded overdue runs spawn before {@code next_fire} is updated.
 *   <li>Pause / resume isolation + concurrent-admin idempotency.
 *   <li>Cancel / archive atomicity — snapshot row appears iff live row disappears.
 *   <li>Business-key uniqueness across recurring masters and queue jobs, including release.
 *   <li>Child lineage via {@code recurring_master_id}.
 * </ol>
 *
 * <p>Implementors provide a configured {@link RecurringJobStore} (typically the same instance that
 * backs {@link JobStoreContractFixture#store()}) plus a {@link JobPayload} factory.
 */
public abstract class AbstractRecurringJobStoreContract {

  /** Returns the {@link RecurringJobStore} under test. */
  protected abstract RecurringJobStore recurringStore();

  /**
   * Returns the {@link TagStore} that backs the same underlying schema as {@link
   * #recurringStore()}. Masters get their tags through {@link RecurringJobStore#createRecurring}.
   * These tests also use the tag store directly to exercise legacy tags and child cleanup.
   */
  protected abstract TagStore tagStore();

  /** Builds a no-op {@link JobPayload} so the contract is store-impl agnostic. */
  protected abstract JobPayload noopPayload();

  /**
   * Returns the core {@link JobStoreContractFixture} backing the same store as {@link
   * #recurringStore()}. Used by the child-job round-trip contract, which needs a core {@code
   * create}/{@code findById} plus a transient job factory. Implementors return the same fixture
   * they use to back the recurring store.
   */
  protected abstract JobStoreContractFixture jobFixture();

  /** Removes all rows from the live + archive tables/collections. */
  protected abstract void cleanupRecurringStore();

  @BeforeEach
  @AfterEach
  void clean() {
    cleanupRecurringStore();
  }

  @Test
  void createRecurring_roundTripsLargeMultibytePayload() {
    String value = "é".repeat(128 * 1024);
    var original = definition(UuidV7Factory.create(), "0 * * * * ?", Instant.now().plusSeconds(60));
    JobPayload payload =
        new JobPayload(
            "java.lang.String",
            "valueOf",
            "(Ljava/lang/Object;)Ljava/lang/String;",
            true,
            List.of(value),
            null);
    var large =
        new RecurringJobDefinition(
            original.id(),
            original.cronExpr(),
            original.zoneId(),
            original.nextFire(),
            original.paused(),
            original.pausedAt(),
            original.priority(),
            original.maxRetries(),
            original.backoffPolicy(),
            original.backoffParamMs(),
            original.timeoutSec(),
            payload,
            original.onSuccessPayload(),
            original.onFailurePayload(),
            original.businessKey(),
            original.resourceName(),
            original.executionTarget(),
            original.createdAt(),
            original.callerPrincipal(),
            original.encryptedPayload(),
            original.misfirePolicy(),
            original.overlapPolicy());
    recurringStore().createRecurring(large, List.of());
    assertEquals(payload, recurringStore().getRecurring(large.id()).orElseThrow().payload());
  }

  @Test
  void recurringCommitInsertsChildAndAdvancesTogether() {
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", due), List.of());
    var claim = jobFixture().claimDueMasters(1, "node", NodeTagFilter.NONE).get(0);
    JobEntity child = jobFixture().newPendingJob();
    child.setRecurringMasterId(id);
    Instant next = due.plusSeconds(3600);
    recurringStore()
        .commitRecurringExecutions(
            List.of(new RecurringExecutionPlan(claim, List.of(child), next)));
    assertTrue(jobFixture().store().findById(child.getId()).isPresent());
    assertEquals(next, recurringStore().getRecurring(id).orElseThrow().nextFire());

    var staleChild = jobFixture().newPendingJob("stale-tag");
    staleChild.setId(UuidV7Factory.create());
    staleChild.setRecurringMasterId(id);
    assertThrows(
        RuntimeException.class,
        () ->
            recurringStore()
                .commitRecurringExecutions(
                    List.of(new RecurringExecutionPlan(claim, List.of(staleChild), next))));
    assertTrue(jobFixture().store().findById(staleChild.getId()).isEmpty());
    assertEquals(0, tagStore().deleteTagsByJobId(staleChild.getId()));
  }

  @Test
  void recurringCommitInheritsOnlyItsMastersTagsForEveryOccurrence() {
    var gpu = UuidV7Factory.create();
    var cpu = UuidV7Factory.create();
    var due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    recurringStore().createRecurring(definition(gpu, "0 * * * * ?", due), List.of());
    recurringStore().createRecurring(definition(cpu, "0 * * * * ?", due), List.of());
    tagStore().insertTags(gpu, List.of("gpu", "render"));
    tagStore().insertTags(cpu, List.of("cpu"));
    var first = jobFixture().newPendingJob("gpu", "child-only");
    var second = jobFixture().newPendingJob();
    var other = jobFixture().newPendingJob();
    first.setRecurringMasterId(gpu);
    second.setRecurringMasterId(gpu);
    other.setRecurringMasterId(cpu);
    var claims = jobFixture().claimDueMasters(2, "scheduler", NodeTagFilter.NONE);
    assertEquals(2, claims.size());
    var plans =
        claims.stream()
            .map(
                claim ->
                    claim.definition().id().equals(gpu)
                        ? new RecurringExecutionPlan(claim, List.of(first, second), null)
                        : new RecurringExecutionPlan(claim, List.of(other), due.plusSeconds(3600)))
            .toList();
    recurringStore().commitRecurringExecutions(plans);
    var store = jobFixture().store();
    assertEquals(
        List.of("child-only", "gpu", "render"),
        store.findById(first.getId()).orElseThrow().getTags().stream().sorted().toList());
    assertEquals(
        List.of("gpu", "render"),
        store.findById(second.getId()).orElseThrow().getTags().stream().sorted().toList());
    assertEquals(List.of("cpu"), store.findById(other.getId()).orElseThrow().getTags());
    var claimed =
        store.claimNextBatch(10, "gpu-worker", new NodeTagFilter(List.of("gpu"), List.of()));
    assertEquals(
        Set.of(first.getId(), second.getId()),
        claimed.stream().map(JobEntity::getId).collect(Collectors.toSet()));
    assertEquals(JobStatus.PENDING, store.findById(other.getId()).orElseThrow().getStatus());
  }

  @Test
  void recurringCommitFailureRollsBackChildrenAndExhaustion() {
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", due), List.of());
    var claim = jobFixture().claimDueMasters(1, "node", NodeTagFilter.NONE).get(0);
    JobEntity first = jobFixture().newPendingJob();
    first.setId(UuidV7Factory.create());
    first.setRecurringMasterId(id);
    JobEntity duplicate = jobFixture().newPendingJob();
    duplicate.setId(first.getId());
    duplicate.setRecurringMasterId(id);
    assertThrows(
        RuntimeException.class,
        () ->
            recurringStore()
                .commitRecurringExecutions(
                    List.of(new RecurringExecutionPlan(claim, List.of(first, duplicate), null))));
    assertTrue(jobFixture().store().findById(first.getId()).isEmpty());
    assertEquals(due, recurringStore().getRecurring(id).orElseThrow().nextFire());
    assertTrue(recurringStore().findArchivedRecurring(id).isEmpty());
  }

  @Test
  void overlapPolicyIsStoredUpdatedAndClaimed() {
    assumeStoreCanSkip();
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    var allow = definition(id, "0 * * * * ?", due);
    var skip = withOverlapPolicy(allow, RecurringOverlapPolicy.SKIP);
    var store = recurringStore();

    store.createRecurring(skip, List.of());
    assertEquals(RecurringOverlapPolicy.SKIP, store.getRecurring(id).orElseThrow().overlapPolicy());

    assertTrue(store.updateRecurring(id, allow, List.of()));
    assertEquals(
        RecurringOverlapPolicy.ALLOW, store.getRecurring(id).orElseThrow().overlapPolicy());

    assertTrue(store.updateRecurringPreservingExecutionTarget(id, skip, List.of()));
    assertEquals(RecurringOverlapPolicy.SKIP, store.getRecurring(id).orElseThrow().overlapPolicy());
    assertEquals(RecurringOverlapPolicy.SKIP, claimOnly(id).definition().overlapPolicy());
  }

  @Test
  void replaceRecurringTagsLeavesAChangedOverlapPolicyAlone() {
    assumeStoreCanSkip();
    UUID id = createSkippingSchedule();
    var stored = recurringStore().getRecurring(id).orElseThrow();
    var expected = withOverlapPolicy(stored, RecurringOverlapPolicy.ALLOW);

    assertEquals(
        stored, recurringStore().replaceRecurringTags(expected, List.of("billing")).orElseThrow());
    assertEquals(0L, countTagged("billing"));
  }

  /** A run is active until its job is terminal, whatever it waits for. */
  @Test
  void aScheduleThatSkipsStartsNoRunWhileAnEarlierRunIsNotTerminal() {
    assumeStoreCanSkip();
    for (JobStatus status :
        List.of(JobStatus.PENDING, JobStatus.RUNNING, JobStatus.PAUSED, JobStatus.WAITING)) {
      UUID schedule = createSkippingSchedule();
      JobEntity earlier = runOf(schedule);
      if (status == JobStatus.WAITING) {
        earlier.setStatus(JobStatus.WAITING);
        earlier.setSignalKey("overlap-" + schedule);
        earlier.setSignalTimeout(Instant.now().plusSeconds(600));
      }
      earlier.setId(null);
      UUID active = jobFixture().persist(earlier).getId();
      var jobs = jobFixture().store();
      if (status == JobStatus.RUNNING) {
        assertTrue(jobs.compareAndSwapStatus(active, JobStatus.PENDING, status, null));
      } else if (status == JobStatus.PAUSED) {
        assertTrue(jobs.transitionToPaused(active, JobStatus.PENDING));
      }
      JobEntity skipped = runOf(schedule);
      Instant next = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS);

      assertEquals(Set.of(schedule), commitRun(schedule, skipped, next), status.name());

      assertTrue(jobs.findById(skipped.getId()).isEmpty(), status.name());
      assertTrue(
          jobs.findOriginalJobIdByIdempotencyKey(skipped.getIdempotencyKey()).isEmpty(),
          status.name());
      assertEquals(next, recurringStore().getRecurring(schedule).orElseThrow().nextFire());
      assertEquals(status, jobs.findById(active).orElseThrow().getStatus());
    }
  }

  @Test
  void aScheduleThatSkipsStartsTheNextRunOnceTheEarlierOneIsTerminal() {
    assumeStoreCanSkip();
    for (JobStatus status : List.of(JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELED)) {
      UUID schedule = createSkippingSchedule();
      JobEntity earlier = runOf(schedule);
      assertEquals(Set.of(), commitRun(schedule, earlier, Instant.now().minusSeconds(30)));
      finish(earlier.getId(), status);
      JobEntity next = runOf(schedule);

      assertEquals(
          Set.of(), commitRun(schedule, next, Instant.now().plusSeconds(3600)), status.name());

      assertTrue(jobFixture().store().findById(next.getId()).isPresent(), status.name());
    }
  }

  @Test
  void aRetriedRunIsActiveAgainForAScheduleThatSkips() {
    assumeStoreCanSkip();
    UUID schedule = createSkippingSchedule();
    JobEntity earlier = runOf(schedule);
    commitRun(schedule, earlier, Instant.now().minusSeconds(30));
    finish(earlier.getId(), JobStatus.FAILED);
    assertTrue(jobFixture().store().resetFailedToPending(earlier.getId()));

    assertEquals(
        Set.of(schedule), commitRun(schedule, runOf(schedule), Instant.now().plusSeconds(3600)));
  }

  /** A node with an older version can write back the fire time it read before a run started. */
  @Test
  void aScheduleThatSkipsDoesNotStartTheSameOccurrenceTwiceWhenItsFireTimeGoesBack() {
    assumeStoreCanSkip();
    UUID schedule = createSkippingSchedule();
    var registered = recurringStore().getRecurring(schedule).orElseThrow();
    assertEquals(Set.of(), commitRun(schedule, runOf(schedule), Instant.now().plusSeconds(3600)));
    recurringStore().advanceNextFire(schedule, registered.nextFire());
    JobEntity again = runOf(schedule);

    assertEquals(Set.of(schedule), commitRun(schedule, again, Instant.now().plusSeconds(3600)));

    assertTrue(jobFixture().store().findById(again.getId()).isEmpty());
  }

  @Test
  void aSkippedLastRunStillEndsTheSchedule() {
    assumeStoreCanSkip();
    UUID schedule = createSkippingSchedule();
    commitRun(schedule, runOf(schedule), Instant.now().minusSeconds(30));
    JobEntity skipped = runOf(schedule);

    assertEquals(Set.of(schedule), commitRun(schedule, skipped, null));

    assertTrue(jobFixture().store().findById(skipped.getId()).isEmpty());
    assertTrue(recurringStore().getRecurring(schedule).isEmpty());
    assertEquals(
        ArchiveReason.EXHAUSTED,
        recurringStore().findArchivedRecurring(schedule).orElseThrow().archiveReason());
  }

  @Test
  void aSkippedRunDoesNotHoldBackTheOtherSchedulesOfTheCommit() {
    assumeStoreCanSkip();
    UUID busy = createSkippingSchedule();
    UUID free = createSkippingSchedule();
    UUID overlapping = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definition(overlapping, "0 * * * * ?", Instant.now().minusSeconds(60)), List.of());
    tagStore().insertTags(busy, List.of("busy"));
    tagStore().insertTags(free, List.of("free"));
    for (UUID schedule : List.of(busy, overlapping)) {
      JobEntity earlier = runOf(schedule);
      earlier.setId(null);
      jobFixture().persist(earlier);
    }
    var runs = Map.of(busy, runOf(busy), free, runOf(free), overlapping, runOf(overlapping));
    Instant next = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS);
    var claims = jobFixture().claimDueMasters(3, "node", NodeTagFilter.NONE);
    assertEquals(3, claims.size());
    var plans =
        claims.stream()
            .map(
                claim ->
                    new RecurringExecutionPlan(
                        claim, List.of(runs.get(claim.definition().id())), next))
            .toList();

    assertEquals(Set.of(busy), recurringStore().commitRecurringExecutions(plans));

    var jobs = jobFixture().store();
    assertTrue(jobs.findById(runs.get(busy).getId()).isEmpty());
    assertEquals(0, tagStore().deleteTagsByJobId(runs.get(busy).getId()));
    assertEquals(List.of("free"), jobs.findById(runs.get(free).getId()).orElseThrow().getTags());
    assertTrue(jobs.findById(runs.get(overlapping).getId()).isPresent());
    for (UUID schedule : runs.keySet()) {
      assertEquals(next, recurringStore().getRecurring(schedule).orElseThrow().nextFire());
    }
  }

  private void assumeStoreCanSkip() {
    assumeTrue(
        recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP),
        "store under test refuses schedules that skip a run");
  }

  protected UUID createSkippingSchedule() {
    UUID id = UuidV7Factory.create();
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    recurringStore()
        .createRecurring(
            withOverlapPolicy(definition(id, "0 * * * * ?", due), RecurringOverlapPolicy.SKIP),
            List.of());
    return id;
  }

  protected JobEntity runOf(UUID schedule) {
    JobEntity run = jobFixture().newPendingJob();
    run.setId(UuidV7Factory.create());
    run.setRecurringMasterId(schedule);
    return run;
  }

  private RecurringClaim claimOnly(UUID schedule) {
    var claims = jobFixture().claimDueMasters(10, "node", NodeTagFilter.NONE);
    assertEquals(List.of(schedule), claims.stream().map(claim -> claim.definition().id()).toList());
    return claims.get(0);
  }

  private Set<UUID> commitRun(UUID schedule, JobEntity run, Instant nextFire) {
    return recurringStore()
        .commitRecurringExecutions(
            List.of(new RecurringExecutionPlan(claimOnly(schedule), List.of(run), nextFire)));
  }

  private void finish(UUID run, JobStatus status) {
    var jobs = jobFixture().store();
    if (status == JobStatus.CANCELED) {
      assertTrue(jobs.cancelJob(run));
      return;
    }
    assertTrue(jobs.compareAndSwapStatus(run, JobStatus.PENDING, JobStatus.RUNNING, null));
    Instant now = Instant.now();
    assertTrue(
        status == JobStatus.SUCCEEDED
            ? jobs.markJobSucceededMinimal(run, now, now, 0L, 0L)
            : jobs.compareAndSwapStatus(run, JobStatus.RUNNING, status, "failed run"));
  }

  /**
   * Mongo advances masters before its child bulk insert; SQL adapters inject after the first
   * advance.
   */
  protected void commitRecurringPlansWithLaterFailure(List<RecurringExecutionPlan> plans) {
    recurringStore().commitRecurringExecutions(plans);
  }

  @Test
  void laterRecurringPlanFailureRollsBackEarlierMasterAndChild() {
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    UUID firstId = UuidV7Factory.create();
    UUID secondId = UuidV7Factory.create();
    recurringStore().createRecurring(definition(firstId, "0 * * * * ?", due), List.of());
    recurringStore().createRecurring(definition(secondId, "0 * * * * ?", due), List.of());
    tagStore().insertTags(firstId, List.of("rollback-placement"));
    var claims = jobFixture().claimDueMasters(2, "worker", NodeTagFilter.NONE);
    assertEquals(2, claims.size());
    var firstClaim =
        claims.stream().filter(c -> c.definition().id().equals(firstId)).findFirst().orElseThrow();
    var secondClaim =
        claims.stream().filter(c -> c.definition().id().equals(secondId)).findFirst().orElseThrow();
    JobEntity existing = jobFixture().store().create(jobFixture().newPendingJob());
    JobEntity firstChild = jobFixture().newPendingJob();
    firstChild.setId(UuidV7Factory.create());
    firstChild.setRecurringMasterId(firstId);
    JobEntity conflictingChild = jobFixture().newPendingJob();
    conflictingChild.setId(existing.getId());
    conflictingChild.setRecurringMasterId(secondId);
    var plans =
        List.of(
            new RecurringExecutionPlan(firstClaim, List.of(firstChild), due.plusSeconds(3600)),
            new RecurringExecutionPlan(secondClaim, List.of(conflictingChild), null));
    assertThrows(RuntimeException.class, () -> commitRecurringPlansWithLaterFailure(plans));
    assertEquals(due, recurringStore().getRecurring(firstId).orElseThrow().nextFire());
    assertEquals(due, recurringStore().getRecurring(secondId).orElseThrow().nextFire());
    assertTrue(recurringStore().findArchivedRecurring(firstId).isEmpty());
    assertTrue(recurringStore().findArchivedRecurring(secondId).isEmpty());
    assertTrue(jobFixture().store().findById(firstChild.getId()).isEmpty());
    assertEquals(0, tagStore().deleteTagsByJobId(firstChild.getId()), "no orphaned placement tag");
    assertTrue(
        jobFixture()
            .store()
            .findOriginalJobIdByIdempotencyKey(firstChild.getIdempotencyKey())
            .isEmpty());
    assertTrue(jobFixture().store().findById(existing.getId()).isPresent());
  }

  /** TCK 1 — concurrent claim safety: a single due master is claimed exactly once. */
  @Test
  void claimRecurringExecutions_concurrentNodesObserveExactlyOnce() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().minusSeconds(60)), List.of());

    // First node claims the row inside an implicit transaction boundary in the harness. Most
    // store impls open a fresh transaction per call; in containers with shared connections, both
    // calls run sequentially. Either way the second call must NOT also observe the master because
    // claim advances next_fire well into the future as part of the same fire-path operation.
    var firstBatch = jobFixture().claimDueMasters(10, "node-1", NodeTagFilter.NONE);
    assertEquals(1, firstBatch.size());
    recurringStore()
        .commitRecurringExecutions(
            List.of(
                new RecurringExecutionPlan(
                    firstBatch.get(0), List.of(), Instant.now().plusSeconds(3600))));

    List<RecurringClaim> secondBatch =
        jobFixture().claimDueMasters(10, "node-2", NodeTagFilter.NONE);
    assertTrue(secondBatch.isEmpty(), "post-advance, the master must not re-claim");
  }

  // TCK 1b — real-thread concurrent-claim safety used to live here. It was deleted because the
  // store impls' two strategies are too different to share one test: Mongo's claim path stamps
  // a per-row claim_token + claim_expires_at lease (stateful, safe under serial OR parallel
  // calls), while the SQL stores rely on FOR UPDATE SKIP LOCKED which only enforces mutex while
  // the two transactions' lock-hold windows overlap. A common test with no synchronization
  // could not prove either guarantee deterministically. The Mongo flavor lives at
  // MongoRecurringJobStoreContractTest#claimRecurringExecutions_parallelClaimersDoNotDoubleObserve;
  // the SQL flavor lives at AbstractJpaRecurringClaimConcurrencyContract, which uses
  // JpaContainerFixture.runInTransaction + latches to force the lock-hold windows to overlap.

  /**
   * TCK 1c — releaseClaim returns the row to the eligible pool without changing next_fire. SQL
   * stores satisfy this trivially (transaction-scoped row lock); Mongo must clear the claim_token /
   * claim_expires_at so peers can see the row again.
   */
  @Test
  void releaseClaim_makesClaimedRowImmediatelyEligibleAgain() {
    UUID id = UuidV7Factory.create();
    Instant pastDue = Instant.now().minusSeconds(60);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", pastDue), List.of());

    var firstBatch = jobFixture().claimDueMasters(10, "node-1", NodeTagFilter.NONE);
    assertEquals(1, firstBatch.size(), "the past-due master must be claimable initially");

    // Without releaseClaim a Mongo lease would hide the row for CLAIM_LEASE_SECONDS; calling
    // releaseClaim drops the lease so the next claim cycle sees it again immediately. The
    // next_fire value must be unchanged — the row goes back to its original schedule.
    recurringStore().releaseClaim(firstBatch.get(0));

    List<RecurringClaim> secondBatch =
        jobFixture().claimDueMasters(10, "node-2", NodeTagFilter.NONE);
    assertEquals(1, secondBatch.size(), "released claim must be observable on the next cycle");
    assertEquals(
        id,
        secondBatch.get(0).definition().id(),
        "the same master id must reappear in the second claim");
  }

  /** TCK 2 — atomic next-fire advance: the master's next_fire strictly increases. */
  @Test
  void advanceNextFire_makesFutureClaimsSkipTheRow() {
    UUID id = UuidV7Factory.create();
    // Truncate to milliseconds because some stores (notably MongoDB) persist Dates with
    // millisecond precision, so sub-millisecond nanos from Instant.now() are dropped on read.
    Instant initialFire = Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(10);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", initialFire), List.of());

    Instant nextFire = initialFire.plusSeconds(3600);
    recurringStore().advanceNextFire(id, nextFire);

    Optional<RecurringJobDefinition> reread = recurringStore().getRecurring(id);
    assertTrue(reread.isPresent());
    assertFalse(
        reread.get().nextFire().isBefore(nextFire),
        () ->
            "next_fire must reflect the advanced value; expected >= "
                + nextFire
                + " but got "
                + reread.get().nextFire());
  }

  /**
   * TCK 3 — catch-up correctness: the master is claimable while past-due, becomes non-claimable
   * once next_fire is moved into the future. The RI's catch-up loop is the consumer; the store
   * contract simply guarantees the underlying primitives.
   */
  @Test
  void catchUp_advancesNextFireAtomicallyThroughManyClaims() {
    UUID id = UuidV7Factory.create();
    Instant pastDue = Instant.now().minusSeconds(600);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", pastDue), List.of());

    // The RI's RecurringJobExecutor processes catch-up children inside a single advance call.
    // The contract validates the primitive: after advanceNextFire to the future, claim is empty.
    recurringStore().advanceNextFire(id, Instant.now().plusSeconds(3600));
    assertTrue(
        jobFixture().claimDueMasters(10, "node-1", NodeTagFilter.NONE).isEmpty(),
        "post-catchup advance should empty the claim batch");
  }

  /** TCK 4a — pause / resume isolation. */
  @Test
  void pauseRecurring_skipsClaimEvenWithPastDueNextFire() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().minusSeconds(60)), List.of());

    assertTrue(recurringStore().pauseRecurring(id));
    assertTrue(
        jobFixture().claimDueMasters(10, "node-1", NodeTagFilter.NONE).isEmpty(),
        "paused masters must not appear in claim");

    assertTrue(recurringStore().resumeRecurring(id));
    assertFalse(
        jobFixture().claimDueMasters(10, "node-1", NodeTagFilter.NONE).isEmpty(),
        "resumed past-due masters must reappear in claim");
  }

  /** TCK 4b — concurrent-admin idempotency: only one of two pause calls flips the row. */
  @Test
  void pauseRecurring_isIdempotentAcrossConcurrentCallers() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());

    assertTrue(recurringStore().pauseRecurring(id));
    assertFalse(
        recurringStore().pauseRecurring(id), "second pause on already-paused master returns false");

    assertTrue(recurringStore().resumeRecurring(id));
    assertFalse(
        recurringStore().resumeRecurring(id),
        "second resume on already-active master returns false");
  }

  /** TCK 5 — cancel / archive atomicity: successful cancel emits an archive row. */
  @Test
  void cancelRecurringAndArchive_writesArchiveSnapshotAtomically() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());

    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
    assertTrue(
        recurringStore().getRecurring(id).isEmpty(), "live row must be gone after cancel/archive");

    // Idempotent: a second cancel on an unknown id returns false.
    assertFalse(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
  }

  /**
   * TCK 5b — archive snapshot correctness: the row that lands in the archive exposes the original
   * business key and archive reason through the correlation read API. Re-creating the same key also
   * proves the bkres slot is freed by the same cancel.
   */
  @Test
  void cancelRecurringAndArchive_archivedRowMatchesLiveSnapshot() {
    String key = "tck-archive-snapshot-" + UUID.randomUUID();
    UUID first = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definitionWithBusinessKey(first, key, "0 0 * * * ?", Instant.now().plusSeconds(60)),
            List.of());

    assertTrue(recurringStore().cancelRecurringAndArchive(first, ArchiveReason.CANCELED));
    assertTrue(recurringStore().findRecurringByBusinessKey(key).isEmpty());
    var archived = recurringStore().findArchivedRecurring(first).orElseThrow();
    assertEquals(first, archived.id());
    assertEquals(key, archived.businessKey());
    assertEquals(ArchiveReason.CANCELED, archived.archiveReason());

    // Re-registering the same key on a fresh id must succeed because the archive snapshot
    // does NOT keep the bkres slot occupied — that's the whole point of moving the row off the
    // live table. If the archive carried a phantom uniqueness lock, this create would fail.
    UUID second = UuidV7Factory.create();
    assertNotNull(
        recurringStore()
            .createRecurring(
                definitionWithBusinessKey(second, key, "0 0 * * * ?", Instant.now()), List.of()));
  }

  /** TCK 5c — archive lookup of an unknown master id is empty. */
  @Test
  void findArchivedRecurring_unknownIdReturnsEmpty() {
    assertTrue(recurringStore().findArchivedRecurring(UuidV7Factory.create()).isEmpty());
  }

  /** TCK 6 — orphan-absence: the bkres entry is removed in the same cancel transaction. */
  @Test
  void cancelRecurringAndArchive_removesAssociatedBkresEntry() {
    UUID id = UuidV7Factory.create();
    String key = "tck-bkres-" + UUID.randomUUID();
    recurringStore()
        .createRecurring(
            definitionWithBusinessKey(id, key, "0 * * * * ?", Instant.now()), List.of());

    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
    // After cancel, findRecurringByBusinessKey must return empty (live row gone) and
    // re-registering the same key must succeed (bkres uniqueness slot is free).
    assertTrue(recurringStore().findRecurringByBusinessKey(key).isEmpty());
    UUID newId = UuidV7Factory.create();
    UUID created =
        recurringStore()
            .createRecurring(
                definitionWithBusinessKey(newId, key, "0 * * * * ?", Instant.now()), List.of());
    assertNotNull(created);
  }

  /**
   * TCK 7 — child lineage (master half): the recurring master's id round-trips so the executor has
   * the value it needs to stamp onto every spawned child's {@code recurring_master_id} column. The
   * child-side half of this contract — actually writing a {@link JobEntity} with {@code
   * recurringMasterId} set after the master is archived, then re-reading it through the cold-table
   * mapper — lives in {@link #bulkInsert_preservesRecurringMasterIdAfterMasterIsArchived}. It needs
   * both the recurring archive capability and the core {@code bulkInsert}/{@code findById}
   * round-trip.
   */
  @Test
  void getRecurring_returnsCompleteDefinitionForChildLineage() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());

    Optional<RecurringJobDefinition> def = recurringStore().getRecurring(id);
    assertTrue(def.isPresent());
    assertEquals(id, def.get().id(), "master id round-trips for child lineage attribution");
  }

  /**
   * TCK 7b — occurrence routing inheritance (master half): execution_target must round-trip on the
   * recurring master so the executor can stamp the same target on each child occurrence.
   */
  @Test
  void getRecurring_returnsExecutionTargetForOccurrenceInheritance() {
    UUID id = UuidV7Factory.create();
    String cron = "0 * * * * ?";
    Instant nextFire = Instant.now().plusSeconds(60);
    recurringStore()
        .createRecurring(
            definitionWithExecutionTarget(id, cron, nextFire, "\u2003virtual  "), List.of());

    Optional<RecurringJobDefinition> def = recurringStore().getRecurring(id);

    assertTrue(def.isPresent());
    assertEquals(ExecutorTargets.VIRTUAL, def.get().executionTarget());
    assertTrue(
        recurringStore()
            .updateRecurring(
                id,
                definitionWithExecutionTarget(id, cron, nextFire, "  platform\u2003"),
                List.of()));
    assertEquals(
        ExecutorTargets.PLATFORM,
        recurringStore().getRecurring(id).orElseThrow().executionTarget());
  }

  /** Misfire policy is part of the durable recurring definition, not executor-local state. */
  @Test
  void createRecurring_roundTripsMisfirePolicy() {
    UUID id = UuidV7Factory.create();
    RecurringMisfirePolicy expected = RecurringMisfirePolicy.catchUp(4);
    recurringStore()
        .createRecurring(
            definitionWithMisfirePolicy(id, "0 * * * * ?", Instant.now().plusSeconds(60), expected),
            List.of());

    RecurringJobDefinition reread = recurringStore().getRecurring(id).orElseThrow();

    assertEquals(expected, reread.misfirePolicy());
  }

  /** Reconciliation updates must replace the stored misfire policy with the new definition. */
  @Test
  void updateRecurring_replacesMisfirePolicy() {
    UUID id = UuidV7Factory.create();
    Instant nextFire = Instant.now().plusSeconds(60);
    recurringStore()
        .createRecurring(
            definitionWithMisfirePolicy(
                id, "0 * * * * ?", nextFire, RecurringMisfirePolicy.catchUp(4)),
            List.of());
    RecurringJobDefinition replacement =
        definitionWithMisfirePolicy(id, "0 * * * * ?", nextFire, RecurringMisfirePolicy.skip());

    assertTrue(recurringStore().updateRecurring(id, replacement, List.of()));
    assertEquals(
        RecurringMisfirePolicy.skip(),
        recurringStore().getRecurring(id).orElseThrow().misfirePolicy());
  }

  /**
   * A registration reads the schedule before it writes. If a node starts the due run in between,
   * the fire time that was read would start the same occurrence again.
   */
  @Test
  void updatesThatKeepCronAndZoneKeepTheStoredFireTime() {
    for (boolean preserveTarget : List.of(false, true)) {
      UUID id = UuidV7Factory.create();
      Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
      var read = definition(id, "0 * * * * ?", due);
      recurringStore().createRecurring(read, List.of());
      Instant next = due.plusSeconds(3600);
      var claim = jobFixture().claimDueMasters(1, "node", NodeTagFilter.NONE).get(0);
      recurringStore()
          .commitRecurringExecutions(List.of(new RecurringExecutionPlan(claim, List.of(), next)));

      var changed =
          definitionWithMisfirePolicy(id, "0 * * * * ?", due, RecurringMisfirePolicy.skip());
      assertTrue(update(id, changed, preserveTarget));

      var stored = recurringStore().getRecurring(id).orElseThrow();
      assertEquals(next, stored.nextFire(), "preserveTarget=" + preserveTarget);
      assertEquals(RecurringMisfirePolicy.skip(), stored.misfirePolicy());
    }
  }

  @Test
  void updatesThatChangeCronOrZoneStoreTheGivenFireTime() {
    for (boolean preserveTarget : List.of(false, true)) {
      for (var schedule :
          List.of(List.of("0 15 * * * ?", "UTC"), List.of("0 * * * * ?", "Asia/Tokyo"))) {
        UUID id = UuidV7Factory.create();
        Instant fire = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS);
        var read = definition(id, "0 * * * * ?", fire);
        recurringStore().createRecurring(read, List.of());

        var changed = withSchedule(read, schedule.get(0), schedule.get(1), fire.minusSeconds(60));
        assertTrue(update(id, changed, preserveTarget));

        var stored = recurringStore().getRecurring(id).orElseThrow();
        assertEquals(schedule, List.of(stored.cronExpr(), stored.zoneId()));
        assertEquals(
            changed.nextFire(), stored.nextFire(), schedule + ", preserveTarget=" + preserveTarget);
      }
    }
  }

  private boolean update(UUID id, RecurringJobDefinition definition, boolean preserveTarget) {
    return preserveTarget
        ? recurringStore().updateRecurringPreservingExecutionTarget(id, definition, List.of())
        : recurringStore().updateRecurring(id, definition, List.of());
  }

  /**
   * A fired run needs a permit of the stored resource, so an update must also be able to clear it.
   */
  @Test
  void updateRecurring_replacesAndClearsTheResource() {
    UUID id = UuidV7Factory.create();
    recurringStore().createRecurring(definitionWithResource(id, "export"), List.of());
    assertEquals("export", recurringStore().getRecurring(id).orElseThrow().resourceName());

    assertTrue(
        recurringStore().updateRecurring(id, definitionWithResource(id, "report"), List.of()));
    assertEquals("report", recurringStore().getRecurring(id).orElseThrow().resourceName());
    assertTrue(recurringStore().updateRecurring(id, definitionWithResource(id, null), List.of()));
    assertNull(recurringStore().getRecurring(id).orElseThrow().resourceName());

    assertTrue(
        recurringStore()
            .updateRecurringPreservingExecutionTarget(
                id, definitionWithResource(id, "export"), List.of()));
    assertEquals("export", recurringStore().getRecurring(id).orElseThrow().resourceName());
    assertTrue(
        recurringStore()
            .updateRecurringPreservingExecutionTarget(
                id, definitionWithResource(id, null), List.of()));
    assertNull(recurringStore().getRecurring(id).orElseThrow().resourceName());
  }

  /**
   * TCK 7c — two concurrent {@code createRecurring} calls with the same business key must not both
   * succeed. Stores enforce through their shared {@code scheduler_business_key_reservation}
   * structure; the contract is store-agnostic: the second create raises.
   */
  @Test
  void createRecurring_rejectsDuplicateActiveBusinessKey() {
    String key = "tck-dup-" + UUID.randomUUID();
    recurringStore()
        .createRecurring(
            definitionWithBusinessKey(UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
            List.of());

    assertThrows(
        RuntimeException.class,
        () ->
            recurringStore()
                .createRecurring(
                    definitionWithBusinessKey(
                        UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
                    List.of()),
        "second createRecurring with the same active business key must be rejected");
  }

  /**
   * TCK 7d — queue jobs and recurring masters share one active business-key namespace. A queue job
   * that already owns a key must prevent a recurring master from claiming the same key.
   */
  @Test
  void createRecurring_rejectsBusinessKeyHeldByActiveQueueJob() {
    String key = "tck-queue-to-recurring-" + UUID.randomUUID();
    jobFixture().persist(queueJobWithBusinessKey(key));

    assertThrows(
        RuntimeException.class,
        () ->
            recurringStore()
                .createRecurring(
                    definitionWithBusinessKey(
                        UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
                    List.of()),
        "an active queue job and recurring master must not share a business key");
  }

  /**
   * TCK 7e — the shared active business-key namespace is symmetric. A recurring master that already
   * owns a key must prevent a queue job from claiming it.
   */
  @Test
  void createQueueJob_rejectsBusinessKeyHeldByRecurringMaster() {
    String key = "tck-recurring-to-queue-" + UUID.randomUUID();
    recurringStore()
        .createRecurring(
            definitionWithBusinessKey(UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
            List.of());

    assertThrows(
        RuntimeException.class,
        () -> jobFixture().persist(queueJobWithBusinessKey(key)),
        "a recurring master and active queue job must not share a business key");
  }

  /** TCK 7f — a terminal queue job releases its key for a recurring master. */
  @Test
  void terminalQueueJob_releasesBusinessKeyForRecurringMaster() {
    String key = "tck-terminal-to-recurring-" + UUID.randomUUID();
    JobEntity queueJob = jobFixture().persist(queueJobWithBusinessKey(key));
    assertTrue(
        jobFixture()
            .store()
            .compareAndSwapStatus(queueJob.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    Instant now = Instant.now();
    assertTrue(jobFixture().store().markJobSucceededMinimal(queueJob.getId(), now, now, 0L, 0L));

    UUID recurringId = UuidV7Factory.create();
    assertEquals(
        recurringId,
        recurringStore()
            .createRecurring(
                definitionWithBusinessKey(recurringId, key, "0 * * * * ?", Instant.now()),
                List.of()));
  }

  /** TCK 7g — canceling a recurring master releases its key for a queue job. */
  @Test
  void canceledRecurringMaster_releasesBusinessKeyForQueueJob() {
    String key = "tck-canceled-to-queue-" + UUID.randomUUID();
    UUID recurringId = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definitionWithBusinessKey(recurringId, key, "0 * * * * ?", Instant.now()), List.of());
    assertTrue(recurringStore().cancelRecurringAndArchive(recurringId, ArchiveReason.CANCELED));

    assertEquals(key, jobFixture().persist(queueJobWithBusinessKey(key)).getBusinessKey());
  }

  /**
   * TCK 7h — simultaneous queue and recurring creates for one key must serialize through the same
   * reservation primitive. Exactly one contender succeeds; the other observes a duplicate-key
   * failure, with no interval in which both active owners become durable.
   */
  @Test
  void concurrentQueueAndRecurringCreate_exactlyOneOwnsBusinessKey() {
    String key = "tck-cross-type-race-" + UUID.randomUUID();
    AtomicInteger successes = new AtomicInteger();
    JobEntity queueJob = queueJobWithBusinessKey(key);

    List<Throwable> results =
        ConcurrentTestRunner.runAll(
            Duration.ofSeconds(15),
            () -> {
              jobFixture().persist(queueJob);
              successes.incrementAndGet();
            },
            () -> {
              recurringStore()
                  .createRecurring(
                      definitionWithBusinessKey(
                          UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
                      List.of());
              successes.incrementAndGet();
            });

    assertEquals(1, successes.get(), "exactly one cross-type create must succeed");
    assertEquals(
        1L,
        results.stream().filter(Objects::nonNull).count(),
        "the losing cross-type create must report one duplicate-key failure");
    // Read the queue job's own row. The holder lookup reads the reservation, which names one owner,
    // so it cannot see a queue job that stayed active after the recurring master took the key.
    // The store sets the id before it writes, so a failed create still leaves it on the entity.
    boolean queueOwns =
        queueJob.getId() != null && jobFixture().store().findById(queueJob.getId()).isPresent();
    boolean recurringOwns = recurringStore().findRecurringByBusinessKey(key).isPresent();
    assertTrue(queueOwns ^ recurringOwns, "exactly one active owner must remain durable");
  }

  /**
   * TCK 7i — bulk FAILED-to-PENDING recovery restores the resurrected queue job's claim on the
   * shared active business-key namespace. A recurring master created after the bulk reset must be
   * rejected exactly as if the queue job had been enqueued fresh.
   */
  @Test
  void bulkResetFailedToPending_restoresBusinessKeyAgainstRecurringMaster() {
    String key = "tck-bulk-reset-to-recurring-" + UUID.randomUUID();
    String tag = "tck-bulk-reset-" + UUID.randomUUID();
    JobEntity queueJob = jobFixture().newPendingJob(tag);
    queueJob.setBusinessKey(key);
    JobEntity saved = jobFixture().persist(queueJob);
    assertTrue(
        jobFixture()
            .store()
            .compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    assertTrue(
        jobFixture()
            .store()
            .compareAndSwapStatus(
                saved.getId(), JobStatus.RUNNING, JobStatus.FAILED, "tck bulk-reset fixture"));

    assertEquals(
        1, jobFixture().store().resetFailedToPending(JobFilter.builder().tags(tag).build(), 10));

    assertThrows(
        RuntimeException.class,
        () ->
            recurringStore()
                .createRecurring(
                    definitionWithBusinessKey(
                        UuidV7Factory.create(), key, "0 * * * * ?", Instant.now()),
                    List.of()),
        "a bulk-resurrected queue job must reclaim its business key against recurring masters");
  }

  /**
   * TCK 8 — claim honors require/exclude tag filters. Tags persist via {@link TagStore} after
   * {@code createRecurring}, and {@code claimRecurringExecutions} must filter on them the same way
   * the one-shot claim path does.
   */
  @Test
  void claimRecurringExecutions_honorsRequireAndExcludeTagFilters() {
    UUID gpuMaster = UuidV7Factory.create();
    UUID cpuMaster = UuidV7Factory.create();
    Instant pastDue = Instant.now().minusSeconds(60);
    recurringStore().createRecurring(definition(gpuMaster, "0 * * * * ?", pastDue), List.of());
    recurringStore().createRecurring(definition(cpuMaster, "0 * * * * ?", pastDue), List.of());
    tagStore().insertTags(gpuMaster, List.of("gpu"));
    tagStore().insertTags(cpuMaster, List.of("cpu"));

    NodeTagFilter requireGpu = new NodeTagFilter(List.of(" GPU "), List.of());
    List<RecurringClaim> required = jobFixture().claimDueMasters(10, "node-gpu", requireGpu);
    assertEquals(1, required.size(), "only the gpu master matches a gpu require-filter");
    assertEquals(gpuMaster, required.get(0).definition().id());

    NodeTagFilter excludeGpu = new NodeTagFilter(List.of(), List.of(" GPU "));
    List<RecurringClaim> filtered = jobFixture().claimDueMasters(10, "node-no-gpu", excludeGpu);
    assertEquals(1, filtered.size(), "only the cpu master remains when gpu is excluded");
    assertEquals(cpuMaster, filtered.get(0).definition().id());
  }

  /** Nodes with different code can share a store, so a claim says which annotations it knows. */
  @Test
  void claimSkipsAnnotationMastersWhoseKeyIsNotNamed() {
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    UUID declared = annotationMaster("declared", 2, due);
    UUID foreign = annotationMaster("foreign", 4, due);
    UUID withoutKey = annotationMaster(null, 4, due);
    UUID code = master("code", 2, due, List.of("billing"));
    UUID codeWithoutKey = master(null, 2, due, List.of());

    assertEquals(Set.of(code, codeWithoutKey), dueFor(Set.of()));
    assertEquals(Set.of(code, codeWithoutKey, declared), dueFor(Set.of("declared", "unknown")));
    assertEquals(Set.of(code, codeWithoutKey, foreign), dueFor(Set.of("foreign")));
    assertEquals(due, recurringStore().getRecurring(withoutKey).orElseThrow().nextFire());
  }

  /** No node may fire these, so they stay overdue and come first on every poll. */
  @Test
  void annotationMastersWhoseKeyIsNotNamedDoNotDelayOthers() {
    Instant due = Instant.now().minusSeconds(60);
    for (int i = 0; i < 40; i++) {
      annotationMaster("foreign-" + i, 4, due);
    }
    UUID declared = annotationMaster("declared", 2, due);

    // One scan with limit 2 looks at no more than 32 masters.
    var scan = claimNaming(Set.of("declared"), 2, null, master -> true);

    assertEquals(List.of(declared), ids(scan));
    assertNull(scan.resumeAfter(), "nothing is left to look at");
  }

  /** More keys than any database takes as parameters of one statement. */
  @Test
  void claimAcceptsManyKeysAndKeepsTheClaimOrder() {
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    List<UUID> expected = new ArrayList<>();
    expected.add(annotationMaster(manyKey(2199), 4, due));
    expected.add(annotationMaster(manyKey(0), 4, due.plusSeconds(1)));
    expected.add(master("code", 3, due, List.of()));
    expected.add(annotationMaster(manyKey(500), 3, due.plusSeconds(1)));
    expected.add(annotationMaster(manyKey(499), 2, due));
    expected.add(annotationMaster(manyKey(1000), 2, due.plusSeconds(1)));
    expected.add(annotationMaster(manyKey(999), 2, due.plusSeconds(2)));
    annotationMaster("foreign", 4, due);

    List<UUID> fired = new ArrayList<>();
    for (int poll = 0; poll < expected.size() && fired.size() < expected.size(); poll++) {
      var scan = claimNaming(manyKeys(), 2, null, master -> true);
      fired.addAll(ids(scan));
      recurringStore()
          .commitRecurringExecutions(
              scan.claims().stream()
                  .map(
                      claim ->
                          new RecurringExecutionPlan(
                              claim, List.of(), Instant.now().plusSeconds(3600)))
                  .toList());
    }

    assertEquals(expected, fired);
  }

  @Test
  void scansWithManyKeysLookAtEveryMasterOnce() {
    Instant due = Instant.now().minusSeconds(60);
    Set<UUID> expected = new HashSet<>();
    for (int i = 0; i < 36; i++) {
      expected.add(annotationMaster(manyKey(i * 61), 2 + i % 3, due.plusSeconds(i % 5)));
    }
    for (int i = 0; i < 4; i++) {
      expected.add(master("code-" + i, 2 + i % 3, due, List.of()));
    }

    List<UUID> seen = new ArrayList<>();
    RecurringScanPosition position = null;
    for (int scans = 0; scans == 0 || position != null && scans < 20; scans++) {
      var scan =
          claimNaming(
              manyKeys(),
              1,
              position,
              master -> {
                seen.add(master.id());
                return false;
              });
      position = scan.resumeAfter();
    }

    assertNull(position, "the last scan reaches the end");
    assertEquals(expected.size(), seen.size(), "a master was seen twice or not at all");
    assertEquals(expected, Set.copyOf(seen));
  }

  /** An overdue master that no claim returns would keep the scheduler polling without a pause. */
  @Test
  void earliestNextFireSkipsAnnotationMastersWhoseKeyIsNotNamed() {
    Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    annotationMaster("foreign", 2, now.minusSeconds(60));
    annotationMaster(null, 2, now.minusSeconds(60));

    assertEquals(Optional.empty(), recurringStore().findEarliestRecurringNextFire(Set.of()));
    assertEquals(Optional.empty(), recurringStore().findEarliestRecurringNextFire(manyKeys()));

    annotationMaster(manyKey(2199), 2, now.plusSeconds(100));
    annotationMaster(manyKey(0), 2, now.plusSeconds(200));
    master("code", 2, now.plusSeconds(300), List.of());

    assertEquals(
        Optional.of(now.plusSeconds(300)),
        recurringStore().findEarliestRecurringNextFire(Set.of()));
    assertEquals(
        Optional.of(now.plusSeconds(200)),
        recurringStore().findEarliestRecurringNextFire(Set.of(manyKey(0))));
    assertEquals(
        Optional.of(now.plusSeconds(100)),
        recurringStore().findEarliestRecurringNextFire(manyKeys()));
  }

  @Test
  void annotationKeysAreThoseOfTheLiveTaggedMasters() {
    Instant fire = Instant.now().plusSeconds(60);
    assertEquals(Set.of(), recurringStore().findRecurringAnnotationKeys());
    annotationMaster("active", 2, fire);
    assertTrue(recurringStore().pauseRecurring(annotationMaster("paused", 2, fire)));
    annotationMaster(null, 2, fire);
    master("code", 2, fire, List.of("billing"));
    recurringStore()
        .cancelRecurringAndArchive(annotationMaster("canceled", 2, fire), ArchiveReason.CANCELED);

    assertEquals(Set.of("active", "paused"), recurringStore().findRecurringAnnotationKeys());
  }

  /**
   * Tag rows attached to a recurring master are removed when the master is canceled. The SQL stores
   * do not carry a {@code fk_job_tag_job} foreign key because tags are polymorphic across {@code
   * scheduler_job} and {@code scheduler_recurring_job}; the cancel path must delete the tag rows
   * explicitly. Mongo embeds tags in the doc, so this is automatic — both impls must satisfy the
   * contract.
   */
  @Test
  void cancelRecurringAndArchive_removesAttachedTagRows() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());
    tagStore().insertTags(id, List.of("orphan-test"));

    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));

    // Re-tagging a fresh master with the same tag should find only that master, never the
    // canceled one (which would happen if tag rows were leaking from prior cancels).
    UUID fresh = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definition(fresh, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());
    tagStore().insertTags(fresh, List.of("orphan-test"));
    int canceledByTag = recurringStore().cancelRecurringJobsByTag("orphan-test");
    assertEquals(1, canceledByTag, "tag query must see only the live master, not the orphaned id");
  }

  /**
   * TCK 9 — {@code cancelRecurringJobsByTag} finds masters whose tags were added through {@link
   * TagStore} and leaves untagged masters alone. Catches the Mongo-side regression where {@code
   * insertTags} wrote to the wrong collection and the cancel-by-tag query saw zero rows.
   */
  @Test
  void cancelRecurringJobsByTag_cancelsTaggedMastersOnly() {
    UUID legacy = UuidV7Factory.create();
    UUID survivor = UuidV7Factory.create();
    Instant future = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(definition(legacy, "0 * * * * ?", future), List.of());
    recurringStore().createRecurring(definition(survivor, "0 * * * * ?", future), List.of());
    tagStore().insertTags(legacy, List.of("legacy"));

    int canceled = recurringStore().cancelRecurringJobsByTag("legacy");
    assertEquals(1, canceled, "only the legacy-tagged master is canceled");
    assertTrue(recurringStore().getRecurring(legacy).isEmpty());
    assertTrue(recurringStore().getRecurring(survivor).isPresent());
  }

  @Test
  void schedulerCancellationMatchesBothRequestedAndNormalizedTags() {
    UUID legacy = UuidV7Factory.create();
    UUID canonical = UuidV7Factory.create();
    UUID both = UuidV7Factory.create();
    UUID survivor = UuidV7Factory.create();
    Instant future = Instant.now().plusSeconds(60);
    for (UUID id : List.of(legacy, canonical, both, survivor)) {
      recurringStore().createRecurring(definition(id, "0 * * * * ?", future), List.of());
    }
    tagStore().insertTags(legacy, List.of("OPS"));
    tagStore().insertTags(canonical, List.of("ops"));
    tagStore().insertTags(both, List.of("OPS", "ops"));
    tagStore().insertTags(survivor, List.of("other"));

    assertEquals(
        3,
        recurringStore()
            .cancelRecurringJobsByApplicationTag("OPS", tag -> tag.toLowerCase(Locale.ROOT)));
    for (UUID id : List.of(legacy, canonical, both)) {
      assertTrue(recurringStore().findArchivedRecurring(id).isPresent());
    }
    assertTrue(recurringStore().getRecurring(survivor).isPresent());
  }

  /**
   * Annotation-orphan cleanup only cancels masters carrying the annotation tag whose business key
   * is absent from the known set and whose creation time is strictly before the node-start cutoff.
   * An empty known set still preserves programmatic masters and masters created after the cutoff.
   * Multiple tags on a master must not increase the cancellation count.
   *
   * <p>Creation times are set directly on each definition. The cutoff is truncated to milliseconds
   * because MongoDB persists Dates at millisecond precision.
   */
  @Test
  void cancelOrphanedRecurringAnnotationJobs_honorsKnownSetCutoffAndAnnotationTag() {
    Instant cutoff = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    Instant beforeCutoff = cutoff.minusSeconds(60);
    Instant afterCutoff = cutoff.plusSeconds(60);

    String keyA = "tck-orphan-a-" + UUID.randomUUID();
    String keyB = "tck-orphan-b-" + UUID.randomUUID();
    String keyC = "tck-orphan-c-" + UUID.randomUUID();
    String keyD = "tck-orphan-d-" + UUID.randomUUID();
    String keyE = "tck-orphan-e-" + UUID.randomUUID();
    UUID idA = UuidV7Factory.create();
    UUID idB = UuidV7Factory.create();
    UUID idC = UuidV7Factory.create();
    UUID idD = UuidV7Factory.create();
    UUID idE = UuidV7Factory.create();
    Instant fire = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(orphanCandidate(idA, keyA, fire, beforeCutoff), List.of());
    tagStore().insertTags(idA, List.of(RecurringJobStore.ANNOTATION_TAG));
    recurringStore().createRecurring(orphanCandidate(idB, keyB, fire, beforeCutoff), List.of());
    tagStore().insertTags(idB, List.of(RecurringJobStore.ANNOTATION_TAG, "billing"));
    recurringStore().createRecurring(orphanCandidate(idC, keyC, fire, afterCutoff), List.of());
    tagStore().insertTags(idC, List.of(RecurringJobStore.ANNOTATION_TAG));

    recurringStore().createRecurring(orphanCandidate(idD, keyD, fire, beforeCutoff), List.of());
    tagStore().insertTags(idD, List.of("billing"));
    recurringStore().createRecurring(orphanCandidate(idE, keyE, fire, beforeCutoff), List.of());

    // keyA is known (survives), keyB is unknown + before cutoff (canceled), keyC is unknown but
    // after cutoff (exempt — registered after this node started).
    int firstPass = recurringStore().cancelOrphanedRecurringAnnotationJobs(Set.of(keyA), cutoff);
    assertEquals(1, firstPass, "only the unknown, before-cutoff master (keyB) is canceled");
    assertTrue(recurringStore().getRecurring(idA).isPresent(), "known key survives cleanup");
    assertTrue(recurringStore().getRecurring(idB).isEmpty(), "unknown + before-cutoff is canceled");
    assertTrue(
        recurringStore().getRecurring(idC).isPresent(),
        "after-cutoff master is exempt even when unknown");

    assertTrue(
        recurringStore().getRecurring(idD).isPresent(),
        "programmatic masters (no annotation tag) are never canceled by the annotation clean-up");
    assertTrue(
        recurringStore().getRecurring(idE).isPresent(),
        "programmatic masters (no annotation tag) are never canceled by the annotation clean-up");

    // Empty known set: keyA is canceled too, while keyC remains protected by the cutoff.
    // Programmatic masters D and E remain protected by the annotation-tag requirement.
    int secondPass = recurringStore().cancelOrphanedRecurringAnnotationJobs(Set.of(), cutoff);
    assertEquals(
        1, secondPass, "empty known set cancels the remaining before-cutoff master (keyA)");
    assertTrue(recurringStore().getRecurring(idA).isEmpty(), "empty known set cancels keyA");
    assertTrue(
        recurringStore().getRecurring(idC).isPresent(), "created_at cutoff still spares keyC");
    assertTrue(
        recurringStore().getRecurring(idD).isPresent(),
        "programmatic masters (no annotation tag) are never canceled by the annotation clean-up");
    assertTrue(
        recurringStore().getRecurring(idE).isPresent(),
        "programmatic masters (no annotation tag) are never canceled by the annotation clean-up");
  }

  /**
   * A child job created after its recurring master is archived must retain the durable lineage id.
   * This mirrors natural cron exhaustion: the executor archives the exhausted master before it
   * bulk-inserts the final child occurrence.
   */
  @Test
  void bulkInsert_preservesRecurringMasterIdAfterMasterIsArchived() {
    UUID masterId = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definition(masterId, "0 * * * * ?", Instant.now().plusSeconds(3600)), List.of());
    assertTrue(recurringStore().cancelRecurringAndArchive(masterId, ArchiveReason.EXHAUSTED));

    JobEntity child = jobFixture().newPendingJob();
    child.setRecurringMasterId(masterId);
    jobFixture().store().bulkInsert(List.of(child));

    JobEntity reread = jobFixture().store().findById(child.getId()).orElseThrow();
    assertEquals(
        masterId,
        reread.getRecurringMasterId(),
        "recurring_master_id must round-trip through the child INSERT and the row mapper");
  }

  @Test
  void recurringSearchAppliesTagStatusAndAbsentPropertyConstraints() {
    UUID included = UuidV7Factory.create();
    UUID excluded = UuidV7Factory.create();
    Instant fire = Instant.parse("2027-01-01T00:00:00Z");
    recurringStore().createRecurring(definition(included, "0 * * * * ?", fire), List.of());
    recurringStore().createRecurring(definition(excluded, "0 * * * * ?", fire), List.of());
    tagStore().insertTags(included, List.of("tenant-a"));
    tagStore().insertTags(excluded, List.of("tenant-b"));
    recurringStore().pauseRecurring(included);
    JobFilter filter = JobFilter.builder().tags("tenant-a").statuses(JobStatus.PAUSED).build();
    assertEquals(
        List.of(included),
        recurringStore().searchRecurring(filter, 10, 0).stream()
            .map(RecurringJobDefinition::id)
            .toList());
    assertEquals(1L, recurringStore().countRecurring(filter));
    JobFilter missingProperty = filter.toBuilder().propertyEquals("tenant", "absent").build();
    assertTrue(recurringStore().searchRecurring(missingProperty, 10, 0).isEmpty());
    assertEquals(0L, recurringStore().countRecurring(missingProperty));
    assertTrue(
        recurringStore()
            .searchRecurring(filter.toBuilder().statuses(JobStatus.PENDING).build(), 10, 0)
            .isEmpty());
    assertTrue(
        recurringStore()
            .searchRecurring(filter.toBuilder().parentJobId(included).build(), 10, 0)
            .isEmpty());
  }

  @Test
  void recurringSearchCursorVisitsEveryMasterForEverySort() {
    Instant fire = Instant.parse("2027-01-01T00:00:00Z");
    Set<UUID> expected = new HashSet<>();
    for (int i = 0; i < 3; i++) {
      UUID id = UuidV7Factory.create();
      expected.add(id);
      recurringStore().createRecurring(definition(id, "0 * * * * ?", fire), List.of());
      if (i == 0) recurringStore().pauseRecurring(id);
    }
    for (var field : JobQuerySortField.values()) {
      for (boolean ascending : List.of(true, false)) {
        JobFilter filter = JobFilter.builder().sortField(field).sortAscending(ascending).build();
        Set<UUID> seen = new HashSet<>();
        for (int page = 0; page < 4; page++) {
          List<RecurringJobDefinition> rows = recurringStore().searchRecurring(filter, 1, 0);
          if (rows.isEmpty()) break;
          RecurringJobDefinition last = rows.get(0);
          assertTrue(seen.add(last.id()), "cursor repeated a master");
          String value =
              switch (field) {
                case CREATED_AT, UPDATED_AT -> last.createdAt().toString();
                case SCHEDULED_TIME -> last.nextFire().toString();
                case PRIORITY -> Integer.toString(last.priority());
                case STATUS -> last.paused() ? "PAUSED" : "PENDING";
              };
          filter =
              filter.toBuilder()
                  .cursor(new JobQueryCursor(field, ascending, value, last.id()).encode())
                  .build();
        }
        assertEquals(expected, seen, field + " ascending=" + ascending);
      }
    }
  }

  @Test
  void createRecurringStoresDistinctTags() {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definition(id, "0 * * * * ?", Instant.now()), List.of("billing", "reports", "billing"));
    assertEquals(1L, countTagged("billing"));
    assertEquals(1L, countTagged("reports"));
  }

  @Test
  void updateRecurringReplacesAllTagsAndAcceptsIdenticalWrites() {
    UUID id = UuidV7Factory.create();
    var master = definition(id, "0 * * * * ?", Instant.now());
    var store = recurringStore();
    store.createRecurring(master, List.of("old", "stale"));
    var tags = List.of("billing", "reports");
    assertTrue(store.updateRecurring(id, master, tags));
    assertTrue(store.updateRecurring(id, master, tags));
    assertEquals(0L, countTagged("old"));
    assertEquals(0L, countTagged("stale"));
    assertEquals(1L, countTagged("billing"));
    assertEquals(1L, countTagged("reports"));
    assertTrue(store.updateRecurring(id, master, List.of()));
    assertEquals(0L, countTagged("billing"));
    assertEquals(0L, countTagged("reports"));
  }

  @Test
  void preservingTargetReplacesAllTagsAndAcceptsIdenticalWrites() {
    UUID id = UuidV7Factory.create();
    var master = definition(id, "0 * * * * ?", Instant.now());
    var store = recurringStore();
    store.createRecurring(master, List.of("old", "stale"));
    var tags = List.of("billing", "reports");
    assertTrue(store.updateRecurringPreservingExecutionTarget(id, master, tags));
    assertTrue(store.updateRecurringPreservingExecutionTarget(id, master, tags));
    assertEquals(0L, countTagged("old"));
    assertEquals(0L, countTagged("stale"));
    assertEquals(1L, countTagged("billing"));
    assertEquals(1L, countTagged("reports"));
    assertTrue(store.updateRecurringPreservingExecutionTarget(id, master, List.of()));
    assertEquals(0L, countTagged("billing"));
    assertEquals(0L, countTagged("reports"));
  }

  @Test
  void replaceRecurringTagsLeavesADifferentTemplateAlone() {
    UUID id = UuidV7Factory.create();
    Instant fire = Instant.now().plusSeconds(60);
    var store = recurringStore();
    var expected = definition(id, "0 * * * * ?", fire);
    store.createRecurring(definition(id, "0 15 * * * ?", fire), List.of("reports"));
    var stored = store.getRecurring(id).orElseThrow();

    assertEquals(stored, store.replaceRecurringTags(expected, List.of("billing")).orElseThrow());
    assertEquals(1L, countTagged("reports"));
    assertEquals(0L, countTagged("billing"));
  }

  @Test
  void replaceRecurringTagsPreservesAdvancedNextFireAndCanClearTags() {
    UUID id = UuidV7Factory.create();
    Instant fire = Instant.parse("2027-01-01T00:00:00Z");
    Instant advanced = fire.plusSeconds(60);
    var store = recurringStore();
    var expected = definition(id, "0 * * * * ?", fire);
    store.createRecurring(expected, List.of("old"));
    store.advanceNextFire(id, advanced);
    var replaced = store.replaceRecurringTags(expected, List.of("billing", "reports", "billing"));
    assertEquals(advanced, replaced.orElseThrow().nextFire());
    assertEquals(0L, countTagged("old"));
    assertEquals(1L, countTagged("billing"));
    assertEquals(1L, countTagged("reports"));
    var unchanged = store.replaceRecurringTags(expected, List.of("reports", "billing"));
    assertEquals(advanced, unchanged.orElseThrow().nextFire());
    assertTrue(store.replaceRecurringTags(expected, List.of()).isPresent());
    assertTrue(store.replaceRecurringTags(expected, List.of()).isPresent());
    assertEquals(0L, countTagged("billing"));
    assertEquals(0L, countTagged("reports"));
    assertEquals(advanced, store.getRecurring(id).orElseThrow().nextFire());
  }

  @Test
  void replaceRecurringTagsRejectsMissingMasterEvenForEmptyTags() {
    UUID id = UuidV7Factory.create();
    var expected = definition(id, "0 * * * * ?", Instant.now());
    assertTrue(recurringStore().replaceRecurringTags(expected, List.of("billing")).isEmpty());
    assertTrue(recurringStore().replaceRecurringTags(expected, List.of()).isEmpty());
  }

  @Test
  void orphanCleanupFollowsReplacedAnnotationTag() {
    UUID code = UuidV7Factory.create();
    UUID annotated = UuidV7Factory.create();
    Instant cutoff = Instant.now();
    Instant created = cutoff.minusSeconds(60);
    Instant fire = cutoff.plusSeconds(60);
    var store = recurringStore();
    var annotation = List.of(RecurringJobStore.ANNOTATION_TAG);
    store.createRecurring(orphanCandidate(code, "code", fire, created), annotation);
    store.createRecurring(orphanCandidate(annotated, "annotated", fire, created), List.of());
    assertTrue(
        store
            .replaceRecurringTags(store.getRecurring(code).orElseThrow(), List.of("billing"))
            .isPresent());
    assertTrue(
        store
            .replaceRecurringTags(store.getRecurring(annotated).orElseThrow(), annotation)
            .isPresent());

    assertEquals(1, store.cancelOrphanedRecurringAnnotationJobs(Set.of(), cutoff));
    assertTrue(store.getRecurring(code).isPresent());
    assertTrue(store.getRecurring(annotated).isEmpty());
  }

  private long countTagged(String tag) {
    return recurringStore().countRecurring(JobFilter.builder().tags(tag).build());
  }

  private RecurringJobDefinition orphanCandidate(
      UUID id, String businessKey, Instant nextFire, Instant createdAt) {
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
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
        RecurringOverlapPolicy.ALLOW);
  }

  private UUID annotationMaster(String businessKey, int priority, Instant nextFire) {
    return master(
        businessKey, priority, nextFire, List.of(RecurringJobStore.ANNOTATION_TAG, "sig:1"));
  }

  private UUID master(String businessKey, int priority, Instant nextFire, List<String> tags) {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            new RecurringJobDefinition(
                id,
                "0 * * * * ?",
                "UTC",
                nextFire,
                false,
                null,
                priority,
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
                Instant.now(),
                null,
                false,
                RecurringMisfirePolicy.defaults(),
                RecurringOverlapPolicy.ALLOW),
            tags);
    return id;
  }

  private static String manyKey(int number) {
    return "key-%04d".formatted(number);
  }

  private static Set<String> manyKeys() {
    return IntStream.range(0, 2200)
        .mapToObj(AbstractRecurringJobStoreContract::manyKey)
        .collect(Collectors.toSet());
  }

  private Set<UUID> dueFor(Set<String> annotationKeys) {
    var scan = claimNaming(annotationKeys, 20, null, master -> true);
    scan.claims().forEach(recurringStore()::releaseClaim);
    return Set.copyOf(ids(scan));
  }

  private RecurringClaimScan claimNaming(
      Set<String> annotationKeys,
      int limit,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    return recurringStore()
        .claimRecurringExecutions(
            limit, "node", NodeTagFilter.NONE, annotationKeys, resumeAfter, accept);
  }

  private static List<UUID> ids(RecurringClaimScan scan) {
    return scan.claims().stream().map(claim -> claim.definition().id()).toList();
  }

  private JobEntity queueJobWithBusinessKey(String businessKey) {
    JobEntity job = jobFixture().newPendingJob();
    job.setBusinessKey(businessKey);
    return job;
  }

  /** Builds a recurring master with the fixture's no-op task. */
  protected RecurringJobDefinition definition(UUID id, String cron, Instant nextFire) {
    return definitionWithExecutionTarget(id, cron, nextFire, null);
  }

  private RecurringJobDefinition definitionWithExecutionTarget(
      UUID id, String cron, Instant nextFire, String executionTarget) {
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
        null,
        null,
        executionTarget,
        Instant.now(),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  protected RecurringJobDefinition definitionWithBusinessKey(
      UUID id, String businessKey, String cron, Instant nextFire) {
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
        Instant.now(),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  protected RecurringJobDefinition definitionWithResource(UUID id, String resourceName) {
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        Instant.now().plusSeconds(60),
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
        null,
        resourceName,
        null,
        Instant.now(),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static RecurringJobDefinition withSchedule(
      RecurringJobDefinition original, String cron, String zone, Instant nextFire) {
    return new RecurringJobDefinition(
        original.id(),
        cron,
        zone,
        nextFire,
        original.paused(),
        original.pausedAt(),
        original.priority(),
        original.maxRetries(),
        original.backoffPolicy(),
        original.backoffParamMs(),
        original.timeoutSec(),
        original.payload(),
        original.onSuccessPayload(),
        original.onFailurePayload(),
        original.businessKey(),
        original.resourceName(),
        original.executionTarget(),
        original.createdAt(),
        original.callerPrincipal(),
        original.encryptedPayload(),
        original.misfirePolicy(),
        original.overlapPolicy());
  }

  private RecurringJobDefinition definitionWithMisfirePolicy(
      UUID id, String cron, Instant nextFire, RecurringMisfirePolicy misfirePolicy) {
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
        null,
        null,
        null,
        Instant.now(),
        null,
        false,
        misfirePolicy,
        RecurringOverlapPolicy.ALLOW);
  }

  protected static RecurringJobDefinition withOverlapPolicy(
      RecurringJobDefinition original, RecurringOverlapPolicy overlapPolicy) {
    return new RecurringJobDefinition(
        original.id(),
        original.cronExpr(),
        original.zoneId(),
        original.nextFire(),
        original.paused(),
        original.pausedAt(),
        original.priority(),
        original.maxRetries(),
        original.backoffPolicy(),
        original.backoffParamMs(),
        original.timeoutSec(),
        original.payload(),
        original.onSuccessPayload(),
        original.onFailurePayload(),
        original.businessKey(),
        original.resourceName(),
        original.executionTarget(),
        original.createdAt(),
        original.callerPrincipal(),
        original.encryptedPayload(),
        original.misfirePolicy(),
        overlapPolicy);
  }
}
