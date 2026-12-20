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
package run.ratchet.ri.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;

// Verifies startup-grace gating in RecurringJobExecutor: orphaned masters are skipped until grace
// expires.
@ExtendWith(MockitoExtension.class)
class RecurringJobExecutorGraceTest {

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  private final List<RecurringJobDefinition> refused = new ArrayList<>();
  @Mock private ExecutionObserver observer;
  @Mock private JobBulkStore jobBulkStore;
  @Mock private JobBulkStore plannedChildren;
  @Mock private RecurringJobStore plannedMasters;
  @Mock private RecurringJobStore recurringJobStore;

  private RecurringRegistrationState state;
  private RecurringJobExecutor executor;

  @BeforeEach
  void setUp() {
    // Inspect the emitted plan through recording sinks; the real primitive stores must remain
    // unused.
    Mockito.lenient()
        .doAnswer(
            inv -> {
              List<RecurringExecutionPlan> plans = inv.getArgument(0);
              List<JobEntity> children =
                  plans.stream().flatMap(plan -> plan.children().stream()).toList();
              if (!children.isEmpty()) {
                plannedChildren.bulkInsert(children);
              }
              for (var plan : plans) {
                if (plan.nextFire() == null) {
                  plannedMasters.cancelRecurringAndArchive(
                      plan.claim().definition().id(), ArchiveReason.EXHAUSTED);
                } else {
                  plannedMasters.advanceNextFire(plan.claim().definition().id(), plan.nextFire());
                }
              }
              return Set.of();
            })
        .when(recurringJobStore)
        .commitRecurringExecutions(any());
    state = new RecurringRegistrationState();
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            FIXED_CLOCK);
  }

  @AfterEach
  void neverWritesPrimitiveStoreOperations() {
    verify(jobBulkStore, never()).bulkInsert(any());
    verify(recurringJobStore, never()).advanceNextFire(any(), any());
    verify(recurringJobStore, never()).cancelRecurringAndArchive(any(), any());
  }

  private void due(RecurringJobDefinition... masters) {
    when(recurringJobStore.claimRecurringExecutions(anyInt(), anyString(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Predicate<RecurringJobDefinition> accept = invocation.getArgument(4);
              int limit = invocation.getArgument(0);
              List<RecurringClaim> claims = new ArrayList<>();
              for (var master : masters) {
                if (accept.test(master)) {
                  claims.add(new RecurringClaim(master, null));
                  if (claims.size() == limit) break;
                } else {
                  refused.add(master);
                }
              }
              return new RecurringClaimScan(claims, List.of(), null);
            });
  }

  @Test
  void failedCommitReleasesEveryClaimAndPreservesOriginalFailure() {
    state.markRegistrationComplete(Set.of("first", "second"));
    var first = new RecurringClaim(recurringMaster(42L, "first"), null);
    var second = new RecurringClaim(recurringMaster(43L, "second"), null);
    due(first.definition(), second.definition());
    var failure = new IllegalStateException("commit failed");
    var releaseFailure = new IllegalStateException("release failed");
    Mockito.doThrow(failure).when(recurringJobStore).commitRecurringExecutions(any());
    Mockito.doThrow(releaseFailure).when(recurringJobStore).releaseClaim(first);

    Assertions.assertSame(
        failure,
        Assertions.assertThrows(IllegalStateException.class, () -> executor.process(10, "node-A")));
    assertEquals(List.of(releaseFailure), List.of(failure.getSuppressed()));
    verify(recurringJobStore).releaseClaim(first);
    verify(recurringJobStore).releaseClaim(second);
  }

  @Test
  void refusesUnknownMasterWithinGrace() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition orphan = recurringMaster(42L, "orphan-key");
    due(orphan);

    int fired = executor.process(10, "node-A");

    assertEquals(0, fired, "orphaned master must not fire during startup grace");

    assertEquals(List.of(orphan), refused);
    verify(recurringJobStore, never()).releaseClaim(any(RecurringClaim.class));
    verify(plannedMasters, never()).advanceNextFire(any(UUID.class), any(Instant.class));
    verify(plannedMasters, never()).cancelRecurringAndArchive(any(UUID.class), any());
    verify(plannedChildren, never()).bulkInsert(any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void firesKnownMasterWithinGrace() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition known = recurringMaster(7L, "known-key");
    due(known);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(childrenCaptor.capture());
    assertEquals(FIXED_NOW.plusSeconds(60), childrenCaptor.getValue().get(0).getScheduledTime());
    verify(plannedMasters).advanceNextFire(eq(known.id()), any(Instant.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void childOccurrenceDoesNotInheritMasterBusinessKey() {
    state.markRegistrationComplete(Set.of("recurring-master-key"));

    RecurringJobDefinition known = recurringMaster(21L, "recurring-master-key");
    due(known);

    executor.process(10, "node-A");

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertNull(
        children.getValue().get(0).getBusinessKey(),
        "the master's active-unique key must not collide with a fired child");
  }

  @Test
  @SuppressWarnings("unchecked")
  void childOccurrenceUsesCanonicalRouteForStoredExecutionTarget() {
    state.markRegistrationComplete(Set.of("known-key"));

    String storedTarget = "\u2003virtual  ";
    RecurringJobDefinition known =
        recurringMasterWithExecutionTarget(17L, "known-key", storedTarget);
    assertEquals(storedTarget, known.executionTarget());
    due(known);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(childrenCaptor.capture());
    assertEquals(ExecutorTargets.VIRTUAL, childrenCaptor.getValue().get(0).getExecutionTarget());
  }

  @Test
  @SuppressWarnings("unchecked")
  void childOccurrenceInheritsCallerPrincipalFromMaster() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition known =
        recurringMasterWithCallerPrincipal(18L, "known-key", "audit-actor");
    due(known);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(childrenCaptor.capture());
    assertEquals("audit-actor", childrenCaptor.getValue().get(0).getCallerPrincipal());
  }

  @Test
  void firesAnyMasterAfterGraceExpires() {
    state =
        new RecurringRegistrationState(
            RatchetOptions.builder()
                .recurring(recurring -> recurring.startupGraceSeconds(0))
                .build());
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            FIXED_CLOCK);
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition unknown = recurringMaster(99L, "unknown-key");
    due(unknown);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "after grace expires, the gate is open even for unknown keys");
  }

  @Test
  void refusesEachOrphanedMasterIndependently() {
    state.markRegistrationComplete(Set.of("known"));

    RecurringJobDefinition orphan1 = recurringMaster(1L, "orphan-1");
    RecurringJobDefinition orphan2 = recurringMaster(2L, "orphan-2");
    RecurringJobDefinition known = recurringMaster(3L, "known");
    due(orphan1, orphan2, known);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    verify(plannedChildren).bulkInsert(any());
    verify(plannedMasters).advanceNextFire(eq(known.id()), any(Instant.class));
    assertEquals(List.of(orphan1, orphan2), refused);
    verify(recurringJobStore, never()).releaseClaim(any(RecurringClaim.class));
  }

  @Test
  void firesProgrammaticMasterWithNullBusinessKey() {
    state.markRegistrationComplete(Set.of("annotation-only-key"));

    RecurringJobDefinition programmatic = recurringMaster(50L, null);
    due(programmatic);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "programmatic recurring jobs (null businessKey) must fire freely");
  }

  @Test
  void firesAllMastersBeforeRegistrationCompletes() {
    RecurringJobDefinition orphan = recurringMaster(11L, "any-key");
    due(orphan);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "before registration the gate is permissive (programmatic-only mode)");
  }

  @Test
  void noMastersClaimedReturnsZero() {
    state.markRegistrationComplete(Set.of("any"));
    due();

    int fired = executor.process(10, "node-A");

    assertEquals(0, fired);
    verify(plannedMasters, never()).advanceNextFire(any(UUID.class), any(Instant.class));
    verify(plannedChildren, never()).bulkInsert(any());
  }

  @Test
  void malformedCronSkipsMasterAndContinuesBatch() {
    state.markRegistrationComplete(Set.of("bad-key", "known-key"));

    RecurringJobDefinition malformed = recurringMaster(12L, "bad-key", "not a cron");
    RecurringJobDefinition known = recurringMaster(13L, "known-key");
    due(malformed, known);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "malformed recurring masters must not abort the batch");
    verify(plannedChildren).bulkInsert(any());
    verify(plannedMasters).advanceNextFire(eq(known.id()), any(Instant.class));
    assertEquals(List.of(malformed), refused);
    verify(recurringJobStore, never()).releaseClaim(any(RecurringClaim.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void defaultMisfirePolicyPreservesElevenExecutionCatchUp() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition stale =
        recurringMasterWithFire(14L, "known-key", "0/1 * * * * ?", FIXED_NOW.minusSeconds(3600));
    due(stale);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(childrenCaptor.capture());
    assertEquals(11, childrenCaptor.getValue().size());
    verify(plannedMasters, never())
        .cancelRecurringAndArchive(eq(stale.id()), eq(ArchiveReason.EXHAUSTED));
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(plannedMasters).advanceNextFire(eq(stale.id()), next.capture());
    assertTrue(next.getValue().isAfter(FIXED_NOW));
  }

  @Test
  void skipMisfireDiscardsBacklogAndAdvancesToFuture() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition stale =
        recurringMasterWithMisfirePolicy(
            15L,
            "known-key",
            "0/1 * * * * ?",
            FIXED_NOW.minusSeconds(3600),
            RecurringMisfirePolicy.skip());
    due(stale);

    int processed = executor.process(10, "node-A");

    assertEquals(1, processed);
    verify(plannedChildren, never()).bulkInsert(any());
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(plannedMasters).advanceNextFire(eq(stale.id()), next.capture());
    assertTrue(next.getValue().isAfter(FIXED_NOW));
    verify(plannedMasters, never())
        .cancelRecurringAndArchive(eq(stale.id()), eq(ArchiveReason.EXHAUSTED));
  }

  @Test
  @SuppressWarnings("unchecked")
  void fireOnceMisfireCreatesOnlyOldestDueOccurrence() {
    state.markRegistrationComplete(Set.of("known-key"));
    Instant oldestDue = FIXED_NOW.minusSeconds(3600);
    RecurringJobDefinition stale =
        recurringMasterWithMisfirePolicy(
            16L, "known-key", "0/1 * * * * ?", oldestDue, RecurringMisfirePolicy.fireOnce());
    due(stale);

    int processed = executor.process(10, "node-A");

    assertEquals(1, processed);
    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(1, children.getValue().size());
    assertEquals(oldestDue, children.getValue().get(0).getScheduledTime());
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(plannedMasters).advanceNextFire(eq(stale.id()), next.capture());
    assertTrue(next.getValue().isAfter(FIXED_NOW));
  }

  @Test
  @SuppressWarnings("unchecked")
  void boundedCatchUpHonorsConfiguredTotalLimit() {
    state.markRegistrationComplete(Set.of("known-key"));
    Instant oldestDue = FIXED_NOW.minusSeconds(3600);
    RecurringJobDefinition stale =
        recurringMasterWithMisfirePolicy(
            19L, "known-key", "0/1 * * * * ?", oldestDue, RecurringMisfirePolicy.catchUp(3));
    due(stale);

    int processed = executor.process(10, "node-A");

    assertEquals(1, processed);
    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(3, children.getValue().size());
    assertEquals(oldestDue, children.getValue().get(0).getScheduledTime());
    assertEquals(oldestDue.plusSeconds(1), children.getValue().get(1).getScheduledTime());
    assertEquals(oldestDue.plusSeconds(2), children.getValue().get(2).getScheduledTime());
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(plannedMasters).advanceNextFire(eq(stale.id()), next.capture());
    assertTrue(next.getValue().isAfter(FIXED_NOW));
  }

  @Test
  @SuppressWarnings("unchecked")
  void scheduleThatSkipsPlansOnlyTheOldestRunOfABacklog() {
    state.markRegistrationComplete(Set.of("known-key"));
    Instant oldestDue = FIXED_NOW.minusSeconds(3600);
    due(skippingMaster(22L, "0/1 * * * * ?", oldestDue));

    assertEquals(1, executor.process(10, "node-A"));

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(
        List.of(oldestDue), children.getValue().stream().map(JobEntity::getScheduledTime).toList());
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(plannedMasters).advanceNextFire(eq(new UUID(0L, 22L)), next.capture());
    assertTrue(next.getValue().isAfter(FIXED_NOW));
  }

  @Test
  void countsOnlyTheSchedulesWhoseRunTheStoreSkipped() {
    state.markRegistrationComplete(Set.of("known-key"));
    var skipped = skippingMaster(23L, "0 * * * * ?", FIXED_NOW);
    var started = skippingMaster(24L, "0 * * * * ?", FIXED_NOW);
    due(skipped, started);
    Mockito.doReturn(Set.of(skipped.id())).when(recurringJobStore).commitRecurringExecutions(any());

    assertEquals(2, executor.process(10, "node-A"));

    verify(observer).recordRecurringRunSkipped(skipped.id());
    verifyNoMoreInteractions(observer);
  }

  @Test
  @SuppressWarnings("unchecked")
  void skipPolicyStillRunsOneDueOccurrenceWithoutBacklog() {
    state.markRegistrationComplete(Set.of("known-key"));
    Instant onlyDue = FIXED_NOW.minusSeconds(10);
    RecurringJobDefinition stale =
        recurringMasterWithMisfirePolicy(
            20L, "known-key", "0 * * * * ?", onlyDue, RecurringMisfirePolicy.skip());
    due(stale);

    int processed = executor.process(10, "node-A");

    assertEquals(1, processed);
    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(1, children.getValue().size());
    assertEquals(onlyDue, children.getValue().get(0).getScheduledTime());
  }

  @Test
  @SuppressWarnings("unchecked")
  void springDstGapSkipsNonexistentWallClockOccurrence() {
    Instant now = Instant.parse("2026-03-08T12:00:00Z");
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            Clock.fixed(now, ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            22L,
            "known-key",
            "0 30 2 * * ?",
            "America/New_York",
            Instant.parse("2026-03-07T07:30:00Z"));
    due(master);

    executor.process(10, "node-A");

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(List.of(Instant.parse("2026-03-07T07:30:00Z")), scheduledTimes(children));
    verify(plannedMasters).advanceNextFire(master.id(), Instant.parse("2026-03-09T06:30:00Z"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void fallDstOverlapFiresFirstWallClockOccurrenceOnly() {
    Instant now = Instant.parse("2026-11-01T07:00:00Z");
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            Clock.fixed(now, ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            23L,
            "known-key",
            "0 30 1 * * ?",
            "America/New_York",
            Instant.parse("2026-11-01T05:30:00Z"));
    due(master);

    executor.process(10, "node-A");

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(List.of(Instant.parse("2026-11-01T05:30:00Z")), scheduledTimes(children));
    verify(plannedMasters).advanceNextFire(master.id(), Instant.parse("2026-11-02T06:30:00Z"));
  }

  @ParameterizedTest
  @CsvSource({
    "America/Chicago, 2026-10-30T06:30:00Z, 2026-11-01T06:45:00Z, 2026-11-02T07:30:00Z",
    "Europe/London, 2026-10-23T00:30:00Z, 2026-10-25T00:45:00Z, 2026-10-26T01:30:00Z"
  })
  @SuppressWarnings("unchecked")
  void overdueRecomputationSkipsRepeatedLocalTime(
      String zoneName, String oldestFire, String now, String expectedNextFire) {
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            Clock.fixed(Instant.parse(now), ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    // One child exhausts the catch-up budget, forcing the fresh-from-now overdue path.
    RecurringJobDefinition master =
        recurringMasterInZone(
            24L,
            "known-key",
            "0 30 1 ? * *",
            zoneName,
            Instant.parse(oldestFire),
            RecurringMisfirePolicy.catchUp(1));
    due(master);

    assertEquals(1, executor.process(10, "node-A"));

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(List.of(Instant.parse(oldestFire)), scheduledTimes(children));
    verify(plannedMasters).advanceNextFire(master.id(), Instant.parse(expectedNextFire));
  }

  @Test
  @SuppressWarnings("unchecked")
  void quarterHourlyCatchUpSkipsRepeatedLocalTimes() {
    executor =
        new RecurringJobExecutor(
            jobBulkStore,
            recurringJobStore,
            state,
            () -> NodeTagFilter.NONE,
            observer,
            Clock.fixed(Instant.parse("2026-11-01T07:50:00Z"), ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            25L,
            "known-key",
            "0 */15 1 ? * *",
            "America/Chicago",
            Instant.parse("2026-11-01T06:00:00Z"));
    due(master);

    assertEquals(1, executor.process(10, "node-A"));

    ArgumentCaptor<List<JobEntity>> children = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(children.capture());
    assertEquals(
        List.of(
            Instant.parse("2026-11-01T06:00:00Z"),
            Instant.parse("2026-11-01T06:15:00Z"),
            Instant.parse("2026-11-01T06:30:00Z"),
            Instant.parse("2026-11-01T06:45:00Z")),
        scheduledTimes(children));
    verify(plannedMasters).advanceNextFire(master.id(), Instant.parse("2026-11-02T07:00:00Z"));
  }

  private static List<Instant> scheduledTimes(ArgumentCaptor<List<JobEntity>> children) {
    return children.getValue().stream().map(JobEntity::getScheduledTime).toList();
  }

  @Test
  @SuppressWarnings("unchecked")
  void exhaustedMasterIsArchivedAndFinalChildIsBulkInserted() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition exhausted =
        recurringMasterWithFire(19L, "known-key", "0 0 12 12 5 ? 2026", FIXED_NOW);
    due(exhausted);

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    verify(plannedMasters).cancelRecurringAndArchive(exhausted.id(), ArchiveReason.EXHAUSTED);
    verify(plannedMasters, never()).advanceNextFire(eq(exhausted.id()), any(Instant.class));
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(plannedChildren).bulkInsert(childrenCaptor.capture());
    assertEquals(1, childrenCaptor.getValue().size());
    assertEquals(exhausted.id(), childrenCaptor.getValue().get(0).getRecurringMasterId());
  }

  private static RecurringJobDefinition recurringMaster(long id, String businessKey) {
    return recurringMasterWithFire(id, businessKey, "0 0 12 * * ?", FIXED_NOW.plusSeconds(60));
  }

  private static RecurringJobDefinition recurringMaster(long id, String businessKey, String cron) {
    return recurringMasterWithFire(id, businessKey, cron, FIXED_NOW.plusSeconds(60));
  }

  private static RecurringJobDefinition recurringMasterWithExecutionTarget(
      long id, String businessKey, String executionTarget) {
    return recurringMasterWithFire(
        id, businessKey, "0 0 12 * * ?", FIXED_NOW.plusSeconds(60), executionTarget);
  }

  private static RecurringJobDefinition recurringMasterWithCallerPrincipal(
      long id, String businessKey, String callerPrincipal) {
    return recurringMasterWithFire(
        id, businessKey, "0 0 12 * * ?", FIXED_NOW.plusSeconds(60), null, callerPrincipal);
  }

  private static RecurringJobDefinition recurringMasterWithFire(
      long id, String businessKey, String cron, Instant nextFire) {
    return recurringMasterWithFire(id, businessKey, cron, nextFire, null);
  }

  private static RecurringJobDefinition recurringMasterWithFire(
      long id, String businessKey, String cron, Instant nextFire, String executionTarget) {
    return recurringMasterWithFire(id, businessKey, cron, nextFire, executionTarget, null);
  }

  private static RecurringJobDefinition recurringMasterWithFire(
      long id,
      String businessKey,
      String cron,
      Instant nextFire,
      String executionTarget,
      String callerPrincipal) {
    return new RecurringJobDefinition(
        new UUID(0L, id),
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
        null,
        null,
        null,
        businessKey,
        null,
        executionTarget,
        FIXED_NOW,
        callerPrincipal,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static RecurringJobDefinition skippingMaster(long id, String cron, Instant nextFire) {
    return recurringMaster(
        id,
        "known-key",
        cron,
        nextFire,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.SKIP);
  }

  private static RecurringJobDefinition recurringMasterWithMisfirePolicy(
      long id,
      String businessKey,
      String cron,
      Instant nextFire,
      RecurringMisfirePolicy misfirePolicy) {
    return recurringMaster(
        id, businessKey, cron, nextFire, misfirePolicy, RecurringOverlapPolicy.ALLOW);
  }

  private static RecurringJobDefinition recurringMaster(
      long id,
      String businessKey,
      String cron,
      Instant nextFire,
      RecurringMisfirePolicy misfirePolicy,
      RecurringOverlapPolicy overlapPolicy) {
    return new RecurringJobDefinition(
        new UUID(0L, id),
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
        null,
        null,
        null,
        businessKey,
        null,
        null,
        FIXED_NOW,
        null,
        false,
        misfirePolicy,
        overlapPolicy);
  }

  private static RecurringJobDefinition recurringMasterInZone(
      long id, String businessKey, String cron, String zoneId, Instant nextFire) {
    return recurringMasterInZone(
        id, businessKey, cron, zoneId, nextFire, RecurringMisfirePolicy.defaults());
  }

  private static RecurringJobDefinition recurringMasterInZone(
      long id,
      String businessKey,
      String cron,
      String zoneId,
      Instant nextFire,
      RecurringMisfirePolicy policy) {
    ZoneId.of(zoneId);
    return new RecurringJobDefinition(
        new UUID(0L, id),
        cron,
        zoneId,
        nextFire,
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        null,
        null,
        null,
        businessKey,
        null,
        null,
        FIXED_NOW,
        null,
        false,
        policy,
        RecurringOverlapPolicy.ALLOW);
  }
}
