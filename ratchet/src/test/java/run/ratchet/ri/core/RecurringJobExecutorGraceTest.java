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
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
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
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.RecurringClaim;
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
        .doCallRealMethod()
        .when(recurringJobStore)
        .claimRecurringExecutions(anyInt(), anyString(), any());
    Mockito.lenient()
        .doAnswer(
            inv -> {
              RecurringClaim claim = inv.getArgument(0);
              plannedMasters.releaseClaim(claim.definition().id());
              return null;
            })
        .when(recurringJobStore)
        .releaseClaim(any(RecurringClaim.class));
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
              return null;
            })
        .when(recurringJobStore)
        .commitRecurringExecutions(any());
    state = new RecurringRegistrationState();
    executor =
        new RecurringJobExecutor(
            jobBulkStore, recurringJobStore, state, () -> NodeTagFilter.NONE, FIXED_CLOCK);
  }

  @org.junit.jupiter.api.AfterEach
  void neverWritesPrimitiveStoreOperations() {
    verify(jobBulkStore, never()).bulkInsert(any());
    verify(recurringJobStore, never()).advanceNextFire(any(), any());
    verify(recurringJobStore, never()).cancelRecurringAndArchive(any(), any());
  }

  @Test
  void atomicCommitFailurePropagatesWithoutPrimitiveWrites() {
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master = recurringMaster(42L, "known-key");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(master));
    Mockito.doThrow(new IllegalStateException("commit failed"))
        .when(recurringJobStore)
        .commitRecurringExecutions(any());
    Assertions.assertThrows(IllegalStateException.class, () -> executor.process(10, "node-A"));
  }

  @Test
  void skipsUnknownMasterWithinGraceAndReleasesClaim() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition orphan = recurringMaster(42L, "orphan-key");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(orphan));

    int fired = executor.process(10, "node-A");

    assertEquals(0, fired, "orphaned master must not fire during startup grace");

    // releaseClaim: no-op on SQL (FOR UPDATE row lock drops at tx commit), clears the claim
    // lease on Mongo so the row is claimable again on the next cycle.
    verify(plannedMasters).releaseClaim(orphan.id());
    verify(plannedMasters, never()).advanceNextFire(any(UUID.class), any(Instant.class));
    verify(plannedMasters, never()).cancelRecurringAndArchive(any(UUID.class), any());
    verify(plannedChildren, never()).bulkInsert(any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void firesKnownMasterWithinGrace() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition known = recurringMaster(7L, "known-key");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(known));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(known));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(known));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(known));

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
            jobBulkStore, recurringJobStore, state, () -> NodeTagFilter.NONE, FIXED_CLOCK);
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition unknown = recurringMaster(99L, "unknown-key");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(unknown));

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "after grace expires, the gate is open even for unknown keys");
  }

  @Test
  void skipReleasesEachOrphanedMasterIndependently() {
    state.markRegistrationComplete(Set.of("known"));

    RecurringJobDefinition orphan1 = recurringMaster(1L, "orphan-1");
    RecurringJobDefinition orphan2 = recurringMaster(2L, "orphan-2");
    RecurringJobDefinition known = recurringMaster(3L, "known");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(orphan1, orphan2, known));

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired);
    verify(plannedChildren).bulkInsert(any());
    verify(plannedMasters).advanceNextFire(eq(known.id()), any(Instant.class));
    // Both orphaned masters release their claim without re-scheduling.
    verify(plannedMasters).releaseClaim(orphan1.id());
    verify(plannedMasters).releaseClaim(orphan2.id());
  }

  @Test
  void firesProgrammaticMasterWithNullBusinessKey() {
    state.markRegistrationComplete(Set.of("annotation-only-key"));

    RecurringJobDefinition programmatic = recurringMaster(50L, null);
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(programmatic));

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "programmatic recurring jobs (null businessKey) must fire freely");
  }

  @Test
  void firesAllMastersBeforeRegistrationCompletes() {
    RecurringJobDefinition orphan = recurringMaster(11L, "any-key");
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(orphan));

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "before registration the gate is permissive (programmatic-only mode)");
  }

  @Test
  void noMastersClaimedReturnsZero() {
    state.markRegistrationComplete(Set.of("any"));
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any())).thenReturn(List.of());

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(malformed, known));

    int fired = executor.process(10, "node-A");

    assertEquals(1, fired, "malformed recurring masters must not abort the batch");
    verify(plannedChildren).bulkInsert(any());
    verify(plannedMasters).advanceNextFire(eq(known.id()), any(Instant.class));
    // Malformed-cron skip releases the claim so the bad master can be re-observed once an
    // operator fixes the expression, without waiting out the Mongo lease window.
    verify(plannedMasters).releaseClaim(malformed.id());
  }

  @Test
  @SuppressWarnings("unchecked")
  void defaultMisfirePolicyPreservesElevenExecutionCatchUp() {
    state.markRegistrationComplete(Set.of("known-key"));

    RecurringJobDefinition stale =
        recurringMasterWithFire(14L, "known-key", "0/1 * * * * ?", FIXED_NOW.minusSeconds(3600));
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(stale));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(stale));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(stale));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(stale));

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
  void skipPolicyStillRunsOneDueOccurrenceWithoutBacklog() {
    state.markRegistrationComplete(Set.of("known-key"));
    Instant onlyDue = FIXED_NOW.minusSeconds(10);
    RecurringJobDefinition stale =
        recurringMasterWithMisfirePolicy(
            20L, "known-key", "0 * * * * ?", onlyDue, RecurringMisfirePolicy.skip());
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(stale));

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
            Clock.fixed(now, ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            22L,
            "known-key",
            "0 30 2 * * ?",
            "America/New_York",
            Instant.parse("2026-03-07T07:30:00Z"));
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(master));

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
            Clock.fixed(now, ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            23L,
            "known-key",
            "0 30 1 * * ?",
            "America/New_York",
            Instant.parse("2026-11-01T05:30:00Z"));
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(master));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(master));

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
            Clock.fixed(Instant.parse("2026-11-01T07:50:00Z"), ZoneOffset.UTC));
    state.markRegistrationComplete(Set.of("known-key"));
    RecurringJobDefinition master =
        recurringMasterInZone(
            25L,
            "known-key",
            "0 */15 1 ? * *",
            "America/Chicago",
            Instant.parse("2026-11-01T06:00:00Z"));
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(master));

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
    when(recurringJobStore.claimDueRecurring(anyInt(), anyString(), any()))
        .thenReturn(List.of(exhausted));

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
        RecurringMisfirePolicy.defaults());
  }

  private static RecurringJobDefinition recurringMasterWithMisfirePolicy(
      long id,
      String businessKey,
      String cron,
      Instant nextFire,
      RecurringMisfirePolicy misfirePolicy) {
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
        misfirePolicy);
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
        policy);
  }
}
