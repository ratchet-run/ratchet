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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadEncryptionException;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobMetadata;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.UnreadableRecurringJob;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.store.util.StoredDataFailure;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RecordingEngine;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.SingleKeyProvider;

/** One recurring schedule that cannot be read must not stop the schedules that can. */
public abstract class AbstractUnreadableRecurringScheduleContract
    implements JobStoreContractFixture {

  protected enum Cause {
    REMOVED_KEY,
    NEWER_ENVELOPE,
    UNKNOWN_BACKOFF,
    UNKNOWN_MISFIRE,
    WRONG_SHAPE_PAYLOAD,
    UNREADABLE_CALLBACK
  }

  // No such class exists: claiming must not depend on loading it.
  private static final JobPayload ARGUMENTS =
      new JobPayload(
          "com.example.Missing",
          "charge",
          "(Lcom/example/AlsoMissing;)V",
          true,
          List.of("secret"),
          null);

  private static final String FRAME_FROM_A_NEWER_VERSION =
      "rcph:e:"
          + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {2, 0, 0, 0, 0});

  /** Writes one column of a schedule directly. Payload columns take JSON text. */
  protected abstract void overwrite(UUID id, String column, String value);

  /** Removes or restores the schema rules that list the known enum names, as a migration would. */
  protected void allowAnyEnumName(boolean allowed) {}

  /** Ends every claim lease, as the passing of the lease time would. SQL stores have none. */
  protected void expireLeases() {}

  /** False when the schema refuses a payload that is the JSON value null. */
  protected boolean acceptsNullPayload() {
    return true;
  }

  @BeforeEach
  void clean() {
    cleanupStore();
  }

  @AfterEach
  void restore() {
    EncryptionHolder.disable();
    cleanupStore();
    allowAnyEnumName(false);
  }

  @Test
  void searchStoredRecurringKeepsUnreadableSchedulesInOrder() {
    create(null, 2);
    create(null, 4);
    UUID bad = create(Cause.REMOVED_KEY, 3);
    install(new SingleKeyProvider());
    JobFilter filter =
        JobFilter.builder().sortField(JobQuerySortField.PRIORITY).sortAscending(true).build();
    var before = recurringStore().searchRecurring(filter, 3, 0);
    assertEquals(bad, before.get(1).id());
    assertEquals(3, recurringStore().countRecurring(filter));

    makeUnreadable(bad, Cause.REMOVED_KEY);
    var rows = recurringStore().searchStoredRecurring(filter, 3, 0);
    assertEquals(
        before.stream().map(RecurringJobDefinition::id).toList(),
        rows.stream().map(row -> row.metadata().id()).toList());
    for (int i : List.of(0, 2)) {
      var decoded = assertInstanceOf(StoredRecurringJob.Decoded.class, rows.get(i)).definition();
      assertEquals(before.get(i).payload(), decoded.payload());
      assertEquals(before.get(i).paused(), decoded.paused());
      assertEquals(before.get(i).nextFire(), decoded.nextFire());
    }
    var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, rows.get(1));
    assertEquals(RecurringJobMetadata.of(before.get(1)), broken.metadata());
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(broken.cause()));
    assertEquals(
        List.of(bad),
        recurringStore().searchStoredRecurring(filter, 1, 1).stream()
            .map(row -> row.metadata().id())
            .toList());
    assertEquals(3, recurringStore().countRecurring(filter));
    // A cursor taken from an unreadable schedule must continue the walk like any other.
    List<UUID> walked = new ArrayList<>();
    String cursor = null;
    for (int guard = 0; guard < 5; guard++) {
      var page =
          recurringStore().searchStoredRecurring(filter.toBuilder().cursor(cursor).build(), 1, 0);
      if (page.isEmpty()) break;
      RecurringJobMetadata last = page.get(0).metadata();
      walked.add(last.id());
      cursor =
          new JobQueryCursor(
                  JobQuerySortField.PRIORITY, true, Integer.toString(last.priority()), last.id())
              .encode();
    }
    assertEquals(before.stream().map(RecurringJobDefinition::id).toList(), walked);
    var failure =
        assertThrows(RuntimeException.class, () -> recurringStore().searchRecurring(filter, 3, 0));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
  }

  @Test
  void searchStoredRecurringKeepsEveryKindOfUnreadableSchedule() {
    UUID readable = create(null, 2);
    Map<UUID, Cause> unreadable = new HashMap<>();
    for (Cause cause : Cause.values()) {
      if (cause != Cause.REMOVED_KEY) {
        unreadable.put(create(cause, 3), cause);
      }
    }
    // Last, because it leaves the removed key installed.
    unreadable.put(create(Cause.REMOVED_KEY, 3), Cause.REMOVED_KEY);
    JobFilter filter =
        JobFilter.builder().sortField(JobQuerySortField.PRIORITY).sortAscending(true).build();

    var rows = recurringStore().searchStoredRecurring(filter, 10, 0);
    assertEquals(Cause.values().length + 1, rows.size());
    assertEquals(readable, rows.get(0).metadata().id());
    assertInstanceOf(StoredRecurringJob.Decoded.class, rows.get(0));
    for (var row : rows.subList(1, rows.size())) {
      Cause cause = unreadable.remove(row.metadata().id());
      assertNotNull(cause, "Unexpected schedule " + row.metadata().id());
      var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, row, cause.name());
      StoredDataFailure expected =
          switch (cause) {
            case NEWER_ENVELOPE, UNREADABLE_CALLBACK -> StoredDataFailure.NEWER_ENVELOPE;
            default -> StoredDataFailure.UNREADABLE;
          };
      assertEquals(expected, StoredDataFailure.classify(broken.cause()), cause.name());
    }
    assertTrue(unreadable.isEmpty(), "Missing schedules " + unreadable);
  }

  @Test
  void searchStoredRecurringDistinguishesOutageFromNewerEnvelope() {
    UUID id = create(Cause.REMOVED_KEY, 2);
    JobFilter filter = JobFilter.builder().build();
    install(new UnavailableKeys());
    var failure =
        assertThrows(
            RuntimeException.class, () -> recurringStore().searchStoredRecurring(filter, 1, 0));
    assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(failure));

    install(new SingleKeyProvider());
    makeUnreadable(id, Cause.NEWER_ENVELOPE);
    var row =
        assertInstanceOf(
            StoredRecurringJob.Undecodable.class,
            recurringStore().searchStoredRecurring(filter, 1, 0).get(0));
    assertEquals(id, row.metadata().id());
    assertEquals(StoredDataFailure.NEWER_ENVELOPE, StoredDataFailure.classify(row.cause()));
  }

  /** The claim and the list give the same verdict, whichever protected value they read first. */
  @Test
  void anOutageReadFirstDoesNotHideARemovedKey() {
    UUID good = create(null, 2);
    UUID outageFirst = create(null, 3);
    overwrite(outageFirst, "payload", payload(frame(OfflineKey.OFFLINE)));
    overwrite(outageFirst, "on_success_payload", payload(frame("removed")));
    UUID removedFirst = create(null, 4);
    overwrite(removedFirst, "payload", payload(frame("removed")));
    overwrite(removedFirst, "on_success_payload", payload(frame(OfflineKey.OFFLINE)));
    install(new OfflineKey());

    var scan = claim(20, null);
    assertEquals(Set.of(good), ids(scan));
    assertEquals(
        Set.of(outageFirst, removedFirst),
        scan.unreadable().stream().map(UnreadableRecurringJob::id).collect(Collectors.toSet()));
    for (var report : scan.unreadable()) {
      assertInstanceOf(KeyNotFoundException.class, report.cause(), report.id().toString());
    }

    JobFilter filter =
        JobFilter.builder().sortField(JobQuerySortField.PRIORITY).sortAscending(true).build();
    var rows = recurringStore().searchStoredRecurring(filter, 10, 0);
    assertEquals(
        List.of(good, outageFirst, removedFirst),
        rows.stream().map(row -> row.metadata().id()).toList());
    assertInstanceOf(StoredRecurringJob.Decoded.class, rows.get(0));
    for (var row : rows.subList(1, 3)) {
      var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, row);
      assertInstanceOf(KeyNotFoundException.class, broken.cause(), row.metadata().id().toString());
    }
  }

  @Test
  void anOutageAfterAnUnknownOrNewerValueFailsTheClaimAndTheList() {
    allowAnyEnumName(true);
    for (String first : List.of("backoff_policy", "payload")) {
      cleanupStore();
      EncryptionHolder.disable();
      UUID id = create(null, 3);
      if (first.equals("backoff_policy")) {
        overwrite(id, "backoff_policy", "FIBONACCI");
        overwrite(id, "payload", payload(frame(OfflineKey.OFFLINE)));
      } else {
        overwrite(id, "payload", payload("\"" + FRAME_FROM_A_NEWER_VERSION + "\""));
        overwrite(id, "on_failure_payload", payload(frame(OfflineKey.OFFLINE)));
      }
      install(new OfflineKey());

      var claimed = assertThrows(RuntimeException.class, () -> claim(20, null), first);
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(claimed), first);
      var listed =
          assertThrows(
              RuntimeException.class,
              () -> recurringStore().searchStoredRecurring(JobFilter.builder().build(), 10, 0),
              first);
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(listed), first);
    }
  }

  @Test
  void unexpectedKeyFailuresDoNotHideAReadableSchedule() {
    UUID good = create(null, 2);
    Set<UUID> broken = new HashSet<>();
    for (String key : List.of("broken-state", "broken-null", "broken-plain", "broken-wrapped")) {
      UUID id = create(null, 3);
      overwrite(id, "payload", payload(frame(key)));
      broken.add(id);
    }
    install(new OfflineKey());

    var scan = claim(20, null);
    assertEquals(Set.of(good), ids(scan));
    assertEquals(
        broken,
        scan.unreadable().stream().map(UnreadableRecurringJob::id).collect(Collectors.toSet()));

    var rows = recurringStore().searchStoredRecurring(JobFilter.builder().build(), 10, 0);
    assertEquals(broken.size() + 1, rows.size());
    for (var row : rows) {
      if (good.equals(row.metadata().id())) {
        assertInstanceOf(StoredRecurringJob.Decoded.class, row);
      } else {
        assertTrue(broken.remove(row.metadata().id()));
        assertInstanceOf(StoredRecurringJob.Undecodable.class, row);
      }
    }
    assertTrue(broken.isEmpty());
  }

  @Test
  void aRemovedKeyOutranksAnUnexpectedFailureInEitherOrder() {
    UUID brokenFirst = create(null, 3);
    overwrite(brokenFirst, "payload", payload(frame("broken-state")));
    overwrite(brokenFirst, "on_success_payload", payload(frame("removed")));
    UUID removedFirst = create(null, 4);
    overwrite(removedFirst, "payload", payload(frame("removed")));
    overwrite(removedFirst, "on_success_payload", payload(frame("broken-state")));
    install(new OfflineKey());

    var scan = claim(20, null);
    assertTrue(scan.claims().isEmpty());
    assertEquals(
        Set.of(brokenFirst, removedFirst),
        scan.unreadable().stream().map(UnreadableRecurringJob::id).collect(Collectors.toSet()));
    for (var report : scan.unreadable()) {
      assertInstanceOf(KeyNotFoundException.class, report.cause(), report.id().toString());
    }

    var rows = recurringStore().searchStoredRecurring(JobFilter.builder().build(), 10, 0);
    assertEquals(
        Set.of(brokenFirst, removedFirst),
        rows.stream().map(row -> row.metadata().id()).collect(Collectors.toSet()));
    for (var row : rows) {
      var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, row);
      assertInstanceOf(KeyNotFoundException.class, broken.cause(), row.metadata().id().toString());
    }
  }

  @Test
  void anOutageOutranksAnUnexpectedFailureInEitherOrder() {
    UUID id = create(null, 3);
    install(new OfflineKey());
    for (String first : List.of("broken-state", OfflineKey.OFFLINE)) {
      String second = first.equals("broken-state") ? OfflineKey.OFFLINE : "broken-state";
      overwrite(id, "payload", payload(frame(first)));
      overwrite(id, "on_success_payload", payload(frame(second)));

      var claimed = assertThrows(RuntimeException.class, () -> claim(20, null), first);
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(claimed), first);
      var listed =
          assertThrows(
              RuntimeException.class,
              () -> recurringStore().searchStoredRecurring(JobFilter.builder().build(), 10, 0),
              first);
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(listed), first);
    }
  }

  @Test
  void removedKeyDoesNotHideAReadableSchedule() {
    create(Cause.REMOVED_KEY, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void newerEnvelopeDoesNotHideAReadableSchedule() {
    create(Cause.NEWER_ENVELOPE, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void unknownBackoffPolicyDoesNotHideAReadableSchedule() {
    create(Cause.UNKNOWN_BACKOFF, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void unknownMisfirePolicyDoesNotHideAReadableSchedule() {
    create(Cause.UNKNOWN_MISFIRE, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void wrongShapePayloadDoesNotHideAReadableSchedule() {
    create(Cause.WRONG_SHAPE_PAYLOAD, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void unreadableCallbackDoesNotHideAReadableSchedule() {
    create(Cause.UNREADABLE_CALLBACK, 4);
    assertClaimedOnEveryCycle(create(null, 2), 20, 3);
  }

  @Test
  void anUnreadableScheduleAfterAReadableOneDoesNotHideIt() {
    UUID good = create(null, 4);
    create(Cause.NEWER_ENVELOPE, 2);
    assertClaimedOnEveryCycle(good, 20, 3);
  }

  @Test
  void aFullPageOfUnreadableSchedulesDoesNotHideAReadableOne() {
    create(Cause.NEWER_ENVELOPE, 4);
    create(Cause.NEWER_ENVELOPE, 4);
    create(Cause.NEWER_ENVELOPE, 4);
    UUID good = create(null, 2);
    assertClaimedOnEveryCycle(good, 2, 3);
  }

  @Test
  void aScheduleThatCannotBeReadStaysAsItWas() {
    UUID bad = create(Cause.REMOVED_KEY, 4);
    install(new SingleKeyProvider());
    var stored = recurringStore().getRecurring(bad).orElseThrow();
    install(new RemovedKey());

    assertEquals(1, claim(20, null).unreadable().size());

    install(new SingleKeyProvider());
    assertEquals(stored, recurringStore().getRecurring(bad).orElseThrow());
    assertEquals(
        Set.of(bad),
        ids(claim(20, null)),
        "A node that can read the schedule must be able to claim it at once");
  }

  @Test
  void aScheduleThatCannotBeReadIsReported() {
    UUID bad = create(Cause.REMOVED_KEY, 4);
    var scan = claim(20, null);
    assertEquals(List.of(), scan.claims());
    assertNull(scan.resumeAfter(), "Every due schedule was looked at");
    assertEquals(1, scan.unreadable().size());
    var report = scan.unreadable().get(0);
    assertEquals(bad, report.id());
    assertEquals("key-" + bad, report.businessKey());
    assertInstanceOf(KeyNotFoundException.class, report.cause());
  }

  /** With a limit of 2 these six schedules take more than one page, and only the id orders them. */
  @Test
  void schedulesThatShareAPriorityAndATimeAreEachSeenOnce() {
    Instant due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.SECONDS);
    Set<UUID> bad = new HashSet<>();
    for (int i = 0; i < 5; i++) {
      UUID id = UUID.randomUUID();
      create(id, 2, false, ARGUMENTS, due.plusNanos(123_456_000));
      makeUnreadable(id, Cause.NEWER_ENVELOPE);
      bad.add(id);
    }
    UUID good = UUID.randomUUID();
    create(good, 2, false, ARGUMENTS, due.plusNanos(123_456_000));

    var scan = claim(2, null);

    assertEquals(Set.of(good), ids(scan));
    assertEquals(5, scan.unreadable().size());
    assertEquals(
        bad,
        scan.unreadable().stream().map(UnreadableRecurringJob::id).collect(Collectors.toSet()));
    assertNull(scan.resumeAfter(), "Every due schedule was looked at");
  }

  /** One scan does a bounded amount of work, and the next one goes on where it stopped. */
  @Test
  void aScanThatStopsEarlyGoesOnFromThere() {
    List<UUID> bad = new ArrayList<>();
    for (int i = 0; i < 40; i++) bad.add(create(Cause.NEWER_ENVELOPE, 4));
    UUID good = create(null, 2);

    var first = claim(2, null);
    assertEquals(List.of(), first.claims());
    assertNotNull(first.resumeAfter(), "32 of 41 schedules fit in one scan");
    // The place must not depend on how many schedules come before it.
    recurringStore().cancelRecurringAndArchive(bad.get(0), ArchiveReason.CANCELED);

    var second = claim(2, first.resumeAfter());
    assertEquals(Set.of(good), ids(second));
    assertNull(second.resumeAfter(), "Every due schedule was looked at");
    Set<UUID> reported = new HashSet<>();
    for (var scan : List.of(first, second)) {
      scan.unreadable().forEach(row -> assertTrue(reported.add(row.id()), "Reported twice"));
    }
    assertEquals(Set.copyOf(bad), reported);
  }

  @Test
  void schedulesTheCallerRefusesDoNotHideAnotherOneAndStayDue() {
    UUID refused = create(null, 4);
    UUID alsoRefused = create(null, 4);
    UUID good = create(null, 2);

    var scan =
        recurringStore()
            .claimRecurringExecutions(
                1,
                "node",
                NodeTagFilter.NONE,
                Set.of(),
                null,
                definition -> definition.id().equals(good));

    assertEquals(Set.of(good), ids(scan));
    assertEquals(List.of(), scan.unreadable());
    assertTrue(ids(claim(20, null)).containsAll(Set.of(refused, alsoRefused)));
  }

  /**
   * A key service that is down says nothing about one schedule, so it must not be reported as one.
   */
  @Test
  void aKeyServiceOutageFailsTheClaimAndLeavesNothingClaimed() {
    UUID good = create(null, 4);
    UUID encrypted = create(Cause.REMOVED_KEY, 2);
    install(new UnavailableKeys());
    assertThrows(KeyProviderUnavailableException.class, () -> claim(20, null));

    install(new SingleKeyProvider());
    assertEquals(Set.of(good, encrypted), ids(claim(20, null)));
  }

  /**
   * A schedule without a payload has nothing to fire. The claim sets it aside and the list marks
   * it, so that the readable schedules still fire.
   */
  @Test
  void aNullPayloadDoesNotRollBackTheOtherSchedules() {
    assumeTrue(acceptsNullPayload(), "The schema refuses a null payload");
    UUID bad = create(null, 4);
    overwrite(bad, "payload", "null");
    UUID good = create(null, 2);

    var scan = claim(20, null);
    assertEquals(Set.of(good), ids(scan));
    assertEquals(List.of(bad), scan.unreadable().stream().map(UnreadableRecurringJob::id).toList());
    JobFilter filter =
        JobFilter.builder().sortField(JobQuerySortField.PRIORITY).sortAscending(true).build();
    var rows = recurringStore().searchStoredRecurring(filter, 10, 0);
    assertEquals(List.of(good, bad), rows.stream().map(row -> row.metadata().id()).toList());
    assertInstanceOf(StoredRecurringJob.Decoded.class, rows.get(0));
    var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, rows.get(1));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(broken.cause()));

    expireLeases();
    assertFiresWithTheRest(good);
  }

  /** Without arguments there is nothing to decrypt, so only the child insert needs encryption. */
  @Test
  void anEncryptedScheduleOnANodeWithoutEncryptionDoesNotRollBackTheOthers() {
    install(new SingleKeyProvider());
    create(
        UuidV7Factory.create(),
        4,
        true,
        new JobPayload("com.example.Missing", "charge", "()V", true, null, null),
        Instant.now().minusSeconds(60));
    EncryptionHolder.disable();
    assertFiresWithTheRest(create(null, 2));
  }

  /** What an operator can still do with a schedule that this node cannot read. */
  @Test
  void aScheduleThatCannotBeReadCanBeCountedPausedAndCancelledByKey() {
    UUID bad = create(Cause.NEWER_ENVELOPE, 4);
    var filter = JobFilter.builder().build();
    assertAll(
        () ->
            assertDoesNotThrow(
                () -> recurringStore().findEarliestRecurringNextFire(Set.of()),
                "earliest next fire"),
        () -> assertEquals(1, recurringStore().countRecurring(filter), "count"),
        () -> assertTrue(recurringStore().pauseRecurring(bad), "pause"),
        () -> assertTrue(recurringStore().resumeRecurring(bad), "resume"),
        () -> assertTrue(recurringStore().cancelRecurringJobByBusinessKey("key-" + bad), "cancel"),
        () -> assertTrue(recurringStore().findArchivedRecurring(bad).isPresent(), "archived copy"));
  }

  @Test
  void aScheduleThatCannotBeReadCanBeCancelledAndArchived() {
    UUID bad = create(Cause.NEWER_ENVELOPE, 4);
    assertTrue(recurringStore().cancelRecurringAndArchive(bad, ArchiveReason.CANCELED));
    assertTrue(recurringStore().findArchivedRecurring(bad).isPresent());
  }

  /** Claims and commits every schedule that the store hands out, as the scheduler does. */
  protected final void assertFiresWithTheRest(UUID good) {
    var plans = claim(20, null).claims().stream().map(this::plan).toList();
    assertDoesNotThrow(() -> recurringStore().commitRecurringExecutions(plans));
    assertTrue(
        recurringStore().getRecurring(good).orElseThrow().nextFire().isAfter(Instant.now()),
        "The readable schedule must move to its next run");
  }

  private RecurringExecutionPlan plan(RecurringClaim claim) {
    JobEntity child = newPendingJob();
    child.setEncryptedPayload(claim.definition().encryptedPayload());
    child.setPayload(claim.definition().payload());
    child.setRecurringMasterId(claim.definition().id());
    return new RecurringExecutionPlan(
        claim, List.of(child), Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS));
  }

  private RecurringClaimScan claim(int limit, RecurringScanPosition resumeAfter) {
    return recurringStore()
        .claimRecurringExecutions(
            limit, "node", NodeTagFilter.NONE, Set.of(), resumeAfter, definition -> true);
  }

  private static Set<UUID> ids(RecurringClaimScan scan) {
    return scan.claims().stream().map(claim -> claim.definition().id()).collect(Collectors.toSet());
  }

  private void assertClaimedOnEveryCycle(UUID good, int limit, int cycles) {
    for (int cycle = 0; cycle < cycles; cycle++) {
      assertEquals(Set.of(good), ids(claim(limit, null)), "Claimed in cycle " + cycle);
      expireLeases();
    }
  }

  protected final UUID create(Cause cause, int priority) {
    UUID id = UuidV7Factory.create();
    boolean encrypted = cause == Cause.REMOVED_KEY;
    if (encrypted) {
      install(new SingleKeyProvider());
    }
    create(id, priority, encrypted, ARGUMENTS, Instant.now().minusSeconds(60));
    if (cause != null) {
      makeUnreadable(id, cause);
    }
    return id;
  }

  private void create(
      UUID id, int priority, boolean encrypted, JobPayload payload, Instant nextFire) {
    recurringStore()
        .createRecurring(
            new RecurringJobDefinition(
                id,
                "0 * * * * ?",
                "UTC",
                nextFire.truncatedTo(ChronoUnit.MICROS),
                false,
                null,
                priority,
                0,
                BackoffPolicy.NONE,
                0,
                0,
                payload,
                null,
                null,
                "key-" + id,
                null,
                null,
                Instant.now(),
                null,
                encrypted,
                RecurringMisfirePolicy.defaults(),
                RecurringOverlapPolicy.ALLOW),
            List.of());
  }

  private void makeUnreadable(UUID id, Cause cause) {
    switch (cause) {
      case REMOVED_KEY -> install(new RemovedKey());
      case NEWER_ENVELOPE ->
          overwrite(id, "payload", payload("\"" + FRAME_FROM_A_NEWER_VERSION + "\""));
      case UNKNOWN_BACKOFF -> {
        allowAnyEnumName(true);
        overwrite(id, "backoff_policy", "FIBONACCI");
      }
      case UNKNOWN_MISFIRE -> {
        allowAnyEnumName(true);
        overwrite(id, "misfire_policy", "FIRE_LAST");
      }
      case WRONG_SHAPE_PAYLOAD -> overwrite(id, "payload", "[1, 2]");
      case UNREADABLE_CALLBACK ->
          overwrite(id, "on_failure_payload", payload("\"" + FRAME_FROM_A_NEWER_VERSION + "\""));
    }
  }

  private static void install(KeyProvider keys) {
    EncryptionHolder.install(
        List.of(new RecordingEngine()), RecordingEngine.ALGORITHM_ID, keys, false);
  }

  private static String payload(String args) {
    return "{\"target\": \"com.example.Missing\", \"method\": \"charge\","
        + " \"methodDescriptor\": \"()V\", \"isStatic\": true, \"args\": "
        + args
        + "}";
  }

  /** A JSON string holding a frame that names {@code keyId}. The key decides the read. */
  private static String frame(String keyId) {
    return "\""
        + EncryptionEnvelope.encode(
            EncryptionEnvelope.canonicalHeader(RecordingEngine.ALGORITHM_ID, keyId, new byte[0]),
            new byte[] {1})
        + "\"";
  }

  /** The key id selects the failure for each protected value. */
  private static final class OfflineKey implements KeyProvider {
    static final String OFFLINE = "offline";

    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      switch (keyId) {
        case OFFLINE -> throw new KeyProviderUnavailableException("The key service is down");
        case "broken-state" -> throw new IllegalStateException(keyId);
        case "broken-null" -> throw new NullPointerException(keyId);
        case "broken-plain" -> throw new PayloadEncryptionException(keyId);
        case "broken-wrapped" -> throw new IllegalStateException(new KeyNotFoundException(keyId));
        default -> throw new KeyNotFoundException(keyId);
      }
    }
  }

  private static final class RemovedKey implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyNotFoundException(keyId);
    }
  }

  private static final class UnavailableKeys implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      throw new KeyProviderUnavailableException("The key service is down");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyProviderUnavailableException("The key service is down");
    }
  }
}
