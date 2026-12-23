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
package run.ratchet.store.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.json.JsonException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadEncryptionException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobMetadata;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;

class RecurringScanTest {
  private static final UnaryOperator<RuntimeException> NOTHING_WORSE = failure -> failure;

  private final RecurringScanPosition first =
      new RecurringScanPosition(2, Instant.EPOCH, UUID.randomUUID());
  private final RecurringScanPosition second =
      new RecurringScanPosition(2, Instant.EPOCH.plusSeconds(1), UUID.randomUUID());

  @Test
  void resumesAfterTheRowThatUsedUpTheBudget() {
    AtomicLong clock = new AtomicLong();
    RecurringScan scan = new RecurringScan(2, master -> false, clock::get);
    assertTrue(scan.examine(first, null, () -> definition(first), NOTHING_WORSE));
    assertFalse(
        scan.examine(
            second,
            null,
            () -> {
              clock.set(TimeUnit.SECONDS.toNanos(5));
              return definition(second);
            },
            NOTHING_WORSE));
    assertEquals(second, scan.result(List.of(), false).resumeAfter());
  }

  /** A page whose rows are all locked by others examines nothing, but it still takes time. */
  @Test
  void timeRunsOutWithoutAnExaminedMaster() {
    AtomicLong clock = new AtomicLong();
    RecurringScan scan = new RecurringScan(2, master -> true, clock::get);
    assertTrue(scan.mayContinue());
    clock.set(TimeUnit.SECONDS.toNanos(5));
    assertFalse(scan.mayContinue());
  }

  /** An edit between two pages can put a master that was already accepted on the next page. */
  @Test
  void aMasterThatComesBackIsNotAcceptedTwice() {
    RecurringScan scan = new RecurringScan(3, master -> true);
    RecurringScanPosition moved =
        new RecurringScanPosition(0, first.nextFire().plusSeconds(1), first.id());
    assertTrue(scan.examine(first, null, () -> definition(first), NOTHING_WORSE));
    assertTrue(scan.examine(moved, null, () -> definition(moved), NOTHING_WORSE));
    assertEquals(1, scan.accepted().size());
    assertEquals(moved, scan.result(List.of(), false).resumeAfter());
  }

  /** Otherwise masters that keep losing their lease would hold back the ones behind them. */
  @Test
  void aMasterThatWasAcceptedButNotClaimedDoesNotFillTheLimit() {
    RecurringScan scan = new RecurringScan(1, master -> true);
    assertFalse(scan.examine(first, null, () -> definition(first), NOTHING_WORSE));
    assertEquals(first, scan.result(List.of(), false).resumeAfter());
  }

  @Test
  void keyServiceOutageFailsTheScan() {
    assertDecodeFailurePropagates(new KeyProviderUnavailableException("offline"));
  }

  /** The payload is read first, but the removed key in a callback decides the verdict. */
  @Test
  void anOutageReadFirstDoesNotHideARemovedKey() {
    RecurringScan scan = new RecurringScan(2, master -> true);
    var outage = new KeyProviderUnavailableException("offline");
    var removed = new KeyNotFoundException("gone");
    assertTrue(
        scan.examine(
            first,
            "bad",
            () -> {
              throw outage;
            },
            failure -> StoredDataFailure.worse(failure, removed)));
    assertTrue(scan.examine(second, null, () -> definition(second), NOTHING_WORSE));

    var unreadable = scan.result(List.of(), true).unreadable();
    assertEquals(1, unreadable.size());
    assertEquals(first.id(), unreadable.get(0).id());
    assertSame(removed, unreadable.get(0).cause());
    assertSame(outage, removed.getSuppressed()[0]);
    assertEquals(
        List.of(second.id()), scan.accepted().stream().map(RecurringJobDefinition::id).toList());
  }

  @Test
  void anOutageAfterAnUnknownOrNewerValueFailsTheScan() {
    var outage = new KeyProviderUnavailableException("offline");
    for (RuntimeException readFirst :
        List.of(
            new IllegalArgumentException("No enum constant BackoffPolicy.FUTURE"),
            new UnsupportedEnvelopeVersionException(2, 1))) {
      RecurringScan scan = new RecurringScan(2, master -> true);
      var thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  scan.examine(
                      first,
                      null,
                      () -> {
                        throw readFirst;
                      },
                      failure -> StoredDataFailure.worse(failure, outage)));
      assertSame(outage, thrown, readFirst.toString());
      assertTrue(scan.result(List.of(), true).unreadable().isEmpty());
    }
  }

  /** The list read and the claim share one rule for a schedule that has no payload. */
  @Test
  void aScheduleWithoutAPayloadIsSetAsideAsTheListMarksIt() {
    RecurringJobDefinition empty = definition(first, null);
    var listed =
        assertInstanceOf(
            StoredRecurringJob.Undecodable.class,
            StoredRecurringJob.read(
                () -> empty, () -> RecurringJobMetadata.of(empty), NOTHING_WORSE));
    assertInstanceOf(IllegalArgumentException.class, listed.cause());

    RecurringScan scan = new RecurringScan(2, master -> true);
    assertTrue(scan.examine(first, null, () -> empty, NOTHING_WORSE));
    var unreadable = scan.result(List.of(), true).unreadable();
    assertEquals(1, unreadable.size());
    assertEquals(listed.cause().getMessage(), unreadable.get(0).cause().getMessage());
    assertTrue(scan.accepted().isEmpty());
  }

  /** The list read finds an outage anywhere in the cause chain, so the claim must too. */
  @Test
  void aWrappedOutageFailsTheScanAsItFailsTheList() {
    RecurringScan scan = new RecurringScan(2, master -> true);
    var wrapped =
        new IllegalArgumentException("callback", new KeyProviderUnavailableException("offline"));
    var thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                scan.examine(
                    first,
                    null,
                    () -> {
                      throw new IllegalArgumentException("No enum constant BackoffPolicy.FUTURE");
                    },
                    failure -> StoredDataFailure.worse(failure, wrapped)));
    assertSame(wrapped, thrown);
    assertTrue(scan.result(List.of(), true).unreadable().isEmpty());
  }

  @Test
  void aRemovedKeyReadFirstSetsTheMasterAsideWithoutFurtherLookups() {
    RecurringScan scan = new RecurringScan(1, master -> true);
    var removed = new KeyNotFoundException("gone");
    assertTrue(
        scan.examine(
            first,
            null,
            () -> {
              throw removed;
            },
            failure -> {
              throw new AssertionError("A removed key needs no other value");
            }));
    assertSame(removed, scan.result(List.of(), true).unreadable().get(0).cause());
  }

  @Test
  void unexpectedDecodeFailuresSetAsideOnlyTheFailedMaster() {
    for (RuntimeException failure : unexpectedFailures()) {
      RecurringScan scan = new RecurringScan(1, master -> true);
      assertTrue(scan.examine(first, "bad", failingDecode(failure), NOTHING_WORSE));
      assertFalse(scan.examine(second, null, () -> definition(second), NOTHING_WORSE));

      var unreadable = scan.result(List.of(), true).unreadable();
      assertEquals(1, unreadable.size());
      assertEquals(first.id(), unreadable.get(0).id());
      assertSame(failure, unreadable.get(0).cause());
      assertEquals(
          List.of(second.id()), scan.accepted().stream().map(RecurringJobDefinition::id).toList());
    }
  }

  @Test
  void anUnexpectedFailureDoesNotHideAnOutageOrARemovedKey() {
    var decode = failingDecode(new IllegalStateException("unexpected"));
    var outage = new KeyProviderUnavailableException("offline");
    var removed = new KeyNotFoundException("gone");
    RecurringScan scan = new RecurringScan(1, master -> true);
    var thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                scan.examine(
                    first, null, decode, failure -> StoredDataFailure.worse(failure, outage)));
    assertSame(outage, thrown);
    assertTrue(scan.result(List.of(), true).unreadable().isEmpty());

    RecurringScan next = new RecurringScan(1, master -> true);
    assertTrue(
        next.examine(first, null, decode, failure -> StoredDataFailure.worse(failure, removed)));
    assertSame(removed, next.result(List.of(), true).unreadable().get(0).cause());
  }

  @Test
  void theListAndTheClaimAgreeOnEveryDecodeFailure() {
    var outages =
        List.of(
            new KeyProviderUnavailableException("offline"),
            new IllegalArgumentException(new KeyProviderUnavailableException("offline")),
            new RuntimeException(new SQLTransientConnectionException("offline")));
    var failures = new ArrayList<>(unexpectedFailures());
    failures.add(new KeyNotFoundException("gone"));
    failures.add(new UnsupportedEnvelopeVersionException(2, 1));
    failures.add(new IllegalArgumentException("damaged"));
    failures.addAll(outages);

    for (RuntimeException failure : failures) {
      RecurringScan scan = new RecurringScan(1, master -> true);
      var decode = failingDecode(failure);
      Supplier<StoredRecurringJob> list =
          () ->
              StoredRecurringJob.read(
                  decode, () -> RecurringJobMetadata.of(definition(first)), NOTHING_WORSE);
      if (outages.contains(failure)) {
        assertSame(failure, assertThrows(RuntimeException.class, list::get));
        assertSame(
            failure,
            assertThrows(
                RuntimeException.class, () -> scan.examine(first, null, decode, NOTHING_WORSE)));
        assertTrue(scan.result(List.of(), true).unreadable().isEmpty());
      } else {
        var listed = assertInstanceOf(StoredRecurringJob.Undecodable.class, list.get());
        assertSame(failure, listed.cause());
        assertTrue(scan.examine(first, null, decode, NOTHING_WORSE));
        var unreadable = scan.result(List.of(), true).unreadable();
        assertEquals(1, unreadable.size());
        assertSame(listed.cause(), unreadable.get(0).cause());
      }
    }
  }

  private static List<RuntimeException> unexpectedFailures() {
    return List.of(
        new IllegalStateException("unexpected"),
        new NullPointerException("missing"),
        new JsonException("invalid"),
        new PayloadEncryptionException("failed"),
        new IllegalStateException(new KeyNotFoundException("gone")));
  }

  private static Supplier<RecurringJobDefinition> failingDecode(RuntimeException failure) {
    return () -> {
      throw failure;
    };
  }

  private void assertDecodeFailurePropagates(RuntimeException failure) {
    RecurringScan scan = new RecurringScan(1, master -> true);
    assertSame(
        failure,
        assertThrows(
            RuntimeException.class,
            () -> scan.examine(first, null, failingDecode(failure), NOTHING_WORSE)));
  }

  @Test
  void rejectionFailureIsNotAReadFailure() {
    IllegalArgumentException failure = new IllegalArgumentException("predicate");
    RecurringScan scan =
        new RecurringScan(
            1,
            master -> {
              throw failure;
            });
    assertSame(
        failure,
        assertThrows(
            IllegalArgumentException.class,
            () -> scan.examine(first, null, () -> definition(first), NOTHING_WORSE)));
    assertTrue(scan.result(List.of(), false).unreadable().isEmpty());
  }

  private RecurringJobDefinition definition(RecurringScanPosition position) {
    return definition(position, new JobPayload("Task", "run", "()V", true, List.of(), null));
  }

  private RecurringJobDefinition definition(RecurringScanPosition position, JobPayload payload) {
    return new RecurringJobDefinition(
        position.id(),
        "0 * * * * ?",
        "UTC",
        position.nextFire(),
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        payload,
        null,
        null,
        null,
        null,
        null,
        Instant.now(),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }
}
