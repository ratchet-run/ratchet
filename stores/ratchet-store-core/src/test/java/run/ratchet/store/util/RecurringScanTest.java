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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringScanPosition;

class RecurringScanTest {
  private final RecurringScanPosition first =
      new RecurringScanPosition(2, Instant.EPOCH, UUID.randomUUID());

  @Test
  void resumesAfterTheRowThatUsedUpTheBudget() {
    AtomicLong clock = new AtomicLong();
    RecurringScan scan = new RecurringScan(2, master -> false, clock::get);
    RecurringScanPosition second =
        new RecurringScanPosition(2, Instant.EPOCH.plusSeconds(1), UUID.randomUUID());
    assertTrue(scan.examine(first, null, () -> definition(first)));
    assertFalse(
        scan.examine(
            second,
            null,
            () -> {
              clock.set(TimeUnit.SECONDS.toNanos(5));
              return definition(second);
            }));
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
    assertTrue(scan.examine(first, null, () -> definition(first)));
    assertTrue(scan.examine(moved, null, () -> definition(moved)));
    assertEquals(1, scan.accepted().size());
    assertEquals(moved, scan.result(List.of(), false).resumeAfter());
  }

  /** Otherwise masters that keep losing their lease would hold back the ones behind them. */
  @Test
  void aMasterThatWasAcceptedButNotClaimedDoesNotFillTheLimit() {
    RecurringScan scan = new RecurringScan(1, master -> true);
    assertFalse(scan.examine(first, null, () -> definition(first)));
    assertEquals(first, scan.result(List.of(), false).resumeAfter());
  }

  @Test
  void keyServiceOutageFailsTheScan() {
    assertDecodeFailurePropagates(new KeyProviderUnavailableException("offline"));
  }

  @Test
  void unexpectedDecodeFailureFailsTheScan() {
    assertDecodeFailurePropagates(new IllegalStateException("unexpected"));
  }

  private void assertDecodeFailurePropagates(RuntimeException failure) {
    RecurringScan scan = new RecurringScan(1, master -> true);
    assertSame(
        failure,
        assertThrows(
            RuntimeException.class,
            () ->
                scan.examine(
                    first,
                    null,
                    () -> {
                      throw failure;
                    })));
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
            () -> scan.examine(first, null, () -> definition(first))));
    assertTrue(scan.result(List.of(), false).unreadable().isEmpty());
  }

  private RecurringJobDefinition definition(RecurringScanPosition position) {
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
        new JobPayload("Task", "run", "()V", true, List.of(), null),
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
