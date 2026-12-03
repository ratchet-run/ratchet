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
package run.ratchet.tck.api;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

class ManualSchedulerTest {
  private final ManualScheduler scheduler = new ManualScheduler(Instant.EPOCH);

  @Test
  void advanceRunsInDeadlineOrderOnTheCallerAndSleepAdvancesTheSameClock() throws Exception {
    List<String> seen = new ArrayList<>();
    var caller = Thread.currentThread();
    scheduler.schedule(() -> seen.add("later"), 6, MILLISECONDS);
    var first =
        scheduler.schedule(
            () -> {
              assertSame(caller, Thread.currentThread());
              seen.add("first");
              scheduler.execute(() -> seen.add("nested"));
              return scheduler.clock().instant();
            },
            5,
            MILLISECONDS);
    scheduler.schedule(() -> seen.add("second"), 5, MILLISECONDS);
    scheduler.sleep(5);
    assertEquals(Instant.EPOCH.plusMillis(5), first.get());
    assertEquals(List.of("first", "second", "nested"), seen);
    assertEquals(MILLISECONDS.toNanos(5), scheduler.nanoTime());
    scheduler.advance(Duration.ofMillis(1));
    assertEquals(List.of("first", "second", "nested", "later"), seen);
  }

  @Test
  void awaitStopsAtTheLatchAndSkipsCancelledWork() throws Exception {
    CountDownLatch latch = new CountDownLatch(1);
    var cancelled = scheduler.schedule(latch::countDown, 2, MILLISECONDS);
    assertTrue(cancelled.cancel(false));
    scheduler.schedule(latch::countDown, 4, MILLISECONDS);
    assertFalse(scheduler.await(latch, MILLISECONDS.toNanos(3)));
    assertTrue(scheduler.await(latch, MILLISECONDS.toNanos(20)));
    assertEquals(MILLISECONDS.toNanos(4), scheduler.nanoTime());
  }

  @Test
  void sleepThrowsWhenScheduledWorkInterruptsTheCaller() {
    scheduler.schedule(() -> Thread.currentThread().interrupt(), 1, MILLISECONDS);
    var later = scheduler.schedule(() -> {}, 2, MILLISECONDS);

    assertWaitInterrupted(() -> scheduler.sleep(20));

    assertEquals(MILLISECONDS.toNanos(1), scheduler.nanoTime());
    assertFalse(later.isDone());
    scheduler.advance(Duration.ofMillis(1));
    assertTrue(later.isDone());
  }

  @Test
  void awaitThrowsWhenScheduledWorkInterruptsAsItOpensTheLatch() {
    var latch = new CountDownLatch(1);
    scheduler.schedule(
        () -> {
          latch.countDown();
          Thread.currentThread().interrupt();
        },
        1,
        MILLISECONDS);

    assertWaitInterrupted(() -> scheduler.await(latch, MILLISECONDS.toNanos(20)));

    assertEquals(0, latch.getCount());
    assertEquals(MILLISECONDS.toNanos(1), scheduler.nanoTime());
  }

  @Test
  void awaitTerminationThrowsWhenTheFinalTaskInterruptsTheCaller() {
    scheduler.schedule(() -> Thread.currentThread().interrupt(), 1, MILLISECONDS);
    scheduler.shutdown();

    assertWaitInterrupted(() -> scheduler.awaitTermination(20, MILLISECONDS));

    assertTrue(scheduler.isTerminated());
    assertEquals(MILLISECONDS.toNanos(1), scheduler.nanoTime());
  }

  @Test
  void advanceContinuesWhenScheduledWorkInterruptsTheCaller() {
    scheduler.schedule(() -> Thread.currentThread().interrupt(), 1, MILLISECONDS);
    var later = scheduler.schedule(() -> {}, 2, MILLISECONDS);
    try {
      scheduler.advance(Duration.ofMillis(5));

      assertTrue(Thread.currentThread().isInterrupted());
      assertTrue(later.isDone());
      assertEquals(MILLISECONDS.toNanos(5), scheduler.nanoTime());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void advanceKeepsItsOriginalDeadlineWhenAPeriodicTaskMovesTheClock() {
    List<Long> starts = new ArrayList<>();
    scheduler.scheduleAtFixedRate(
        () -> {
          starts.add(scheduler.nanoTime());
          scheduler.advance(Duration.ofMillis(10));
        },
        1,
        6,
        MILLISECONDS);

    scheduler.advance(Duration.ofMillis(5));

    assertEquals(List.of(MILLISECONDS.toNanos(1)), starts);
    assertEquals(MILLISECONDS.toNanos(11), scheduler.nanoTime());

    scheduler.advance(Duration.ZERO);

    assertEquals(List.of(MILLISECONDS.toNanos(1), MILLISECONDS.toNanos(11)), starts);
    assertEquals(MILLISECONDS.toNanos(21), scheduler.nanoTime());
  }

  private static void assertWaitInterrupted(Executable wait) {
    try {
      assertThrows(InterruptedException.class, wait);
      assertFalse(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void periodicDeadlinesUseStartOrCompletionTimeAndStopAtShutdown() {
    List<Long> fixedRate = new ArrayList<>();
    List<Long> fixedDelay = new ArrayList<>();
    scheduler.scheduleAtFixedRate(
        () -> {
          fixedRate.add(scheduler.nanoTime());
          scheduler.advance(Duration.ofMillis(1));
        },
        1,
        5,
        MILLISECONDS);
    scheduler.scheduleWithFixedDelay(
        () -> {
          fixedDelay.add(scheduler.nanoTime());
          scheduler.advance(Duration.ofMillis(1));
        },
        3,
        5,
        MILLISECONDS);
    scheduler.advance(Duration.ofMillis(14));
    assertEquals(List.of(1_000_000L, 6_000_000L, 11_000_000L), fixedRate);
    assertEquals(List.of(3_000_000L, 9_000_000L), fixedDelay);
    scheduler.shutdown();
    assertTrue(scheduler.isTerminated());
  }
}
