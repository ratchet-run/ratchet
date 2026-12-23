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
package run.ratchet.ri.core.internal;

import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

class PlannedTaskTest {
  private final Set<PlannedTask<?>> open = new HashSet<>();
  private final ScheduledExecutorService server = mock(ScheduledExecutorService.class);
  private final ScheduledFuture<?> handle = mock(ScheduledFuture.class);

  private <V> PlannedTask<V> plan(Callable<V> command, long period, boolean fixedRate) {
    var task = new PlannedTask<>(command, open, period, fixedRate, System::nanoTime, ignored -> {});
    open.add(task);
    doReturn(handle)
        .when(server)
        .scheduleWithFixedDelay(eq(task), anyLong(), anyLong(), eq(NANOSECONDS));
    doReturn(handle)
        .when(server)
        .scheduleAtFixedRate(eq(task), anyLong(), anyLong(), eq(NANOSECONDS));
    return task;
  }

  @ParameterizedTest
  @CsvSource({
    "0,0",
    "1,1000000",
    "1000000,1000000",
    "5000000000,5000000000",
    "5000000001,1000000",
    "43200000000000,5000000000",
    "9223372036854775807,1855000000"
  })
  void firstCallAlignsWithDeadline(long delay, long first) {
    var task = plan(() -> 1, 0, false);
    task.start(server, delay);
    verify(server).scheduleWithFixedDelay(task, first, 5_000_000_000L, NANOSECONDS);
  }

  @ParameterizedTest
  @CsvSource({
    "1000000000,1000000000",
    "5000000000,5000000000",
    "6000000000,3000000000",
    "300000000000,5000000000",
    "9223372036854775807,4999999999"
  })
  void periodIsSplitIntoEqualWaits(long period, long wait) {
    var task = plan(() -> 1, period, true);
    task.start(server, period);
    verify(server).scheduleAtFixedRate(eq(task), anyLong(), eq(wait), eq(NANOSECONDS));
  }

  @Test
  void fixedRateCountsFromTheLastDueTime() {
    long period = HOURS.toNanos(1);
    var task = plan(PlannedTaskTest::slowCommand, period, true);
    task.start(server, 0);
    long started = System.nanoTime();
    task.run();
    long ended = System.nanoTime();
    assertTrue(ended + task.getDelay(NANOSECONDS) <= started + period);
  }

  @Test
  void fixedDelayCountsFromTheEndOfTheRun() throws Exception {
    long period = HOURS.toNanos(1);
    var ended = new AtomicLong();
    var task =
        plan(
            () -> {
              slowCommand();
              ended.set(System.nanoTime());
              return null;
            },
            period,
            false);
    task.start(server, 0);
    task.run();
    long delay = task.getDelay(NANOSECONDS);
    assertTrue(System.nanoTime() + delay >= ended.get() + period);
  }

  @Test
  void lateFixedRateRunIsMadeUpAtOnce() {
    var task = plan(PlannedTaskTest::slowCommand, MILLISECONDS.toNanos(1), true);
    task.start(server, 0);
    task.run();
    assertTrue(task.getDelay(NANOSECONDS) <= 0);
  }

  private static Void slowCommand() throws InterruptedException {
    Thread.sleep(50);
    return null;
  }

  /** The clock of this server counts whole milliseconds, and so does every wait. */
  @ParameterizedTest
  @CsvSource({
    // One-time tasks, from a heartbeat to a daily timer
    "15000000000,0,false",
    "1800000,0,false",
    "43199999999999,0,false",
    // A recurring job scan, which is planned further ahead than it repeats
    "60000000000,5000000000,false",
    // Repeating tasks whose waits are not whole milliseconds
    "1500000,1500000,false",
    "11000000000,11000000000,false",
    "11000000000,11000000000,true",
    "61000000000,64000000000,true"
  })
  void serverThatCallsTooEarlyDelaysNoRun(long delay, long period, boolean fixedRate) {
    // A nanosecond clock may overflow during a wait.
    var now = new AtomicLong(Long.MAX_VALUE);
    var runs = new AtomicInteger();
    var task =
        new PlannedTask<>(runs::incrementAndGet, open, period, fixedRate, now::get, ignored -> {});
    var waits = new ArrayList<Long>();
    Answer<?> rememberWaits =
        call -> {
          waits.add(wholeMillis(call.getArgument(1)));
          waits.add(wholeMillis(call.getArgument(2)));
          return handle;
        };
    doAnswer(rememberWaits).when(server).scheduleAtFixedRate(any(), anyLong(), anyLong(), any());
    doAnswer(rememberWaits).when(server).scheduleWithFixedDelay(any(), anyLong(), anyLong(), any());

    long last = now.get();
    long expected = delay;
    task.start(server, delay);
    now.addAndGet(waits.get(0) - 999_999);
    int calls = 0;
    for (int seen = 0; seen < (period == 0 ? 1 : 50); now.addAndGet(waits.get(1))) {
      assertTrue(++calls < 10_000, "the task no longer runs");
      task.run();
      if (runs.get() == seen) continue;
      seen++;
      long early = expected - (now.get() - last);
      assertTrue(early >= 0, "run " + seen + " is " + -early + " ns late");
      assertTrue(early < MILLISECONDS.toNanos(1 + expected / PlannedTask.LONGEST_WAIT));
      last = now.get();
      expected = period;
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void longPeriodDoesNotRunEarlyOnAnExactServer(boolean fixedRate) {
    long delay = SECONDS.toNanos(10);
    long period = DAYS.toNanos(1);
    var now = new AtomicLong();
    var runs = new ArrayList<Long>();
    var task =
        new PlannedTask<>(
            () -> runs.add(now.get()), open, period, fixedRate, now::get, ignored -> {});
    task.start(server, delay);
    for (; runs.size() < 3; now.addAndGet(PlannedTask.LONGEST_WAIT)) {
      assertTrue(now.get() <= delay + 2 * period, "the task no longer runs");
      task.run();
    }
    assertEquals(List.of(delay, delay + period, delay + 2 * period), runs);
  }

  private static long wholeMillis(long nanos) {
    return nanos - nanos % MILLISECONDS.toNanos(1);
  }

  @Test
  void earlyCallResetsTheSilenceWindowAndCancelFailureDoesNotBlockRecovery() {
    var now = new AtomicLong();
    var task = new PlannedTask<>(() -> 1, open, SECONDS.toNanos(2), false, now::get, ignored -> {});
    var replacement = mock(ScheduledFuture.class);
    doReturn(handle, replacement)
        .when(server)
        .scheduleWithFixedDelay(eq(task), anyLong(), anyLong(), eq(NANOSECONDS));
    when(handle.cancel(false)).thenThrow(new IllegalStateException("server refused cancellation"));
    task.start(server, SECONDS.toNanos(30));
    now.set(SECONDS.toNanos(2));
    task.run();
    now.set(SECONDS.toNanos(22));
    task.rearmIfSilent(server, now.get());
    verify(handle, never()).cancel(false);
    now.addAndGet(SECONDS.toNanos(1));
    task.rearmIfSilent(server, now.get());
    verify(handle).cancel(false);
    verify(server)
        .scheduleWithFixedDelay(task, SECONDS.toNanos(1), SECONDS.toNanos(2), NANOSECONDS);
    task.cancel(false);
    verify(replacement).cancel(false);
  }

  @Test
  void earlyCallDoesNothing() {
    var task = plan(() -> fail("too early"), 0, false);
    task.start(server, Long.MAX_VALUE);
    task.run();
    assertFalse(task.isDone());
    assertTrue(task.getDelay(NANOSECONDS) > 0);
    assertEquals(0, task.compareTo(task));
  }

  @Test
  void completesOnce() throws Exception {
    var calls = new AtomicInteger();
    var task = plan(calls::incrementAndGet, 0, false);
    task.start(server, 0);
    task.run();
    task.run();
    assertTrue(task.isDone());
    assertFalse(task.isCancelled());
    assertEquals(1, task.get());
    assertEquals(1, calls.get());
    assertTrue(open.isEmpty());
    verify(handle).cancel(false);
  }

  @Test
  void failureReachesCaller() {
    var failure = new IllegalStateException();
    var task =
        plan(
            () -> {
              throw failure;
            },
            0,
            false);
    task.start(server, 0);
    task.run();
    assertTrue(task.isDone());
    assertFalse(task.isCancelled());
    assertSame(failure, assertThrows(ExecutionException.class, task::get).getCause());
    verify(handle).cancel(false);
  }

  @Test
  void cancelInsideRun() {
    var task = plan(() -> open.iterator().next().cancel(false), 0, false);
    task.start(server, 0);
    task.run();
    assertTrue(task.isDone());
    assertTrue(task.isCancelled());
    assertThrows(CancellationException.class, task::get);
    assertTrue(open.isEmpty());
    verify(handle).cancel(false);
  }

  @Test
  void completionBeforeServerReturnsCancelsRepetition() throws Exception {
    var task = plan(() -> 7, 0, false);
    doAnswer(
            call -> {
              task.run();
              return handle;
            })
        .when(server)
        .scheduleWithFixedDelay(eq(task), anyLong(), anyLong(), eq(NANOSECONDS));
    task.start(server, 0);
    assertEquals(7, task.get());
    verify(handle).cancel(false);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void repeatsUntilFailure(boolean fixedRate) {
    var calls = new AtomicInteger();
    var task =
        plan(
            () -> {
              if (calls.incrementAndGet() == 2) throw new IllegalStateException();
              return 1;
            },
            1,
            fixedRate);
    task.start(server, 0);
    task.run();
    assertFalse(task.isDone());
    task.run();
    task.run();
    assertEquals(2, calls.get());
    assertTrue(task.isDone());
    assertThrows(ExecutionException.class, task::get);
    verify(handle).cancel(false);
  }
}
