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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.enterprise.context.ContextNotActiveException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.ri.core.internal.DefaultPollerScheduler;
import run.ratchet.ri.core.internal.PollerCycleExecutor;

@ExtendWith(MockitoExtension.class)
class PollerSchedulerTest {

  @Mock private PollerCycleExecutor pollerCycleExecutor;
  @Mock private ScheduledExecutorService executor;
  @Mock private ScheduledFuture<Object> handle;

  @Test
  void wakeupBeforeStartDoesNotScheduleAnExtraCycle() {
    doReturn(handle)
        .when(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    DefaultPollerScheduler scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    scheduler.wakeup();

    assertDoesNotThrow(() -> scheduler.start(executor));

    verify(executor)
        .scheduleWithFixedDelay(any(Runnable.class), eq(0L), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void stopLetsAnActiveCycleFinishAndAllowsRestart() throws Exception {
    DefaultPollerScheduler scheduler = createScheduler();
    CountDownLatch inCycle = new CountDownLatch(1);
    CountDownLatch finishCycle = new CountDownLatch(1);
    when(pollerCycleExecutor.tick())
        .thenAnswer(
            invocation -> {
              inCycle.countDown();
              assertTrue(finishCycle.await(10, TimeUnit.SECONDS));
              return 5000L;
            });

    scheduler.start(executor);
    ArgumentCaptor<Runnable> cycle = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .scheduleWithFixedDelay(cycle.capture(), eq(0L), eq(5000L), eq(TimeUnit.MILLISECONDS));
    FutureTask<Void> activeCycle = new FutureTask<>(cycle.getValue(), null);
    new Thread(activeCycle).start();
    try {
      assertTrue(inCycle.await(5, TimeUnit.SECONDS));
      scheduler.stop();
      assertFalse(scheduler.awaitCurrentCycle(Duration.ZERO));
      FutureTask<Boolean> interruptedWait =
          new FutureTask<>(
              () -> {
                Thread.currentThread().interrupt();
                return !scheduler.awaitCurrentCycle(Duration.ofSeconds(10))
                    && Thread.currentThread().isInterrupted();
              });
      new Thread(interruptedWait).start();
      assertTrue(interruptedWait.get(5, TimeUnit.SECONDS));

      FutureTask<Boolean> stopped =
          new FutureTask<>(() -> scheduler.awaitCurrentCycle(Duration.ofSeconds(10)));
      Thread waiter = new Thread(stopped);
      waiter.start();
      await()
          .atMost(Duration.ofSeconds(5))
          .until(() -> waiter.getState() == Thread.State.TIMED_WAITING);
      assertFalse(stopped.isDone());

      finishCycle.countDown();
      assertTrue(stopped.get(5, TimeUnit.SECONDS));
      activeCycle.get(5, TimeUnit.SECONDS);
      verify(executor)
          .scheduleWithFixedDelay(
              any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));

      scheduler.start(executor);
      verify(executor, times(2))
          .scheduleWithFixedDelay(
              any(Runnable.class), eq(0L), eq(5000L), eq(TimeUnit.MILLISECONDS));
      scheduler.stop();
    } finally {
      finishCycle.countDown();
    }
  }

  @Test
  void aCycleCanStopItsOwnSchedulerWithoutWaitingForItself() throws Exception {
    DefaultPollerScheduler scheduler = createScheduler();
    AtomicReference<Boolean> awaited = new AtomicReference<>();
    when(pollerCycleExecutor.tick())
        .thenAnswer(
            invocation -> {
              scheduler.stop();
              awaited.set(scheduler.awaitCurrentCycle(Duration.ofSeconds(10)));
              return 5000L;
            });

    scheduler.start(executor);
    ArgumentCaptor<Runnable> cycle = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .scheduleWithFixedDelay(cycle.capture(), eq(0L), eq(5000L), eq(TimeUnit.MILLISECONDS));
    FutureTask<Void> activeCycle = new FutureTask<>(cycle.getValue(), null);
    Thread owner = new Thread(activeCycle);
    owner.start();
    try {
      activeCycle.get(5, TimeUnit.SECONDS);
      verify(handle).cancel(false);
      assertFalse(awaited.get());
      assertTrue(scheduler.awaitCurrentCycle(Duration.ZERO));
    } finally {
      owner.interrupt();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void refusedPlansKeepRepeatingUntilAcceptedOrStopped(boolean stop) {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    var next = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(handle)
        .doThrow(new RejectedExecutionException("busy"))
        .doThrow(new RejectedExecutionException("busy"))
        .doThrow(new RejectedExecutionException("busy"))
        .doReturn(next)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.start(executor);
    Runnable current = cycle.getValue();

    for (int i = 0; i < 3; i++) {
      current.run();
      verify(handle, never()).cancel(anyBoolean());
    }
    if (stop) {
      scheduler.stop();
    } else {
      current.run();
      verify(next, never()).cancel(anyBoolean());
    }
    verify(handle).cancel(false);
    verify(executor, times(stop ? 4 : 5))
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    if (!stop) {
      scheduler.stop();
      verify(next).cancel(false);
    }
  }

  @Test
  void refusedPlansWarnOnceUntilOneIsAccepted() {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    var busy = new RejectedExecutionException("busy");
    doReturn(handle)
        .doThrow(busy, busy)
        .doReturn(handle)
        .doThrow(busy)
        .doReturn(handle)
        .doThrow(busy)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.start(executor);
    Runnable current = cycle.getValue();
    var log = mock(Handler.class);
    var logger = Logger.getLogger(DefaultPollerScheduler.class.getName());
    logger.addHandler(log);
    try {
      for (int i = 0; i < 5; i++) current.run();
      // A refusal while the server stops is expected.
      when(executor.isShutdown()).thenReturn(true);
      current.run();
    } finally {
      logger.removeHandler(log);
    }
    verify(executor, times(7))
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    verify(log, times(2))
        .publish(argThat(entry -> entry.getLevel().intValue() == Level.WARNING.intValue()));
  }

  @Test
  void refusedWakeupKeepsThePlannedPoll() {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    doReturn(handle)
        .doThrow(new RejectedExecutionException("busy"))
        .when(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.start(executor);

    assertThrows(RejectedExecutionException.class, scheduler::wakeup);

    verify(handle, never()).cancel(anyBoolean());
    scheduler.stop();
    verify(handle).cancel(false);
  }

  @Test
  void restartDuringPollLeavesOnePlan() {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    var restarted = mock(ScheduledFuture.class);
    var next = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(handle, restarted, next)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    when(pollerCycleExecutor.tick())
        .thenAnswer(
            call -> {
              scheduler.stop();
              scheduler.start(executor);
              return 5000L;
            });
    scheduler.start(executor);

    cycle.getValue().run();

    verify(handle).cancel(false);
    verify(restarted).cancel(false);
    verify(next, never()).cancel(anyBoolean());
    verify(executor, times(3))
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.stop();
    verify(next).cancel(false);
  }

  @Test
  @Timeout(30)
  void finishingWithoutReschedulingPreservesRestart() throws Exception {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    var restarted = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(handle, restarted)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    var polling = new CountDownLatch(1);
    var fail = new CountDownLatch(1);
    when(pollerCycleExecutor.tick())
        .thenAnswer(
            call -> {
              polling.countDown();
              fail.await();
              throw new IllegalStateException("stopped");
            });
    scheduler.start(executor);
    var lock = DefaultPollerScheduler.class.getDeclaredField("scheduleLock");
    lock.setAccessible(true);
    var task = new FutureTask<Void>(cycle.getValue(), null);
    var thread = new Thread(task);
    thread.start();
    try {
      assertTrue(polling.await(5, TimeUnit.SECONDS));
      synchronized (lock.get(scheduler)) {
        scheduler.stop();
        fail.countDown();
        // The stopped poll has decided to exit and is waiting to finish.
        await()
            .atMost(Duration.ofSeconds(5))
            .until(() -> thread.getState() == Thread.State.BLOCKED);
        scheduler.start(executor);
      }
      task.get(5, TimeUnit.SECONDS);
    } finally {
      fail.countDown();
    }

    verify(handle).cancel(false);
    verify(restarted, never()).cancel(anyBoolean());
    verify(executor, times(2))
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.stop();
    verify(restarted).cancel(false);
  }

  @Test
  void lostCdiContextCancelsThePlanOfARestart() {
    var scheduler = new DefaultPollerScheduler(pollerCycleExecutor);
    var restarted = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(handle, restarted)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    when(pollerCycleExecutor.tick())
        .thenAnswer(
            call -> {
              scheduler.stop();
              scheduler.start(executor);
              throw new ContextNotActiveException("undeployed");
            });
    scheduler.start(executor);

    cycle.getValue().run();

    verify(handle).cancel(false);
    verify(restarted).cancel(false);
    assertEquals(2, cycle.getAllValues().size());
  }

  private DefaultPollerScheduler createScheduler() {
    doReturn(handle)
        .when(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    return new DefaultPollerScheduler(pollerCycleExecutor);
  }
}
