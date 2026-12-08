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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.ri.core.internal.DefaultPollerScheduler;
import run.ratchet.ri.core.internal.PollerCycleExecutor;
import run.ratchet.spi.ExecutorProvider;

@ExtendWith(MockitoExtension.class)
class PollerSchedulerTest {

  @Mock private ExecutorProvider executorProvider;
  @Mock private PollerCycleExecutor pollerCycleExecutor;
  @Mock private ScheduledExecutorService executor;
  @Mock private ScheduledFuture<Object> handle;

  @Test
  void start_doesNotPublishStartedBeforeExecutorIsReady() {
    AtomicReference<DefaultPollerScheduler> schedulerRef = new AtomicReference<>();
    when(executorProvider.getScheduledExecutor())
        .thenAnswer(
            invocation -> {
              schedulerRef.get().wakeup();
              return executor;
            });
    doReturn(handle)
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    DefaultPollerScheduler scheduler =
        new DefaultPollerScheduler(executorProvider, pollerCycleExecutor);
    schedulerRef.set(scheduler);

    assertDoesNotThrow(scheduler::start);

    verify(executor).schedule(any(Runnable.class), eq(0L), eq(TimeUnit.MILLISECONDS));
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

    scheduler.start();
    ArgumentCaptor<Runnable> cycle = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(cycle.capture(), eq(0L), eq(TimeUnit.MILLISECONDS));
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
      verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));

      scheduler.start();
      verify(executor, times(2)).schedule(any(Runnable.class), eq(0L), eq(TimeUnit.MILLISECONDS));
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

    scheduler.start();
    ArgumentCaptor<Runnable> cycle = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(cycle.capture(), eq(0L), eq(TimeUnit.MILLISECONDS));
    FutureTask<Void> activeCycle = new FutureTask<>(cycle.getValue(), null);
    Thread owner = new Thread(activeCycle);
    owner.start();
    try {
      activeCycle.get(5, TimeUnit.SECONDS);
      assertFalse(awaited.get());
      assertTrue(scheduler.awaitCurrentCycle(Duration.ZERO));
    } finally {
      owner.interrupt();
    }
  }

  private DefaultPollerScheduler createScheduler() {
    when(executorProvider.getScheduledExecutor()).thenReturn(executor);
    doReturn(handle)
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    return new DefaultPollerScheduler(executorProvider, pollerCycleExecutor);
  }
}
