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

import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.parser.CronParser;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.tck.api.ManualScheduler;

class ServerSchedulerTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anotherTimerRestartsASilentRepetitionAtItsOriginalDueTime(boolean once) throws Exception {
    var clock = new ManualScheduler(Instant.EPOCH);
    var server = mock(ScheduledExecutorService.class);
    var dropped = mock(ScheduledFuture.class);
    var calls = new AtomicInteger();
    Answer<ScheduledFuture<?>> delegate = delegatesTo(clock);
    Answer<ScheduledFuture<?>> repeat =
        invocation -> {
          // The server accepts the first repetition but never calls it or completes its future.
          if (calls.incrementAndGet() == 1) return dropped;
          return delegate.answer(invocation);
        };
    when(server.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any())).thenAnswer(repeat);
    when(server.scheduleAtFixedRate(any(), anyLong(), anyLong(), any())).thenAnswer(repeat);
    var scheduler = new ServerScheduler(server, clock::nanoTime);
    var runs = new AtomicInteger();
    var timer =
        once
            ? scheduler.schedule(runs::incrementAndGet, 32, SECONDS)
            : scheduler.scheduleAtFixedRate(runs::incrementAndGet, 32, 10, SECONDS);
    scheduler.scheduleWithFixedDelay(() -> {}, 5, 5, SECONDS);

    clock.advance(Duration.ofSeconds(20));
    assertEquals(2, calls.get());
    clock.advance(Duration.ofSeconds(5));
    verify(dropped).cancel(false);
    assertEquals(3, calls.get());
    assertEquals(7, timer.getDelay(SECONDS));
    clock.advance(Duration.ofSeconds(7).minusNanos(1));
    assertEquals(0, runs.get());
    clock.advance(Duration.ofNanos(1));
    assertEquals(1, runs.get());
    if (once) {
      assertTrue(timer.isDone());
      assertEquals(1, timer.get());
    } else {
      clock.advance(Duration.ofSeconds(10));
      assertEquals(2, runs.get());
      assertTrue(timer.cancel(false));
    }
    clock.advance(Duration.ofMinutes(1));
    assertEquals(3, calls.get(), "completed and cancelled timers stay closed");
  }

  @Test
  void submissionsSweepAtMostOncePerSecondEvenAcrossClockWraparound() {
    var now = new AtomicLong(Long.MAX_VALUE - SECONDS.toNanos(20));
    var server = mock(ScheduledExecutorService.class);
    var dropped = mock(ScheduledFuture.class);
    doReturn(dropped).when(server).scheduleAtFixedRate(any(), anyLong(), anyLong(), any());
    var scheduler = new ServerScheduler(server, now::get);
    // The server never calls either timer. The second one falls silent just after the first.
    scheduler.scheduleAtFixedRate(() -> {}, 0, 100, MILLISECONDS);
    now.addAndGet(MILLISECONDS.toNanos(900));
    scheduler.scheduleAtFixedRate(() -> {}, 0, 100, MILLISECONDS);
    now.addAndGet(MILLISECONDS.toNanos(19_700));
    scheduler.execute(() -> {});
    verify(dropped).cancel(false);
    now.addAndGet(SECONDS.toNanos(1) - 1);
    scheduler.execute(() -> {});
    verify(dropped).cancel(false);
    now.incrementAndGet();
    scheduler.schedule(() -> {}, 1, HOURS);
    verify(dropped, times(2)).cancel(false);
  }

  @Test
  void aLongCommandDoesNotCountAsSilence() {
    var now = new AtomicLong();
    var server = mock(ScheduledExecutorService.class);
    var repetition = mock(ScheduledFuture.class);
    var calls = new ArrayList<Runnable>();
    when(server.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any()))
        .thenAnswer(
            call -> {
              calls.add(call.getArgument(0));
              return repetition;
            });
    var scheduler = new ServerScheduler(server, now::get);
    scheduler.scheduleWithFixedDelay(
        () -> {
          // Other activity sweeps while the command runs for a minute.
          for (int second = 0; second < 60; second++) {
            now.addAndGet(SECONDS.toNanos(1));
            scheduler.execute(() -> {});
          }
        },
        0,
        5,
        SECONDS);

    calls.get(0).run();
    now.addAndGet(SECONDS.toNanos(19));
    scheduler.execute(() -> {});
    verify(repetition, never()).cancel(false);
    assertEquals(1, calls.size());
    // The silence counts from the end of the command.
    now.addAndGet(SECONDS.toNanos(2));
    scheduler.execute(() -> {});
    verify(repetition).cancel(false);
    assertEquals(2, calls.size());
  }

  @Test
  void overlappingSweepsArmOnlyOneReplacement() throws Exception {
    var now = new AtomicLong();
    var server = mock(ScheduledExecutorService.class);
    var dropped = mock(ScheduledFuture.class);
    var cancelling = new CountDownLatch(1);
    var resume = new CountDownLatch(1);
    when(dropped.cancel(false))
        .thenAnswer(
            call -> {
              cancelling.countDown();
              assertTrue(resume.await(5, SECONDS));
              return true;
            });
    doReturn(dropped).when(server).scheduleAtFixedRate(any(), anyLong(), anyLong(), any());
    var scheduler = new ServerScheduler(server, now::get);
    scheduler.scheduleAtFixedRate(() -> {}, 0, 1, SECONDS);
    now.set(SECONDS.toNanos(21));
    var worker = Executors.newSingleThreadExecutor();
    try {
      var first = worker.submit(() -> scheduler.execute(() -> {}));
      assertTrue(cancelling.await(5, SECONDS));
      now.addAndGet(SECONDS.toNanos(1));
      scheduler.execute(() -> {});
      resume.countDown();
      first.get(5, SECONDS);
    } finally {
      resume.countDown();
      worker.shutdownNow();
    }
    verify(dropped).cancel(false);
    verify(server, times(2)).scheduleAtFixedRate(any(), anyLong(), anyLong(), any());
  }

  @Test
  void cancelledEntriesReleaseApplicationWhileStillQueued() throws Exception {
    var kept = new ArrayList<Runnable>();
    var pool =
        new ScheduledThreadPoolExecutor(1) {
          // A server's own task object keeps the command, also after a cancel.
          @Override
          protected <V> RunnableScheduledFuture<V> decorateTask(
              Runnable command, RunnableScheduledFuture<V> task) {
            kept.add(command);
            return task;
          }
        };
    var busy = new CountDownLatch(1);
    try {
      // The only thread is busy, so nothing leaves the queue during this test.
      pool.execute(
          () -> {
            try {
              busy.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      var references = planAndStop(pool);
      awaitCollected(references);
      assertEquals(3, kept.size());
      assertEquals(2, pool.getQueue().size());
      for (var entry : pool.getQueue()) {
        assertTrue(((Delayed) entry).getDelay(NANOSECONDS) <= SECONDS.toNanos(5));
      }
    } finally {
      busy.countDown();
      pool.shutdownNow();
    }
  }

  private static void awaitCollected(List<? extends WeakReference<?>> references)
      throws InterruptedException {
    long deadline = System.nanoTime() + SECONDS.toNanos(30);
    while (references.stream().anyMatch(ref -> !ref.refersTo(null))
        && deadline - System.nanoTime() > 0) {
      System.gc();
      Thread.sleep(10);
    }
    for (var ref : references) assertNull(ref.get());
  }

  private List<WeakReference<?>> planAndStop(ScheduledThreadPoolExecutor pool) {
    var loader = new ClassLoader() {};
    var context = new ExecutorClassLoader();
    context.initialize(loader);
    var poller = new Poller();
    var engine = new EngineScheduler(context.wrapManaged(pool), poller);
    var purge = new LogPurgeTimer(mock(JobAuditStore.class), mock(SingletonLeaseService.class));
    purge.init(
        engine,
        7,
        new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ))
            .parse("0 0 2 * * ?"));
    Object marker = new Object();
    var periodic = engine.scheduleAtFixedRate(marker::hashCode, 15, 15, MINUTES);
    purge.stop();
    assertTrue(periodic.cancel(false));
    return List.of(
        new WeakReference<>(purge),
        new WeakReference<>(marker),
        new WeakReference<>(poller),
        new WeakReference<>(loader));
  }

  @Test
  void shutdownOnlyCancelsOurPlans() throws Exception {
    var server = new ScheduledThreadPoolExecutor(1);
    try {
      var scheduler = new ServerScheduler(server);
      var once = scheduler.schedule(() -> 42, 1, HOURS);
      var periodic = scheduler.scheduleWithFixedDelay(() -> {}, 1, 1, HOURS);
      scheduler.shutdown();
      assertTrue(once.isCancelled());
      assertTrue(periodic.isCancelled());
      assertFalse(server.isShutdown());
      assertTrue(scheduler.isShutdown());
      assertThrows(
          RejectedExecutionException.class, () -> scheduler.schedule(() -> {}, 0, SECONDS));
      assertThrows(RejectedExecutionException.class, () -> scheduler.execute(() -> {}));
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  void shutdownReleasesEveryPlanWhenTheServerRefusesToCancel() throws Exception {
    var server = mock(ScheduledExecutorService.class);
    when(server.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any()))
        .thenAnswer(
            call -> {
              var handle = mock(ScheduledFuture.class);
              when(handle.cancel(false)).thenThrow(new IllegalStateException("server is stopping"));
              return handle;
            });
    var scheduler = new ServerScheduler(server);
    var commands = new ArrayList<WeakReference<Object>>();
    var plans = new ArrayList<ScheduledFuture<?>>();
    for (int i = 0; i < 3; i++) {
      var marker = new Object();
      commands.add(new WeakReference<>(marker));
      plans.add(scheduler.schedule(marker::hashCode, 1, HOURS));
    }
    scheduler.shutdown();
    awaitCollected(commands);
    for (var plan : plans) assertTrue(plan.isCancelled());
  }

  @Test
  void shutdownBeforeServerReturnsCancelsBothHandles() {
    var server = mock(ScheduledExecutorService.class);
    var scheduler = new ServerScheduler(server);
    var handle = mock(ScheduledFuture.class);
    when(server.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any()))
        .thenAnswer(
            call -> {
              scheduler.shutdown();
              return handle;
            });
    assertTrue(scheduler.schedule(() -> {}, 0, SECONDS).isCancelled());
    verify(handle).cancel(false);
  }

  @Test
  void rejectionLeavesNoOpenPlan() throws Exception {
    var server = mock(ScheduledExecutorService.class);
    var scheduler = new ServerScheduler(server);
    var refusal = new RejectedExecutionException();
    when(server.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any())).thenThrow(refusal);
    assertSame(
        refusal,
        assertThrows(
            RejectedExecutionException.class, () -> scheduler.schedule(() -> {}, 0, SECONDS)));
    var open = ServerScheduler.class.getDeclaredField("open");
    open.setAccessible(true);
    assertTrue(((Set<?>) open.get(scheduler)).isEmpty());
  }

  @Test
  void rejectsInvalidArguments() {
    var scheduler = new ServerScheduler(mock(ScheduledExecutorService.class));
    assertThrows(NullPointerException.class, () -> scheduler.schedule((Runnable) null, 0, SECONDS));
    assertThrows(NullPointerException.class, () -> scheduler.schedule(() -> 1, 0, null));
    assertThrows(
        IllegalArgumentException.class,
        () -> scheduler.scheduleAtFixedRate(() -> {}, 0, 0, SECONDS));
    assertThrows(
        IllegalArgumentException.class,
        () -> scheduler.scheduleWithFixedDelay(() -> {}, 0, -1, SECONDS));
  }
}
