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
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.parser.CronParser;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import org.junit.jupiter.api.Test;
import run.ratchet.store.spi.JobAuditStore;

class ServerSchedulerTest {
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
