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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.enterprise.context.ContextNotActiveException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RecurringJobExecutor;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.RecurringJobStore;

class DefaultRecurringSchedulerTest {

  private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

  @Test
  void calculateNextDelay_usesInjectedClock() throws Exception {
    RecurringJobStore jobCrudStore = mock(RecurringJobStore.class);
    when(jobCrudStore.findEarliestRecurringNextFire(any()))
        .thenReturn(Optional.of(NOW.plusSeconds(10)));

    DefaultRecurringScheduler scheduler = scheduler(jobCrudStore);

    assertEquals(9500L, calculateNextDelay(scheduler, 0));
  }

  @Test
  void calculateNextDelay_noRecurringJobsUsesMaxPoll() throws Exception {
    RecurringJobStore jobCrudStore = mock(RecurringJobStore.class);
    when(jobCrudStore.findEarliestRecurringNextFire(any())).thenReturn(Optional.empty());

    DefaultRecurringScheduler scheduler = scheduler(jobCrudStore);

    assertEquals(60000L, calculateNextDelay(scheduler, 0));
  }

  @Test
  void calculateNextDelay_scheduleLeftDueWaitsForMinPoll() throws Exception {
    RecurringJobStore jobCrudStore = mock(RecurringJobStore.class);
    when(jobCrudStore.findEarliestRecurringNextFire(any()))
        .thenReturn(Optional.of(NOW.minusSeconds(60)));

    DefaultRecurringScheduler scheduler = scheduler(jobCrudStore);

    assertEquals(1000L, calculateNextDelay(scheduler, 0));
  }

  @Test
  void calculateNextDelay_processedJobsUsesMinPoll() throws Exception {
    DefaultRecurringScheduler scheduler = scheduler(mock(RecurringJobStore.class));

    assertEquals(1000L, calculateNextDelay(scheduler, 1));
  }

  @Test
  void effectiveClockFailsFastWhenProxyConstructorInstanceIsUsed() throws Exception {
    DefaultRecurringScheduler scheduler = new DefaultRecurringScheduler();
    Method method = DefaultRecurringScheduler.class.getDeclaredMethod("effective");
    method.setAccessible(true);

    InvocationTargetException thrown =
        assertThrows(InvocationTargetException.class, () -> method.invoke(scheduler));

    assertInstanceOf(IllegalStateException.class, thrown.getCause());
  }

  @ParameterizedTest
  @CsvSource({"2, 1, false", "10, 4, false", "300, 120, false", "300, 120, true"})
  void run_failedLeaseRenewalReleasesLeaseButKeepsPolling(
      long ttlSeconds, long renewalSeconds, boolean error) {
    var executor = mock(ScheduledExecutorService.class);
    var scheduledScan = mock(ScheduledFuture.class);
    var renewalTask = mock(ScheduledFuture.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenReturn(scheduledScan);
    AtomicReference<Runnable> renewal = new AtomicReference<>();
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), eq(renewalSeconds), eq(renewalSeconds), eq(TimeUnit.SECONDS)))
        .thenAnswer(
            invocation -> {
              renewal.set(invocation.getArgument(0));
              return renewalTask;
            });

    var lockStore = mock(LockStore.class);
    var lease = new SingletonLease(lockStore, "recurringScheduler", "node-1");
    // A transient lock-store blip on the renewal — the next cycle would re-acquire cleanly.
    when(lockStore.renewLock("recurringScheduler", Duration.ofSeconds(ttlSeconds), "node-1"))
        .thenThrow(
            error
                ? new NoClassDefFoundError("fake")
                : new RuntimeException("transient lock-store blip"))
        .thenReturn(true);
    var singletonLeaseService = mock(SingletonLeaseService.class);
    when(singletonLeaseService.tryAcquire("recurringScheduler", Duration.ofSeconds(ttlSeconds)))
        .thenReturn(Optional.of(lease));
    var nodeIdentityProvider = mock(NodeIdentityProvider.class);
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    var recurringJobExecutor = mock(RecurringJobExecutor.class);
    when(recurringJobExecutor.process(20, "node-1"))
        .thenAnswer(
            invocation -> {
              renewal.get().run();
              return 1;
            });
    var pollerScheduler = mock(PollerScheduler.class);

    DefaultRecurringScheduler scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            singletonLeaseService,
            nodeIdentityProvider,
            recurringJobExecutor,
            new RecurringRegistrationState(),
            pollerScheduler,
            Clock.fixed(NOW, ZoneOffset.UTC),
            ttlSeconds);
    scheduler.init(executor);
    clearInvocations(executor);

    scheduler.run();

    // The current lease is released and the renewal task cancelled, but the poll loop keeps going:
    // a transient renewal failure must not permanently stop recurring scheduling on the node.
    verify(lockStore).unlock("recurringScheduler", "node-1");
    verify(renewalTask).cancel(false);
    verify(pollerScheduler, never()).wakeup();
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), eq(1000L), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void memoryFailureStopsClaimsAndReleasesRecurringLeaseWithoutRescheduling(boolean releaseFails) {
    var executor = mock(ScheduledExecutorService.class);
    var fixture = new PollerFixture(new DefaultDrainController());
    var engine = new EngineScheduler(executor, fixture.poller);
    fixture.poller.init(engine);
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    var lease = new SingletonLease(locks, "recurringScheduler", "node-1");
    when(leases.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenReturn(Optional.of(lease));
    var jobs = mock(RecurringJobExecutor.class);
    var failure = new OutOfMemoryError("scan");
    var release = new AssertionError("release");
    if (releaseFails) doThrow(release).when(locks).unlock("recurringScheduler", "node-1");
    when(jobs.process(20, "node-1")).thenThrow(failure);
    var scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            leases,
            () -> "node-1",
            jobs,
            new RecurringRegistrationState(),
            mock(PollerScheduler.class),
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);
    var plan = mock(ScheduledFuture.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenReturn(plan);
    scheduler.init(engine);
    var scan = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .scheduleWithFixedDelay(scan.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scan.getValue().run();
    verify(plan).cancel(false);
    if (releaseFails) assertSame(release, failure.getSuppressed()[0]);
    verify(locks).unlock("recurringScheduler", "node-1");
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    fixture.assertClaims(0);
    clearInvocations(executor);
    scheduler.kick();
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void errorOtherThanMemoryReleasesLeaseAndKeepsPolling() {
    var executor = mock(ScheduledExecutorService.class);
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    when(leases.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenReturn(Optional.of(new SingletonLease(locks, "recurringScheduler", "node-1")));
    var jobs = mock(RecurringJobExecutor.class);
    when(jobs.process(20, "node-1")).thenThrow(new NoClassDefFoundError("fake"));
    var scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            leases,
            () -> "node-1",
            jobs,
            new RecurringRegistrationState(),
            mock(PollerScheduler.class),
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);
    scheduler.init(executor);
    clearInvocations(executor);

    scheduler.run();

    verify(locks).unlock("recurringScheduler", "node-1");
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), eq(1000L), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void errorWhileReleasingTheLeaseDoesNotBlockLaterScans() {
    var executor = mock(ScheduledExecutorService.class);
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    doThrow(new NoClassDefFoundError("fake")).when(locks).unlock("recurringScheduler", "node-1");
    when(leases.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenReturn(Optional.of(new SingletonLease(locks, "recurringScheduler", "node-1")));
    var scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            leases,
            () -> "node-1",
            mock(RecurringJobExecutor.class),
            new RecurringRegistrationState(),
            mock(PollerScheduler.class),
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);
    scheduler.init(executor);
    clearInvocations(executor);

    scheduler.run();

    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void memoryFailureWhileReleasingTheLeaseStopsClaimsWithoutRescheduling() {
    var executor = mock(ScheduledExecutorService.class);
    var fixture = new PollerFixture(new DefaultDrainController());
    var engine = new EngineScheduler(executor, fixture.poller);
    fixture.poller.init(engine);
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    var failure = new OutOfMemoryError("release");
    doThrow(failure).when(locks).unlock("recurringScheduler", "node-1");
    when(leases.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenReturn(Optional.of(new SingletonLease(locks, "recurringScheduler", "node-1")));
    var scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            leases,
            () -> "node-1",
            mock(RecurringJobExecutor.class),
            new RecurringRegistrationState(),
            mock(PollerScheduler.class),
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);
    var plan = mock(ScheduledFuture.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenReturn(plan);
    scheduler.init(engine);
    var scan = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .scheduleWithFixedDelay(scan.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    clearInvocations(executor);

    scan.getValue().run();
    verify(plan).cancel(false);

    verify(locks).unlock("recurringScheduler", "node-1");
    verify(executor, never())
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    fixture.assertClaims(0);
    clearInvocations(executor);
    scheduler.kick();
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void kick_duringInFlightScanCoalescesIntoSingleChain() {
    var executor = mock(ScheduledExecutorService.class);
    var scheduledScan = mock(ScheduledFuture.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenReturn(scheduledScan);

    var singletonLeaseService = mock(SingletonLeaseService.class);
    when(singletonLeaseService.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenReturn(Optional.empty());
    var nodeIdentityProvider = mock(NodeIdentityProvider.class);
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    var recurringJobExecutor = mock(RecurringJobExecutor.class);
    var pollerScheduler = mock(PollerScheduler.class);

    DefaultRecurringScheduler scheduler =
        new DefaultRecurringScheduler(
            mock(RecurringJobStore.class),
            singletonLeaseService,
            nodeIdentityProvider,
            recurringJobExecutor,
            new RecurringRegistrationState(),
            pollerScheduler,
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);

    // A kick arriving while a cycle is in flight must coalesce, not spawn a second poll chain.
    when(singletonLeaseService.tryAcquire("recurringScheduler", Duration.ofSeconds(300)))
        .thenAnswer(
            invocation -> {
              scheduler.kick();
              return Optional.empty();
            });

    scheduler.init(executor);
    clearInvocations(executor);

    scheduler.run();

    // Exactly one reschedule from the finishing cycle — the in-flight kick was coalesced, not a
    // second self-perpetuating chain.
    verify(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
  }

  /** Registration can publish on another thread while the scheduler starts. */
  @Test
  @Timeout(30)
  void init_publicationDuringTheStartLeavesOneScanPlanned() throws Exception {
    List<ScheduledFuture<?>> planned = new ArrayList<>();
    var executor = mock(ScheduledExecutorService.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenAnswer(
            call -> {
              var scan = mock(ScheduledFuture.class);
              when(scan.cancel(false)).thenAnswer(cancel -> planned.remove(scan));
              planned.add(scan);
              return scan;
            });
    AtomicReference<Thread> publisher = new AtomicReference<>();
    var state =
        new RecurringRegistrationState() {
          @Override
          public void schedulerStarted(Runnable wakeUp) {
            super.schedulerStarted(wakeUp);
            var thread = new Thread(() -> publish(Set.of("daily")));
            publisher.set(thread);
            thread.start();
            while (thread.getState() != Thread.State.TERMINATED
                && thread.getState() != Thread.State.BLOCKED) {
              Thread.onSpinWait();
            }
          }
        };

    scheduler(mock(RecurringJobStore.class), state).init(executor);
    publisher.get().join();

    assertEquals(1, planned.size());
  }

  /** The next attempt publishes the same keys, so nothing else plans a scan. */
  @Test
  void kick_rejectedByTheExecutorKeepsThePlannedScan() {
    var plannedScan = mock(ScheduledFuture.class);
    var executor = mock(ScheduledExecutorService.class);
    when(executor.scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS)))
        .thenReturn(plannedScan)
        .thenThrow(new RejectedExecutionException("busy"));
    var state = new RecurringRegistrationState();
    DefaultRecurringScheduler scheduler = scheduler(mock(RecurringJobStore.class), state);
    scheduler.init(executor);

    assertThrows(RejectedExecutionException.class, () -> state.publish(Set.of("daily")));
    state.publish(Set.of("daily"));

    assertEquals(Set.of("daily"), state.firableKeys());
    verify(plannedScan, never()).cancel(anyBoolean());

    scheduler.stop();
    verify(plannedScan).cancel(false);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void refusedPlansKeepRepeatingUntilAcceptedOrStopped(boolean stop) {
    var executor = mock(ScheduledExecutorService.class);
    var handle = mock(ScheduledFuture.class);
    var scheduler = scheduler(mock(RecurringJobStore.class));
    var next = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(handle)
        .doThrow(new RejectedExecutionException("busy"))
        .doThrow(new RejectedExecutionException("busy"))
        .doThrow(new RejectedExecutionException("busy"))
        .doReturn(next)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.init(executor);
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
    var executor = mock(ScheduledExecutorService.class);
    var handle = mock(ScheduledFuture.class);
    var scheduler = scheduler(mock(RecurringJobStore.class));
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
    scheduler.init(executor);
    Runnable current = cycle.getValue();
    var log = mock(Handler.class);
    var logger = Logger.getLogger(DefaultRecurringScheduler.class.getName());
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

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "true,true"})
  void scanCancelsItsOwnPlanAfterStop(boolean restart, boolean memoryFailure) {
    var executor = mock(ScheduledExecutorService.class);
    var current = mock(ScheduledFuture.class);
    var restarted = mock(ScheduledFuture.class);
    var next = mock(ScheduledFuture.class);
    doReturn(current, restarted, next)
        .when(executor)
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    var leases = mock(SingletonLeaseService.class);
    var scheduler =
        scheduler(mock(RecurringJobStore.class), new RecurringRegistrationState(), leases);
    var failure = new OutOfMemoryError("scan");
    when(leases.tryAcquire(any(), any()))
        .thenAnswer(
            call -> {
              scheduler.stop();
              if (restart) scheduler.init(executor);
              if (memoryFailure) throw failure;
              return Optional.empty();
            });
    scheduler.init(executor);

    if (memoryFailure) {
      assertSame(failure, assertThrows(OutOfMemoryError.class, scheduler::run));
    } else {
      scheduler.run();
    }

    verify(current).cancel(false);
    verify(executor, times(!restart ? 1 : memoryFailure ? 2 : 3))
        .scheduleWithFixedDelay(
            any(Runnable.class), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    if (restart && !memoryFailure) verify(restarted).cancel(false);
    else verify(restarted, never()).cancel(anyBoolean());
    verify(next, never()).cancel(anyBoolean());
    scheduler.stop();
    if (restart) verify(memoryFailure ? restarted : next).cancel(false);
  }

  @Test
  void lostCdiContextCancelsThePlanOfARestart() {
    var executor = mock(ScheduledExecutorService.class);
    var current = mock(ScheduledFuture.class);
    var leases = mock(SingletonLeaseService.class);
    var scheduler =
        scheduler(mock(RecurringJobStore.class), new RecurringRegistrationState(), leases);
    var restarted = mock(ScheduledFuture.class);
    var cycle = ArgumentCaptor.forClass(Runnable.class);
    doReturn(current, restarted)
        .when(executor)
        .scheduleWithFixedDelay(cycle.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    when(leases.tryAcquire(any(), any()))
        .thenAnswer(
            call -> {
              scheduler.stop();
              scheduler.init(executor);
              throw new ContextNotActiveException("undeployed");
            });
    scheduler.init(executor);

    cycle.getValue().run();

    verify(current).cancel(false);
    verify(restarted).cancel(false);
    assertEquals(2, cycle.getAllValues().size());
  }

  @Test
  @Timeout(30)
  void kickWhileScanWaitsForLockLeavesOnePlan() throws Exception {
    var scheduler = scheduler(mock(RecurringJobStore.class));
    var executor = mock(ScheduledExecutorService.class);
    var current = mock(ScheduledFuture.class);
    var kicked = mock(ScheduledFuture.class);
    var next = mock(ScheduledFuture.class);
    var scan = ArgumentCaptor.forClass(Runnable.class);
    doReturn(current, kicked, next)
        .when(executor)
        .scheduleWithFixedDelay(scan.capture(), anyLong(), eq(5000L), eq(TimeUnit.MILLISECONDS));
    scheduler.init(executor);
    var lock = DefaultRecurringScheduler.class.getDeclaredField("scheduleLock");
    lock.setAccessible(true);
    var task = new FutureTask<Void>(scan.getValue(), null);
    var thread = new Thread(task);
    synchronized (lock.get(scheduler)) {
      thread.start();
      while (thread.getState() != Thread.State.BLOCKED) {
        if (!thread.isAlive() || Thread.interrupted())
          throw new AssertionError("Scan did not block");
        Thread.onSpinWait();
      }
      scheduler.kick();
    }
    task.get(5, TimeUnit.SECONDS);

    verify(current).cancel(false);
    verify(kicked).cancel(false);
    verify(next, never()).cancel(anyBoolean());
    assertEquals(3, scan.getAllValues().size());
    scheduler.stop();
    verify(next).cancel(false);
  }

  private static DefaultRecurringScheduler scheduler(RecurringJobStore recurringJobStore) {
    return scheduler(recurringJobStore, new RecurringRegistrationState());
  }

  private static DefaultRecurringScheduler scheduler(
      RecurringJobStore recurringJobStore, RecurringRegistrationState registrationState) {
    return scheduler(recurringJobStore, registrationState, mock(SingletonLeaseService.class));
  }

  private static DefaultRecurringScheduler scheduler(
      RecurringJobStore recurringJobStore,
      RecurringRegistrationState registrationState,
      SingletonLeaseService leases) {
    DefaultRecurringScheduler scheduler =
        new DefaultRecurringScheduler(
            recurringJobStore,
            leases,
            mock(NodeIdentityProvider.class),
            mock(RecurringJobExecutor.class),
            registrationState,
            mock(PollerScheduler.class),
            Clock.fixed(NOW, ZoneOffset.UTC),
            300);
    scheduler.configure(1000L, 60000L, 20);
    return scheduler;
  }

  private static long calculateNextDelay(DefaultRecurringScheduler scheduler, int processedCount)
      throws Exception {
    Method method =
        DefaultRecurringScheduler.class.getDeclaredMethod("calculateNextDelay", int.class);
    method.setAccessible(true);
    return (long) method.invoke(scheduler, processedCount);
  }
}
