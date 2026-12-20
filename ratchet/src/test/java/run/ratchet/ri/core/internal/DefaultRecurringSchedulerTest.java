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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
    when(executor.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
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
    verify(executor).schedule(any(Runnable.class), eq(1000L), eq(TimeUnit.MILLISECONDS));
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
    scheduler.init(engine);
    var scan = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(scan.capture(), anyLong(), eq(TimeUnit.MILLISECONDS));
    assertSame(failure, assertThrows(OutOfMemoryError.class, scan.getValue()::run));
    if (releaseFails) assertSame(release, failure.getSuppressed()[0]);
    verify(locks).unlock("recurringScheduler", "node-1");
    verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    fixture.assertClaims(0);
    clearInvocations(executor);
    scheduler.kick();
    verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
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
    verify(executor).schedule(any(Runnable.class), eq(1000L), eq(TimeUnit.MILLISECONDS));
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

    verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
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
    scheduler.init(engine);
    var scan = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(scan.capture(), anyLong(), eq(TimeUnit.MILLISECONDS));
    clearInvocations(executor);

    assertSame(failure, assertThrows(OutOfMemoryError.class, scan.getValue()::run));

    verify(executor, never()).schedule(any(Runnable.class), anyLong(), any());
    fixture.assertClaims(0);
    clearInvocations(executor);
    scheduler.kick();
    verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void kick_duringInFlightScanCoalescesIntoSingleChain() {
    var executor = mock(ScheduledExecutorService.class);
    var scheduledScan = mock(ScheduledFuture.class);
    when(executor.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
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
    verify(executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
  }

  /** Registration can publish on another thread while the scheduler starts. */
  @Test
  @Timeout(30)
  void init_publicationDuringTheStartLeavesOneScanPlanned() throws Exception {
    List<ScheduledFuture<?>> planned = new ArrayList<>();
    var executor = mock(ScheduledExecutorService.class);
    when(executor.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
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
    when(executor.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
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

  private static DefaultRecurringScheduler scheduler(RecurringJobStore recurringJobStore) {
    return scheduler(recurringJobStore, new RecurringRegistrationState());
  }

  private static DefaultRecurringScheduler scheduler(
      RecurringJobStore recurringJobStore, RecurringRegistrationState registrationState) {
    DefaultRecurringScheduler scheduler =
        new DefaultRecurringScheduler(
            recurringJobStore,
            mock(SingletonLeaseService.class),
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
