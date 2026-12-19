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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.ExecutionResult;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.api.ManualScheduler;

@ExtendWith(MockitoExtension.class)
class JobExecutorServiceTest {

  private static final UUID JOB_ID = new UUID(0L, 55L);
  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  @Mock private PoolRegistry poolRegistry;
  @Mock private ThreadPoolManager pool;
  @Mock private JobTimeoutHandler timeoutHandler;
  @Mock private ExecutorProvider executorProvider;
  @Mock private ExecutorService jobExecutor;
  @Mock private ScheduledExecutorService scheduledExecutor;
  @Mock private ScheduledFuture<Object> softTimeout;
  @Mock private ScheduledFuture<Object> hardTimeout;

  private DefaultJobExecutorService service;

  @BeforeEach
  void setUp() {
    service =
        new DefaultJobExecutorService(
            new AttemptRunner(
                null,
                null,
                poolRegistry,
                timeoutHandler,
                executorProvider,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                new JobTransaction(),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                mock(AfterCommitRegistrar.class),
                mock(JobStateFlusher.class),
                FIXED_CLOCK,
                RatchetOptions.builder().build()),
            null);
  }

  @Test
  void allReleaseHandOffsUseReleaseExecutor() throws Exception {
    JobStore store = mock(JobStore.class);
    ResourcePermitService permits = mock(ResourcePermitService.class);
    DefaultJobExecutorService wiredService = wiredReleaseService(store, permits);
    ScheduledExecutorService releases = mock(ScheduledExecutorService.class);
    when(executorProvider.getReleaseExecutor()).thenReturn(releases);
    // Exercise the service's helpers with their production wiring.
    HeldKeyReleases holds = wiredService.attempts.holdReleases;
    PermitReleases permitReleases = wiredService.attempts.permitReleases;
    AttemptWrites writes = wiredService.attemptWrites();
    try {
      Thread.currentThread().interrupt();
      holds.release(JOB_ID, 1);
      permitReleases.release("gpu", JOB_ID, 1);
      assertTrue(
          writes.handOffClaim(
              JOB_ID, 1, "release", FIXED_NOW, 0, () -> false, () -> {}, () -> {}, () -> {}));
    } finally {
      Thread.interrupted();
    }
    verify(executorProvider, Mockito.times(3)).getReleaseExecutor();
    verify(executorProvider, never()).getScheduledExecutor();
    verify(releases, Mockito.times(2))
        .schedule(any(Runnable.class), eq(0L), eq(TimeUnit.NANOSECONDS));
    // The claim drain is armed for its absolute due time, one second after hand-off.
    verify(releases, Mockito.times(3))
        .schedule(any(Runnable.class), Mockito.anyLong(), eq(TimeUnit.NANOSECONDS));
    Mockito.verifyNoInteractions(store, permits);
  }

  @Test
  void refusedReleaseHandOffsUseScheduledExecutorForResubmission() throws Exception {
    JobStore store = mock(JobStore.class);
    ResourcePermitService permits = mock(ResourcePermitService.class);
    DefaultJobExecutorService wiredService = wiredReleaseService(store, permits);
    ScheduledExecutorService releases = mock(ScheduledExecutorService.class);
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    when(executorProvider.getReleaseExecutor()).thenReturn(releases);
    when(executorProvider.getScheduledExecutor()).thenReturn(timers);
    Mockito.doThrow(new RejectedExecutionException("busy"))
        .when(releases)
        .schedule(any(Runnable.class), Mockito.anyLong(), any(TimeUnit.class));
    PermitReleases permitReleases = wiredService.attempts.permitReleases;
    AttemptWrites writes = wiredService.attemptWrites();
    try {
      Thread.currentThread().interrupt();
      permitReleases.release("gpu", JOB_ID, 2);
      writes.retryOutcome(
          "outcome",
          () -> {
            throw new AssertionError("write on caller");
          });
      assertTrue(
          writes.handOffClaim(
              JOB_ID, 2, "release", FIXED_NOW, 0, () -> false, () -> {}, () -> {}, () -> {}));
    } finally {
      Thread.interrupted();
    }
    verify(executorProvider, Mockito.times(3)).getScheduledExecutor();
    verify(timers, Mockito.times(2))
        .schedule(any(Runnable.class), eq(TimeUnit.SECONDS.toNanos(5)), eq(TimeUnit.NANOSECONDS));
    verify(timers)
        .schedule(any(Runnable.class), eq(TimeUnit.SECONDS.toNanos(1)), eq(TimeUnit.NANOSECONDS));
    Mockito.verifyNoInteractions(store, permits);
  }

  @Test
  void manualSchedulerRunsAllFourReleaseHelpers() throws Exception {
    ManualScheduler scheduler = new ManualScheduler(FIXED_NOW);
    JobStore store = mock(JobStore.class);
    ResourcePermitService permits = mock(ResourcePermitService.class);
    var service = wiredReleaseService(store, permits, manualTiming(scheduler));
    when(executorProvider.getReleaseExecutor()).thenReturn(scheduler);
    AtomicBoolean outcomeWritten = new AtomicBoolean();
    AtomicBoolean claimRejected = new AtomicBoolean();
    try {
      Thread.currentThread().interrupt();
      service.attempts.holdReleases.release(JOB_ID, 1);
      service.attempts.permitReleases.release("gpu", JOB_ID, 1);
      service.attemptWrites().retryOutcome("outcome", () -> outcomeWritten.set(true));
      service
          .attemptWrites()
          .handOffClaim(
              JOB_ID,
              1,
              "reason",
              FIXED_NOW,
              0,
              () -> false,
              () -> {},
              () -> claimRejected.set(true),
              () -> {});
    } finally {
      Thread.interrupted();
    }
    Mockito.verifyNoInteractions(store, permits);
    assertFalse(outcomeWritten.get());
    scheduler.advance(Duration.ZERO);
    verify(store).releaseBusinessKeyHold(JOB_ID, 1);
    verify(permits).release("gpu", JOB_ID, 1);
    assertTrue(outcomeWritten.get());
    scheduler.advance(Duration.ofMillis(999));
    assertFalse(claimRejected.get());
    scheduler.advance(Duration.ofMillis(1));
    verify(store).releaseClaim(JOB_ID, "reason", FIXED_NOW, 0, 1L);
    assertTrue(claimRejected.get());
  }

  @Test
  void nodeWiringSharesOneWriterAcrossExecutorsWithoutResolvingProviders() {
    var scheduler = new ManualScheduler(FIXED_NOW);
    var store = mock(JobStore.class);
    var permits = mock(ResourcePermitService.class);
    var watchdog =
        new JobTimeoutHandler(
            store, store, store, null, 50, 30, scheduler.clock(), null, null, null, 1);
    var timing = manualTiming(scheduler);
    var first = wiredReleaseService(store, permits, timing, watchdog);
    var second = wiredReleaseService(store, permits, timing, watchdog);

    var writer = first.attemptWrites();
    assertSame(writer, second.attemptWrites());
    Mockito.verifyNoInteractions(executorProvider, store, permits);

    when(executorProvider.getReleaseExecutor()).thenReturn(scheduler);
    var wrote = new AtomicBoolean();
    assertSame(
        ReleaseRetries.Result.ACCEPTED,
        writer.deferGuardedOutcome("guarded completion", () -> wrote.set(true)));
    scheduler.advance(AttemptWrites.FIRST_RETRY_DELAY.minusNanos(1));
    assertFalse(wrote.get());
    scheduler.advance(Duration.ofNanos(1));
    assertTrue(wrote.get());
    verify(executorProvider, never()).getScheduledExecutor();
  }

  @Test
  void sharedRecoveryRetainsWritesUntilTheLastExecutorStops() {
    var clock = new ManualScheduler(FIXED_NOW);
    var store = mock(JobStore.class);
    var watchdog =
        new JobTimeoutHandler(
            store, store, store, null, 50, 30, clock.clock(), null, null, null, 1);
    var permits = mock(ResourcePermitService.class);
    var first = wiredReleaseService(store, permits, manualTiming(clock), watchdog);
    var second = wiredReleaseService(store, permits, manualTiming(clock), watchdog);
    var refusing = mock(ScheduledExecutorService.class);
    when(executorProvider.getReleaseExecutor()).thenReturn(refusing);
    when(executorProvider.getScheduledExecutor()).thenReturn(refusing);
    Mockito.doThrow(new RejectedExecutionException("busy"))
        .when(refusing)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));

    first.startGuardedOutcomeRecovery();
    second.startGuardedOutcomeRecovery();
    var recovered = new AtomicBoolean();
    assertSame(
        ReleaseRetries.Result.ACCEPTED,
        second.attemptWrites().deferGuardedOutcome("owed write", () -> recovered.set(true)));
    first.stopGuardedOutcomeRecovery();
    first.stopGuardedOutcomeRecovery();
    clock.advance(AttemptWrites.FIRST_RETRY_DELAY);
    second.recoverGuardedOutcome();
    assertTrue(recovered.get());

    second.startGuardedOutcomeRecovery();
    var dropped = new AtomicBoolean();
    assertSame(
        ReleaseRetries.Result.ACCEPTED,
        second.attemptWrites().deferGuardedOutcome("shutdown write", () -> dropped.set(true)));
    second.stopGuardedOutcomeRecovery();
    clock.advance(AttemptWrites.FIRST_RETRY_DELAY);
    second.recoverGuardedOutcome();
    assertFalse(dropped.get());
  }

  private static ExecutionTiming manualTiming(ManualScheduler scheduler) {
    return new ExecutionTiming(
        scheduler.clock(), scheduler::nanoTime, scheduler::sleep, scheduler::await);
  }

  private DefaultJobExecutorService wiredReleaseService(
      JobStore store, ResourcePermitService permits) {
    return wiredReleaseService(store, permits, ExecutionTiming.system(FIXED_CLOCK));
  }

  private DefaultJobExecutorService wiredReleaseService(
      JobStore store, ResourcePermitService permits, ExecutionTiming timing) {
    return wiredReleaseService(store, permits, timing, timeoutHandler);
  }

  private DefaultJobExecutorService wiredReleaseService(
      JobStore store,
      ResourcePermitService permits,
      ExecutionTiming timing,
      JobTimeoutHandler watchdog) {
    return wiredReleaseService(store, permits, timing, watchdog, null);
  }

  private DefaultJobExecutorService wiredReleaseService(
      JobStore store,
      ResourcePermitService permits,
      ExecutionTiming timing,
      JobTimeoutHandler watchdog,
      PollerScheduler poller) {
    return new DefaultJobExecutorService(
        new AttemptRunner(
            timing,
            null,
            null,
            poolRegistry,
            watchdog,
            executorProvider,
            store,
            permits,
            null,
            null,
            null,
            null,
            null,
            new JobTransaction(),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            mock(AfterCommitRegistrar.class),
            mock(JobStateFlusher.class),
            RatchetOptions.builder().build()),
        poller);
  }

  @Test
  void executionRejectsMissingClaimSequence() {
    when(poolRegistry.pool(any())).thenReturn(pool);
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setJobType(JobExecutionType.SINGLE);
    job.setClaimSeq(null);
    var failure =
        Assertions.assertThrows(NullPointerException.class, () -> service.execute(job, "platform"));
    Assertions.assertEquals("job " + JOB_ID + " has no claim sequence", failure.getMessage());
    verify(jobExecutor, never()).execute(any(Runnable.class));
    verify(timeoutHandler, never())
        .scheduleTimeoutMonitoring(
            any(Attempt.class), any(), any(), any(), any(AttemptWrites.class));
    verify(pool).releasePermit(JobExecutionType.SINGLE);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void trackedRunnerReleasesConcretePoolWithWakeupOnlyWhileAdmitted(boolean closeBeforeRun)
      throws InterruptedException {
    JobStore store = mock(JobStore.class);
    ResourcePermitService permits = mock(ResourcePermitService.class);
    var poller = mock(PollerScheduler.class);
    var executor =
        wiredReleaseService(
            store, permits, ExecutionTiming.system(FIXED_CLOCK), timeoutHandler, poller);
    var idle = new AtomicInteger();
    var quiescent = executor.onIdle(idle::incrementAndGet);
    var audit = mock(ClaimExecutionAuditStore.class);
    when(store.capability(ClaimExecutionAuditStore.class)).thenReturn(Optional.of(audit));
    var concretePool =
        new ThreadPoolManager(
            "platform",
            executorProvider,
            null,
            ThreadPoolManager.AccountingMode.SEMAPHORE,
            Map.of(JobExecutionType.SINGLE, 2));
    assertTrue(concretePool.tryAcquirePermit(JobExecutionType.SINGLE));
    assertTrue(concretePool.tryAcquirePermit(JobExecutionType.SINGLE));
    var active = new AtomicBoolean(true);
    when(poolRegistry.pool("platform"))
        .thenAnswer(
            invocation -> {
              assertTrue(active.get(), "pool registry was resolved after closing admission");
              return concretePool;
            });
    when(executorProvider.getJobExecutor("platform")).thenReturn(Optional.of(jobExecutor));
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    var claim =
        new JobClaimDto(
            JOB_ID,
            JobStatus.RUNNING,
            JobExecutionType.SINGLE,
            JobPriority.NORMAL,
            FIXED_NOW,
            0,
            30,
            "node-1",
            FIXED_NOW,
            null,
            0,
            2,
            "platform",
            null,
            7L);
    var attempt = new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    when(timeoutHandler.newAttempt(JOB_ID, 30, FIXED_NOW, 0, 7L, "node-1")).thenReturn(attempt);

    assertFalse(executor.execute(claim, "platform").isRejected());
    var runnable = ArgumentCaptor.forClass(Runnable.class);
    verify(jobExecutor).execute(runnable.capture());
    assertTrue(attempt.usesFinalizationAdmission());

    if (closeBeforeRun) {
      executor.closeFinalizationAdmission();
      active.set(false);
    }
    runnable.getValue().run();

    verify(store).capability(ClaimExecutionAuditStore.class);
    verify(store, Mockito.times(closeBeforeRun ? 0 : 1)).findById(JOB_ID);
    // The row is missing, so the worker tries to give its claim back.
    verify(store, Mockito.times(closeBeforeRun ? 0 : 1))
        .releaseClaim(eq(JOB_ID), any(), any(), eq(0), eq(7L));
    Mockito.verifyNoMoreInteractions(store);
    Mockito.verifyNoInteractions(audit, permits);
    verify(poolRegistry).pool("platform");
    verify(poller, Mockito.times(closeBeforeRun ? 0 : 1)).wakeup();
    assertEquals(1, concretePool.getAvailableCapacity(JobExecutionType.SINGLE));
    assertTrue(quiescent.getAsBoolean());
    assertEquals(1, idle.get());
    assertTrue(executor.awaitIdle(Duration.ZERO));
  }

  @Test
  void preparesSeparateWorkersWithTheSameNodeWrites() {
    when(timeoutHandler.newAttempt(JOB_ID, 30, FIXED_NOW, 0, 7L, "node-1"))
        .thenReturn(new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1"));
    when(timeoutHandler.newAttempt(JOB_ID, 30, FIXED_NOW, 0, 8L, "node-1"))
        .thenReturn(new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 8L, "node-1"));
    var job = new JobEntity();
    job.setTimeoutSec(30);
    job.setPickedBy("node-1");
    job.setId(JOB_ID);
    job.setClaimSeq(7L);
    var admission = new FinalizationAdmission();
    var first = service.attempts.prepare(job, FIXED_NOW, admission);
    var reclaimed = new JobEntity();
    reclaimed.setId(JOB_ID);
    reclaimed.setTimeoutSec(30);
    reclaimed.setPickedBy("node-1");
    reclaimed.setClaimSeq(8L);
    var second = service.attempts.prepare(reclaimed, FIXED_NOW, admission);
    assertNotNull(first.attempt());
    assertNotNull(second.attempt());
    assertNotSame(first.attempt(), second.attempt());
    assertEquals(7L, first.attempt().claimSeq());
    assertEquals(8L, second.attempt().claimSeq());
    assertNotSame(first.worker(), second.worker());
    assertEquals(7L, first.worker().expectedClaimSeq());
    assertEquals(8L, second.worker().expectedClaimSeq());
    assertSame(service.attemptWrites(), first.worker().writes);
    assertSame(service.attemptWrites(), second.worker().writes);
  }

  @Test
  void acceptedQueuedCancellationReleasesPermitExactlyOnce() throws Exception {
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setId(JOB_ID);
    job.setClaimSeq(7L);
    job.setPickedBy("node-1");
    Attempt attempt =
        new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    when(timeoutHandler.newAttempt(JOB_ID, job.getTimeoutSec(), FIXED_NOW, 0, 7L, "node-1"))
        .thenReturn(attempt);
    ExecutionResult result = service.execute(job, "platform");
    verify(timeoutHandler)
        .scheduleTimeoutMonitoring(
            eq(attempt),
            any(Future.class),
            eq(scheduledExecutor),
            eq(FIXED_NOW),
            eq(service.attemptWrites()));
    assertFalse(result.isRejected());
    ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
    verify(jobExecutor).execute(queued.capture());
    attempt.cancelExecution(result.future());
    queued.getValue().run();
    attempt.cancelExecution(result.future());
    verify(pool).releasePermit(JobExecutionType.SINGLE);
    assertTrue(service.awaitIdle(Duration.ZERO));
  }

  @Test
  void shutdownRevokesActiveAttemptBeforeCancellation() throws Exception {
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setId(JOB_ID);
    job.setClaimSeq(7L);
    job.setPickedBy("node-1");
    Attempt attempt =
        new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    when(timeoutHandler.newAttempt(JOB_ID, job.getTimeoutSec(), FIXED_NOW, 0, 7L, "node-1"))
        .thenReturn(attempt);
    ExecutionResult result = service.execute(job, "platform");
    verify(timeoutHandler)
        .scheduleTimeoutMonitoring(
            eq(attempt),
            any(Future.class),
            eq(scheduledExecutor),
            eq(FIXED_NOW),
            any(AttemptWrites.class));
    assertFalse(result.isRejected());
    ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
    verify(jobExecutor).execute(queued.capture());
    service.shutdownActiveExecutions();
    assertTrue(attempt.isSuperseded());
    assertTrue(attempt.isRevoked());
    assertTrue(result.future().isCancelled());
    queued.getValue().run();
    verify(pool).releasePermit(JobExecutionType.SINGLE);
    assertTrue(service.awaitIdle(Duration.ZERO));
  }

  @Test
  void shutdownLetsAnAcceptedJobFinishBeforeResettingClaims() throws Exception {
    CountDownLatch bodyStarted = new CountDownLatch(1);
    CountDownLatch finishBody = new CountDownLatch(1);
    CountDownLatch drainStarted = new CountDownLatch(1);
    RetryBufferDrainer drainer = mock(RetryBufferDrainer.class);
    JobStateManager state = mock(JobStateManager.class);
    JobExecutionCoordinator coordinator =
        new JobExecutionCoordinator(
            mock(JobSubmissionService.class), state, drainer, service, mock(JobStateFlusher.class));
    doAnswer(
            invocation -> {
              drainStarted.countDown();
              return null;
            })
        .when(drainer)
        .shutdown();
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);

    ExecutorService workers = Executors.newSingleThreadExecutor();
    ExecutorService shutdown = Executors.newSingleThreadExecutor();
    doAnswer(
            invocation -> {
              workers.execute(invocation.getArgument(0));
              return null;
            })
        .when(jobExecutor)
        .execute(any(Runnable.class));
    try {
      ExecutionResult result =
          invokeExecute(
              () -> {
                bodyStarted.countDown();
                assertTrue(finishBody.await(5, TimeUnit.SECONDS));
                return null;
              },
              new AtomicReference<>());
      assertFalse(result.isRejected());
      assertTrue(bodyStarted.await(5, TimeUnit.SECONDS));
      assertFalse(service.awaitIdle(Duration.ZERO));
      when(state.resetRunningJobsForNode())
          .thenAnswer(
              invocation -> {
                assertTrue(result.future().isDone());
                assertFalse(result.future().isCancelled());
                return 0;
              });

      Future<?> stopping = shutdown.submit(() -> coordinator.shutdown(Duration.ofSeconds(5)));
      assertTrue(drainStarted.await(5, TimeUnit.SECONDS));
      finishBody.countDown();

      stopping.get(5, TimeUnit.SECONDS);
      result.future().get(5, TimeUnit.SECONDS);
      verify(state).resetRunningJobsForNode();
    } finally {
      finishBody.countDown();
      shutdown.shutdownNow();
      workers.shutdownNow();
    }
  }

  @Test
  void shutdownCancelsFinishedBodyWithoutInterrupting() throws Exception {
    var scheduler = new ManualScheduler(FIXED_NOW);
    service = wiredReleaseService(null, null, manualTiming(scheduler));
    Attempt attempt =
        new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    CountDownLatch writing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch idle = new CountDownLatch(1);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicBoolean interrupted = new AtomicBoolean();
    var quiescent = service.onIdle(idle::countDown);
    Method prepare =
        DefaultJobExecutorService.class.getDeclaredMethod(
            "prepareTask", Callable.class, Runnable.class, Attempt.class, AtomicReference.class);
    prepare.setAccessible(true);
    Callable<Void> callable =
        () -> {
          try {
            assertTrue(attempt.markBodyStarted());
            attempt.markBodyFinished();
            writing.countDown();
            release.await();
            interrupted.set(Thread.currentThread().isInterrupted());
          } catch (Throwable thrown) {
            failure.set(thrown);
          }
          return null;
        };
    FutureTask<?> future =
        (FutureTask<?>)
            prepare.invoke(
                service,
                callable,
                (Runnable) () -> {},
                attempt,
                new AtomicReference<JobTimeoutHandler.TimeoutHandles>());
    Thread worker = new Thread(future);
    worker.start();
    try {
      assertTrue(writing.await(5, TimeUnit.SECONDS));
      assertFalse(service.awaitIdle(Duration.ofMillis(60)));
      Assertions.assertEquals(Duration.ofMillis(60).toNanos(), scheduler.nanoTime());
      Assertions.assertEquals(1, service.shutdownActiveExecutions());
      Assertions.assertEquals(Duration.ofMillis(2060).toNanos(), scheduler.nanoTime());
      assertTrue(future.isCancelled());
      assertFalse(quiescent.getAsBoolean());
      Assertions.assertEquals(1, idle.getCount());
    } finally {
      release.countDown();
      worker.join(5000);
    }
    assertFalse(worker.isAlive());
    Assertions.assertNull(failure.get());
    assertFalse(interrupted.get());
    assertTrue(attempt.isRevoked());
    assertTrue(quiescent.getAsBoolean());
    Assertions.assertEquals(0, idle.getCount());
  }

  @Test
  void publicExecutionRejectionReleasesPermitExactlyOnce() {
    var poller = mock(PollerScheduler.class);
    service =
        wiredReleaseService(
            null, null, ExecutionTiming.system(FIXED_CLOCK), timeoutHandler, poller);
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    Mockito.doThrow(new RejectedExecutionException("full")).when(jobExecutor).execute(any());
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setId(JOB_ID);
    job.setClaimSeq(0L);
    job.setPickedBy("node-1");
    assertTrue(service.execute(job, "platform").isRejected());
    verify(poolRegistry).pool("platform");
    verify(pool).releasePermit(JobExecutionType.SINGLE);
    verify(poller).wakeup();
  }

  @Test
  void closingAdmissionDoesNotWaitForAnAdmittedWakeup() throws Exception {
    var poller = mock(PollerScheduler.class);
    service =
        wiredReleaseService(
            null, null, ExecutionTiming.system(FIXED_CLOCK), timeoutHandler, poller);
    when(poolRegistry.pool("platform")).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    Mockito.doThrow(new RejectedExecutionException("full")).when(jobExecutor).execute(any());
    var wakeupStarted = new CountDownLatch(1);
    var finishWakeup = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              wakeupStarted.countDown();
              assertTrue(finishWakeup.await(5, TimeUnit.SECONDS));
              return null;
            })
        .when(poller)
        .wakeup();
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setJobType(JobExecutionType.SINGLE);
    job.setClaimSeq(7L);
    job.setPickedBy("node-1");
    ExecutorService submitter = Executors.newSingleThreadExecutor();
    try {
      Future<ExecutionResult> rejected = submitter.submit(() -> service.execute(job, "platform"));
      assertTrue(wakeupStarted.await(5, TimeUnit.SECONDS));
      assertTimeoutPreemptively(Duration.ofSeconds(1), service::closeFinalizationAdmission);
      finishWakeup.countDown();
      assertTrue(rejected.get(5, TimeUnit.SECONDS).isRejected());
      verify(pool).releasePermit(JobExecutionType.SINGLE);
      verify(poller).wakeup();
    } finally {
      finishWakeup.countDown();
      submitter.shutdownNow();
    }
  }

  @Test
  void executorThrowingAfterRunnerStartedDoesNotRejectAcceptedWork() throws Exception {
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    doAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(0).run();
              throw new IllegalStateException("executor failed after running task");
            })
        .when(jobExecutor)
        .execute(any(Runnable.class));
    AtomicInteger executions = new AtomicInteger();
    ExecutionResult result =
        invokeExecute(
            () -> {
              executions.incrementAndGet();
              return null;
            },
            new AtomicReference<>());
    assertFalse(result.isRejected());
    assertTrue(result.future().isDone());
    Assertions.assertEquals(1, executions.get());
  }

  @Test
  void immediateCompletionCancelsWatchdogScheduledAfterSubmit() throws Exception {
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    doAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(0).run();
              return null;
            })
        .when(jobExecutor)
        .execute(any(Runnable.class));
    when(timeoutHandler.scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            any(Instant.class),
            any(AttemptWrites.class)))
        .thenReturn(
            new JobTimeoutHandler.TimeoutHandles(softTimeout, null, hardTimeout, null, () -> {}));

    AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef = new AtomicReference<>();
    ExecutionResult result = invokeExecute(() -> null, handlesRef);

    assertFalse(result.isRejected());
    assertTrue(result.future().isDone());
    verify(softTimeout).cancel(false);
    verify(hardTimeout).cancel(false);
    verify(timeoutHandler)
        .scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            eq(FIXED_NOW),
            any(AttemptWrites.class));
  }

  @Test
  void shutdownRejectsLaterSubmissions() throws Exception {
    service.shutdownActiveExecutions();

    ExecutionResult result = invokeExecute(() -> null, new AtomicReference<>());

    assertTrue(result.isRejected());
  }

  @Test
  void watchdogSchedulingFailureRejectsWithoutSubmittingTask() throws Exception {
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    when(timeoutHandler.scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            any(Instant.class),
            any(AttemptWrites.class)))
        .thenThrow(new RejectedExecutionException("scheduler stopped"));

    ExecutionResult result = invokeExecute(() -> null, new AtomicReference<>());

    assertTrue(result.isRejected());
    verify(pool, never()).getExecutor();
    verify(jobExecutor, never()).execute(any(Runnable.class));
  }

  @Test
  void executorLookupFailureRejectsAndClearsActiveFuture() throws Exception {
    IllegalStateException lookupFailure = new IllegalStateException("virtual executor missing");
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenThrow(lookupFailure);
    when(timeoutHandler.scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            any(Instant.class),
            any(AttemptWrites.class)))
        .thenReturn(
            new JobTimeoutHandler.TimeoutHandles(softTimeout, null, hardTimeout, null, () -> {}));

    ExecutionResult result = invokeExecute(() -> null, new AtomicReference<>());

    assertTrue(result.isRejected());
    assertInstanceOf(RejectedExecutionException.class, result.exception());
    assertSame(lookupFailure, result.exception().getCause());
    assertTrue(service.awaitIdle(Duration.ZERO));
    verify(softTimeout).cancel(false);
    verify(hardTimeout).cancel(false);
    verify(jobExecutor, never()).execute(any(Runnable.class));
  }

  @Test
  void shutdownCanCancelWhileExecutorExecuteIsBlocked() throws Exception {
    CountDownLatch enteredExecute = new CountDownLatch(1);
    CountDownLatch releaseExecute = new CountDownLatch(1);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(timeoutHandler.scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            any(Instant.class),
            any(AttemptWrites.class)))
        .thenReturn(
            new JobTimeoutHandler.TimeoutHandles(softTimeout, null, hardTimeout, null, () -> {}));
    doAnswer(
            invocation -> {
              enteredExecute.countDown();
              assertTrue(releaseExecute.await(5, TimeUnit.SECONDS));
              return null;
            })
        .when(jobExecutor)
        .execute(any(Runnable.class));

    Thread submitter =
        new Thread(
            () -> {
              try {
                invokeExecute(() -> null, new AtomicReference<>());
              } catch (Exception e) {
                throw new AssertionError(e);
              }
            });
    submitter.start();
    assertTrue(enteredExecute.await(5, TimeUnit.SECONDS));

    assertTimeoutPreemptively(Duration.ofMillis(500), () -> service.shutdownActiveExecutions());

    releaseExecute.countDown();
    submitter.join(5_000);
    assertFalse(submitter.isAlive());
  }

  @Test
  void idleNotificationWaitsForCanceledRunnerToActuallyExit() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch idle = new CountDownLatch(1);
    var quiescent = service.onIdle(idle::countDown);
    when(executorProvider.getScheduledExecutor()).thenReturn(scheduledExecutor);
    when(poolRegistry.pool(any())).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(jobExecutor);
    when(timeoutHandler.scheduleTimeoutMonitoring(
            any(Attempt.class),
            any(Future.class),
            eq(scheduledExecutor),
            any(Instant.class),
            any(AttemptWrites.class)))
        .thenReturn(
            new JobTimeoutHandler.TimeoutHandles(softTimeout, null, hardTimeout, null, () -> {}));
    AtomicReference<Thread> runner = new AtomicReference<>();
    doAnswer(
            invocation -> {
              Thread worker = new Thread(invocation.<Runnable>getArgument(0));
              runner.set(worker);
              worker.start();
              return null;
            })
        .when(jobExecutor)
        .execute(any(Runnable.class));
    try {
      ExecutionResult result =
          invokeExecute(
              () -> {
                entered.countDown();
                while (true) {
                  try {
                    release.await();
                    return null;
                  } catch (InterruptedException ignored) {
                  }
                }
              },
              new AtomicReference<>());
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      result.future().cancel(true);
      assertTrue(result.future().isDone());
      assertFalse(quiescent.getAsBoolean());
      assertFalse(idle.await(50, TimeUnit.MILLISECONDS));
      release.countDown();
      assertTrue(idle.await(5, TimeUnit.SECONDS));
      assertTrue(quiescent.getAsBoolean());
    } finally {
      release.countDown();
      if (runner.get() != null) runner.get().join(5_000);
    }
  }

  @SuppressWarnings("unchecked")
  private ExecutionResult invokeExecute(
      Callable<Void> callable, AtomicReference<JobTimeoutHandler.TimeoutHandles> handlesRef)
      throws Exception {
    Method method =
        DefaultJobExecutorService.class.getDeclaredMethod(
            "execute",
            UUID.class,
            Attempt.class,
            Instant.class,
            Callable.class,
            AtomicReference.class,
            ThreadPoolManager.class,
            Runnable.class);
    method.setAccessible(true);
    return (ExecutionResult)
        method.invoke(
            service,
            JOB_ID,
            new Attempt(JOB_ID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1"),
            FIXED_NOW,
            callable,
            handlesRef,
            poolRegistry.pool("platform"),
            (Runnable) () -> {});
  }
}
