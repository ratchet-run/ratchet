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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.spi.AfterCommitRegistrar.Result;
import run.ratchet.store.spi.ResourcePermitStore;

@ExtendWith(MockitoExtension.class)
class PermitReleasesTest {
  private static final String RESOURCE = "gpu";
  private static final UUID JOB_ID = UUID.randomUUID();
  private static final long CLAIM_SEQ = 7L;
  // The documented cadence: the first retry after 5 seconds, then doubling up to 1 minute, with no
  // limit on the number of retries.
  private static final long FIRST_DELAY_MS = 5_000L;
  private static final long MAX_DELAY_MS = 60_000L;

  @Mock private ResourcePermitService permits;
  @Mock private ScheduledExecutorService scheduler;

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  // A monotonic clock in nanoseconds; any start value works.
  private final AtomicLong clock = new AtomicLong(42_000_000_000L);

  private PermitReleases releases() {
    return new PermitReleases(2, permits, () -> scheduler, null, clock::get);
  }

  @Test
  void blockedPermitRetryDoesNotStallAnotherResource() throws Exception {
    ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(2);
    CountDownLatch aEntered = new CountDownLatch(1);
    CountDownLatch releaseA = new CountDownLatch(1);
    CountDownLatch aDone = new CountDownLatch(1);
    CountDownLatch bDone = new CountDownLatch(1);
    AtomicInteger aCalls = new AtomicInteger();
    AtomicInteger bCalls = new AtomicInteger();
    AtomicLong now = new AtomicLong();
    // Advance the injected clock when the scheduler is resolved, so the five-second retries
    // are due immediately on the real pool without sleeping through their backoff.
    Supplier<ScheduledExecutorService> executor =
        () -> {
          now.addAndGet(PermitReleases.FIRST_RETRY_DELAY.toNanos());
          return pool;
        };
    PermitReleases releases = new PermitReleases(2, permits, executor, null, now::get);
    doAnswer(
            invocation -> {
              if (aCalls.incrementAndGet() == 1)
                throw new RatchetTransientStoreException("a unavailable");
              aEntered.countDown();
              assertTrue(releaseA.await(5, TimeUnit.SECONDS));
              aDone.countDown();
              return null;
            })
        .when(permits)
        .release("a", JOB_ID, CLAIM_SEQ);
    doAnswer(
            invocation -> {
              if (bCalls.incrementAndGet() == 1)
                throw new RatchetTransientStoreException("b unavailable");
              bDone.countDown();
              return null;
            })
        .when(permits)
        .release("b", JOB_ID, CLAIM_SEQ);
    try {
      assertFalse(releases.release("a", JOB_ID, CLAIM_SEQ));
      assertTrue(aEntered.await(5, TimeUnit.SECONDS));
      assertFalse(releases.release("b", JOB_ID, CLAIM_SEQ));
      assertTrue(bDone.await(2, TimeUnit.SECONDS));
      assertEquals(1, releaseA.getCount());
      verify(permits, times(2)).release("b", JOB_ID, CLAIM_SEQ);
      releaseA.countDown();
      assertTrue(aDone.await(5, TimeUnit.SECONDS));
      verify(permits, times(2)).release("a", JOB_ID, CLAIM_SEQ);
    } finally {
      releaseA.countDown();
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void duplicateDuringInlineTryReturnsFalse() throws Exception {
    PermitReleases releases = releases();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch finish = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              entered.countDown();
              assertTrue(finish.await(5, TimeUnit.SECONDS));
              return null;
            })
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    FutureTask<Boolean> first =
        new FutureTask<>(() -> releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
    new Thread(first).start();
    try {
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertFalse(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
      verify(permits, times(1)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
      verifyNoInteractions(scheduler);
    } finally {
      finish.countDown();
    }
    assertTrue(first.get(5, TimeUnit.SECONDS));
    assertTrue(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
    verify(permits, times(2)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
  }

  @Test
  void duplicatePendingPermitKeepsFirstTryAndAcceptsAgainAfterLanding() {
    PermitReleases releases = releases();
    Thread.currentThread().interrupt();
    try {
      assertFalse(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
      assertFalse(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
    } finally {
      Thread.interrupted();
    }
    verifyNoInteractions(permits);
    scheduled(1, 0).run();
    assertTrue(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
    verify(permits, times(2)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    verify(scheduler, times(1)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void refusedPermitRetryResubmitsFromTimer() {
    ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
    doThrow(new RejectedExecutionException("busy"))
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    PermitReleases releases =
        new PermitReleases(2, permits, () -> scheduler, () -> timer, clock::get);
    Thread.currentThread().interrupt();
    assertFalse(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ));
    Thread.interrupted();
    verifyNoInteractions(permits);
    ArgumentCaptor<Runnable> resubmit = ArgumentCaptor.forClass(Runnable.class);
    verify(timer)
        .schedule(
            resubmit.capture(),
            eq(TimeUnit.MILLISECONDS.toNanos(FIRST_DELAY_MS)),
            eq(TimeUnit.NANOSECONDS));
    doAnswer(invocation -> null)
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    resubmit.getValue().run();
    verifyNoInteractions(permits);
    ArgumentCaptor<Runnable> write = ArgumentCaptor.forClass(Runnable.class);
    verify(scheduler, times(2)).schedule(write.capture(), eq(0L), eq(TimeUnit.NANOSECONDS));
    write.getValue().run();
    verify(permits).release(RESOURCE, JOB_ID, CLAIM_SEQ);
  }

  @Test
  void release_onFreeThread_releasesAtOnce() {
    // A free worker releases its claim's permit inline and schedules nothing.
    assertTrue(releases().release(RESOURCE, JOB_ID, CLAIM_SEQ));
    verify(permits).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    verifyNoInteractions(scheduler);
  }

  @Test
  void customServiceWithoutExactReleaseKeepsClosedAdmissionFallback() {
    var custom = mock(ResourcePermitService.class, CALLS_REAL_METHODS);
    var releases = new PermitReleases(2, custom, () -> scheduler, null, clock::get);
    var attempt =
        new Attempt(JOB_ID, Instant.EPOCH.plusSeconds(10), 10, Instant.EPOCH, 0, CLAIM_SEQ, "node");
    var gate = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(gate);
    attempt.enableClaimAudit();
    gate.close();

    assertFalse(releases.release(RESOURCE, JOB_ID, CLAIM_SEQ, attempt));

    verify(custom).releaseWithoutWake(RESOURCE, JOB_ID, CLAIM_SEQ);
    verify(custom, never()).release(anyString(), any(), anyLong());
    verifyNoInteractions(scheduler);
  }

  @Test
  void release_onInterruptedThread_handsOffAtOnceAndKeepsTheInterrupt() {
    // A JDBC call on an interrupted thread can break the pooled connection, so the worker does not
    // call the store. The release goes to the scheduler with no delay and the interrupt stays set.
    Thread.currentThread().interrupt();
    assertFalse(releases().release(RESOURCE, JOB_ID, CLAIM_SEQ));
    verifyNoInteractions(permits);
    assertTrue(Thread.currentThread().isInterrupted());

    Runnable task = scheduled(1, 0L);
    Thread.interrupted();
    task.run();
    verify(permits).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    verifyNoMoreInteractions(scheduler);
  }

  @Test
  void release_failure_retriesTheSameClaimAfterTheDelay() {
    // A failed release is retried on the scheduler for the same resource, job and claim, so a retry
    // can never remove a permit that a newer attempt of the job took.
    doThrow(new RatchetTransientStoreException("lock wait timeout"))
        .doNothing()
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);

    assertFalse(assertDoesNotThrow(() -> releases().release(RESOURCE, JOB_ID, CLAIM_SEQ)));
    scheduled(1, FIRST_DELAY_MS).run();

    verify(permits, times(2)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    verifyNoMoreInteractions(permits);
    verifyNoMoreInteractions(scheduler);
  }

  @Test
  void retry_keepsRetryingUntilTheReleaseLands() {
    // Each failed retry schedules the next one; the first success ends the retries.
    doThrow(new RatchetTransientStoreException("first"))
        .doThrow(new IllegalStateException("second"))
        .doNothing()
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);

    recordSchedules();

    releases().release(RESOURCE, JOB_ID, CLAIM_SEQ);
    runNext();
    runNext();

    verify(permits, times(3)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    assertEquals(List.of(FIRST_DELAY_MS, 2 * FIRST_DELAY_MS), delays);
    assertTrue(pending.isEmpty());
  }

  @Test
  void retry_backsOffFromFiveSecondsToOneMinute() {
    // Each failed retry doubles the wait, up to one minute.
    doThrow(new RatchetTransientStoreException("store unavailable"))
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    recordSchedules();

    releases().release(RESOURCE, JOB_ID, CLAIM_SEQ);
    for (int i = 0; i < 6; i++) {
      runNext();
    }

    assertEquals(
        List.of(5_000L, 10_000L, 20_000L, 40_000L, MAX_DELAY_MS, MAX_DELAY_MS, MAX_DELAY_MS),
        delays);
  }

  @Test
  void retry_neverGivesUpWhileTheReleaseFails() {
    // A permit has no expiry, so a release that keeps failing is retried until it lands or the
    // node stops, long past the business-key hold's limit of 60 retries.
    doThrow(new RatchetTransientStoreException("store unavailable"))
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    recordSchedules();

    releases().release(RESOURCE, JOB_ID, CLAIM_SEQ);
    int retries = 500;
    for (int i = 0; i < retries; i++) {
      runNext();
    }

    verify(permits, times(1 + retries)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    assertEquals(1, pending.size(), "the next retry must still be scheduled");
    assertEquals(MAX_DELAY_MS, delays.get(delays.size() - 1));
  }

  @Test
  void retry_afterAFailedHandoff_waitsTheFirstDelay() {
    // The handoff from an interrupted worker runs at once. When that try fails, the next one waits
    // the first delay rather than running again at once.
    doThrow(new RatchetTransientStoreException("first"))
        .doThrow(new RatchetTransientStoreException("second"))
        .doNothing()
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    recordSchedules();
    Thread.currentThread().interrupt();

    releases().release(RESOURCE, JOB_ID, CLAIM_SEQ);
    Thread.interrupted();
    runNext();
    runNext();
    runNext();

    verify(permits, times(3)).release(RESOURCE, JOB_ID, CLAIM_SEQ);
    assertEquals(List.of(0L, FIRST_DELAY_MS, 2 * FIRST_DELAY_MS), delays);
    assertTrue(pending.isEmpty());
  }

  @Test
  void failedHandoff_warnsOnceAndReportsTheSuccess() {
    // A release handed off by an interrupted worker has not warned yet, so its first failure on
    // the scheduler warns, and the release that lands after it is reported.
    String resource = "handoff-" + UUID.randomUUID();
    doThrow(new RatchetTransientStoreException("store unavailable"))
        .doNothing()
        .when(permits)
        .release(resource, JOB_ID, CLAIM_SEQ);
    recordSchedules();

    try (LogCapture logs = LogCapture.start(ReleaseRetries.class)) {
      Thread.currentThread().interrupt();
      releases().release(resource, JOB_ID, CLAIM_SEQ);
      Thread.interrupted();
      runNext();
      runNext();

      List<LogRecord> records = logs.recordsMentioning(resource);
      assertEquals(1, count(records, Level.WARNING));
      assertEquals(1, count(records, Level.INFO));
    }
    assertTrue(pending.isEmpty());
  }

  @Test
  void hungStoreCall_countsTowardTheWarningInterval() {
    // The warning interval is measured on a monotonic clock, not by adding up the retry delays. A
    // retry whose store call hangs for longer than the interval and then fails warns again, and
    // the next quick failure does not.
    String resource = "hang-" + UUID.randomUUID();
    AtomicInteger calls = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (calls.incrementAndGet() == 2) {
                clock.addAndGet(ReleaseRetries.WARN_INTERVAL.plusMinutes(1).toNanos());
              }
              throw new RatchetTransientStoreException("lock wait timeout");
            })
        .when(permits)
        .release(resource, JOB_ID, CLAIM_SEQ);
    recordSchedules();

    try (LogCapture logs = LogCapture.start(ReleaseRetries.class)) {
      releases().release(resource, JOB_ID, CLAIM_SEQ);
      runNext();
      runNext();

      assertEquals(
          2,
          count(logs.recordsMentioning(resource), Level.WARNING),
          "the first failure and the retry that hung past the interval");
    }
  }

  @Test
  void lateRetry_countsTheTimeItWaitedForTheScheduler() {
    // A busy scheduler can run a retry long after its delay. That time counts toward the interval.
    String resource = "late-" + UUID.randomUUID();
    doThrow(new RatchetTransientStoreException("store unavailable"))
        .when(permits)
        .release(resource, JOB_ID, CLAIM_SEQ);
    recordSchedules();

    try (LogCapture logs = LogCapture.start(ReleaseRetries.class)) {
      releases().release(resource, JOB_ID, CLAIM_SEQ);
      clock.addAndGet(ReleaseRetries.WARN_INTERVAL.toNanos());
      runNext();

      assertEquals(
          2,
          count(logs.recordsMentioning(resource), Level.WARNING),
          "the first failure and the retry that ran after the interval");
    }
  }

  @Test
  void longOutage_warnsAtTheFirstFailureThenSparselyAndReportsTheSuccess() {
    // Over a long outage the release warns once at the first failure, then once per warning
    // interval of waiting, and reports at INFO when it finally lands. The tries in between log at
    // DEBUG only.
    String resource = "outage-" + UUID.randomUUID();
    AtomicBoolean storeBack = new AtomicBoolean();
    doAnswer(
            invocation -> {
              if (!storeBack.get()) throw new RatchetTransientStoreException("store unavailable");
              return null;
            })
        .when(permits)
        .release(resource, JOB_ID, CLAIM_SEQ);
    recordSchedules();
    long outageMillis =
        2 * ReleaseRetries.WARN_INTERVAL.toMillis() + Duration.ofMinutes(5).toMillis();

    try (LogCapture logs = LogCapture.start(ReleaseRetries.class)) {
      releases().release(resource, JOB_ID, CLAIM_SEQ);
      long waited = 0;
      while (!storeBack.get()) {
        assertNotNull(pending.peek(), "the retries stopped before the store came back");
        waited += pending.peek().delayMillis();
        storeBack.set(waited >= outageMillis);
        runNext();
      }

      List<LogRecord> records = logs.recordsMentioning(resource);
      assertEquals(3, count(records, Level.WARNING), "first failure plus one per interval");
      assertEquals(1, count(records, Level.INFO), "the release that lands");
      assertEquals(0, count(records, Level.SEVERE));
    }
    assertTrue(pending.isEmpty());
  }

  @Test
  void release_schedulerRejectsHandoff_doesNotThrowOrCallTheStore() {
    // A stopped scheduler rejects the handoff. The worker returns normally, keeps its interrupt
    // and still does not call the store.
    doThrow(new RejectedExecutionException("scheduler stopped"))
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    Thread.currentThread().interrupt();

    assertDoesNotThrow(() -> releases().release(RESOURCE, JOB_ID, CLAIM_SEQ));

    assertTrue(Thread.currentThread().isInterrupted());
    scheduled(1, 0L);
    verify(permits, never()).release(anyString(), any(UUID.class), anyLong());
  }

  @Test
  void release_schedulerRejectsRetry_doesNotThrow() {
    // A failed release whose retry the scheduler rejects returns normally.
    doThrow(new RatchetTransientStoreException("store unavailable"))
        .when(permits)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    doThrow(new RejectedExecutionException("scheduler stopped"))
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));

    assertDoesNotThrow(() -> releases().release(RESOURCE, JOB_ID, CLAIM_SEQ));

    scheduled(1, FIRST_DELAY_MS);
    verify(permits).release(RESOURCE, JOB_ID, CLAIM_SEQ);
  }

  @Test
  void retry_thatLands_wakesTheResourceWaiters() {
    // The retry goes through the permit service, so a release that lands on retry also wakes the
    // jobs waiting for the resource.
    ResourcePermitStore store = mock(ResourcePermitStore.class);
    JobWakeupService wakeup = mock(JobWakeupService.class);
    DefaultResourcePermitService service =
        new DefaultResourcePermitService(store, wakeup, action -> Result.NO_ACTIVE_TRANSACTION);
    doThrow(new RatchetTransientStoreException("lock wait timeout"))
        .doNothing()
        .when(store)
        .releasePermit(RESOURCE, JOB_ID, CLAIM_SEQ);
    when(store.wakeWaiters(RESOURCE)).thenReturn(List.of());

    new PermitReleases(2, service, () -> scheduler, null, clock::get)
        .release(RESOURCE, JOB_ID, CLAIM_SEQ);
    verify(store, never()).wakeWaiters(anyString());
    scheduled(1, FIRST_DELAY_MS).run();

    InOrder order = inOrder(store);
    order.verify(store, times(2)).releasePermit(RESOURCE, JOB_ID, CLAIM_SEQ);
    order.verify(store).wakeWaiters(RESOURCE);
  }

  private record Scheduled(Runnable task, long delayMillis) {}

  private final Deque<Scheduled> pending = new ArrayDeque<>();
  private final List<Long> delays = new ArrayList<>();

  /** Records every scheduled try in order, so a test can run them one by one. */
  private void recordSchedules() {
    doAnswer(
            invocation -> {
              long delayMillis = TimeUnit.NANOSECONDS.toMillis(invocation.getArgument(1));
              pending.add(new Scheduled(invocation.getArgument(0), delayMillis));
              delays.add(delayMillis);
              return null;
            })
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));
  }

  /** Runs the next scheduled try on time: the clock moves by its delay first. */
  private void runNext() {
    Scheduled next = pending.poll();
    assertNotNull(next, "no retry is scheduled");
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(next.delayMillis()));
    next.task().run();
  }

  private static long count(List<LogRecord> records, Level level) {
    return records.stream()
        .filter(record -> record.getLevel().intValue() == level.intValue())
        .count();
  }

  private static final class LogCapture implements AutoCloseable {
    private final Logger logger;
    private final Handler handler;
    private final Level originalLevel;
    private final boolean originalUseParentHandlers;
    private final List<LogRecord> records = new ArrayList<>();

    private LogCapture(Class<?> type) {
      logger = Logger.getLogger(type.getName());
      originalLevel = logger.getLevel();
      originalUseParentHandlers = logger.getUseParentHandlers();
      handler =
          new Handler() {
            @Override
            public void publish(LogRecord record) {
              records.add(record);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
          };
      logger.setLevel(Level.ALL);
      logger.setUseParentHandlers(false);
      logger.addHandler(handler);
    }

    static LogCapture start(Class<?> type) {
      return new LogCapture(type);
    }

    /** Records whose message or parameters name the given text; other tests log here too. */
    List<LogRecord> recordsMentioning(String text) {
      return records.stream()
          .filter(
              record ->
                  String.valueOf(record.getMessage()).contains(text)
                      || Arrays.toString(record.getParameters()).contains(text))
          .toList();
    }

    @Override
    public void close() {
      logger.removeHandler(handler);
      logger.setLevel(originalLevel);
      logger.setUseParentHandlers(originalUseParentHandlers);
    }
  }

  private Runnable scheduled(int count, long delayMillis) {
    ArgumentCaptor<Runnable> task = ArgumentCaptor.forClass(Runnable.class);
    verify(scheduler, times(count))
        .schedule(
            task.capture(),
            eq(TimeUnit.MILLISECONDS.toNanos(delayMillis)),
            eq(TimeUnit.NANOSECONDS));
    return () -> {
      clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(delayMillis));
      task.getAllValues().get(count - 1).run();
    };
  }
}
