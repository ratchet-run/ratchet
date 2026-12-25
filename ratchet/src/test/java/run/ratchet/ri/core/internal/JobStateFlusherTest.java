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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.AfterCommitRegistrar.Result;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;

class JobStateFlusherTest {
  private final AtomicLong now = new AtomicLong();
  private final JobStateFlusher flusher =
      new JobStateFlusher(RatchetOptions.builder().build(), now::get);
  private final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
  private final ScheduledFuture<?> handle = mock(ScheduledFuture.class);
  private final List<Runnable> scheduled = new ArrayList<>();

  @BeforeEach
  void setup() {
    doAnswer(
            call -> {
              scheduled.add(call.getArgument(0));
              return handle;
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void idleNodeNeverSchedulesAndBurstSchedulesExactlyOneOneShot() {
    flusher.start(executor, () -> Runnable::run);
    verifyNoInteractions(executor);
    WriterFixture fixture = writer();
    flusher.markDirty(fixture.writer());
    flusher.markDirty(fixture.writer());
    flusher.markDirty(fixture.writer());
    verify(executor).schedule(any(Runnable.class), eq(1_000_000_000L), eq(TimeUnit.NANOSECONDS));
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verifyWritten(fixture);
    assertFalse(fixture.writer().hasUnflushed());
    assertEquals(1, scheduled.size());
  }

  @Test
  void beforeStartAndAfterStopOnlyRecordAndShutdownCanStillDrain() {
    WriterFixture fixture = writer();
    verifyNoInteractions(executor);
    flusher.start(executor, () -> Runnable::run);
    flusher.stop();
    verify(handle).cancel(false);
    WriterFixture late = writer();
    assertEquals(1, scheduled.size());
    flusher.flushAll();
    verifyWritten(fixture);
    verifyWritten(late);
  }

  @Test
  void writerCloseUsesLocalAccountingAfterFlusherProxyIsRevoked() {
    var proxy = mock(JobStateFlusher.class);
    var removals = new AtomicInteger();
    when(proxy.checkpointFlushIntervalMs()).thenReturn(flusher.checkpointFlushIntervalMs());
    when(proxy.progressFlushIntervalMs()).thenReturn(flusher.progressFlushIntervalMs());
    when(proxy.removalFor(any(FlushableState.class)))
        .thenAnswer(
            call -> {
              Runnable removal = flusher.removalFor(call.getArgument(0));
              return (Runnable)
                  () -> {
                    removals.incrementAndGet();
                    removal.run();
                  };
            });
    doAnswer(
            call -> {
              flusher.markDirty(call.getArgument(0));
              return null;
            })
        .when(proxy)
        .markDirty(any(FlushableState.class));

    WriterFixture checkpoint = writer(proxy);
    UUID id = UUID.randomUUID();
    JobStateStore progressStore = mock(JobStateStore.class);
    var progress =
        new JobProgressWriter(
            id,
            new Attempt(id, Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 7L, "node"),
            progressStore,
            new JsonbTestPayloadSerializer(),
            proxy,
            Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
    progress.report(1, 2);
    assertTrue(checkpoint.writer().hasUnflushed());
    assertTrue(progress.hasUnflushed());

    doThrow(new IllegalStateException("flusher context inactive"))
        .when(proxy)
        .remove(any(FlushableState.class));
    checkpoint.writer().close();
    progress.close();
    checkpoint.writer().close();
    progress.close();

    assertEquals(2, removals.get());
    verify(proxy, never()).remove(any(FlushableState.class));
    flusher.flushAll();
    verify(checkpoint.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verifyNoInteractions(progressStore);
  }

  @Test
  void markDuringFlushIsNotLostAndSchedulesExactlyOneMoreRun() {
    WriterFixture fixture = writer();
    when(fixture.store().initState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              flusher.markDirty(fixture.writer());
              return StateWriteResult.UPDATED;
            });
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(2, scheduled.size());
    verifyWritten(fixture);
    now.set(2_000_000_000L);
    scheduled.get(1).run();
    assertEquals(2, scheduled.size());
    verifyWritten(fixture);
  }

  @Test
  void throwingWriterIsReaddedWithoutStoppingOthers() {
    WriterFixture bad = writer();
    WriterFixture good = writer();
    when(bad.store().initState(eq(bad.writer().jobId()), anyString(), anyString(), eq(7L)))
        .thenThrow(new IllegalStateException("store down"));
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verifyWritten(good);
    verifyWritten(bad);
    assertTrue(bad.writer().hasUnflushed());
    assertEquals(2, scheduled.size());
    flusher.remove(bad.writer());
    now.set(2_000_000_000L);
    scheduled.get(1).run();
    assertEquals(2, scheduled.size());
  }

  @Test
  void batchIsBoundedAndFlushAllDrainsRemainder() {
    List<WriterFixture> writers = new ArrayList<>();
    for (int i = 0; i < 105; i++) writers.add(writer());
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    long count = writers.stream().filter(w -> !w.writer().hasUnflushed()).count();
    assertTrue(count <= 100);
    assertTrue(count > 0);
    assertEquals(2, scheduled.size());
    flusher.flushAll();
    for (WriterFixture fixture : writers) {
      verifyWritten(fixture);
      assertFalse(fixture.writer().hasUnflushed());
    }
  }

  @Test
  void untouchedDueWritersFlushBeforeFailedBatchIsRetried() {
    List<WriterFixture> writers = new ArrayList<>();
    List<WriterFixture> failing = new ArrayList<>();
    List<WriterFixture> attempts = new ArrayList<>();
    for (int i = 0; i < 105; i++) {
      WriterFixture fixture = writer();
      writers.add(fixture);
      when(fixture
              .store()
              .initState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(7L)))
          .thenAnswer(
              call -> {
                attempts.add(fixture);
                // Whichever writers the first bounded drain picks keep failing on every attempt.
                if (failing.size() < 100) failing.add(fixture);
                if (failing.contains(fixture)) throw new IllegalStateException("store down");
                return StateWriteResult.UPDATED;
              });
    }
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(100, attempts.size());
    assertEquals(100, failing.size());
    assertTrue(writers.stream().allMatch(w -> w.writer().hasUnflushed()));
    assertEquals(2, scheduled.size());
    verify(executor).schedule(any(Runnable.class), eq(0L), eq(TimeUnit.NANOSECONDS));

    scheduled.get(1).run();

    assertEquals(105, attempts.size());
    assertEquals(105, attempts.stream().distinct().count());
    for (WriterFixture fixture : writers) {
      verifyWritten(fixture);
      assertEquals(failing.contains(fixture), fixture.writer().hasUnflushed());
    }
    assertEquals(3, scheduled.size());
    verify(executor, times(2))
        .schedule(any(Runnable.class), eq(1_000_000_000L), eq(TimeUnit.NANOSECONDS));

    now.set(2_000_000_000L);
    scheduled.get(2).run();
    assertEquals(205, attempts.size());
    assertTrue(attempts.subList(105, 205).stream().allMatch(failing::contains));
    assertTrue(failing.stream().allMatch(w -> w.writer().hasUnflushed()));
  }

  @Test
  void untouchedDueWritersFlushAfterTimeBudgetBeforeSlowFailuresAreRetried() {
    List<WriterFixture> writers = new ArrayList<>();
    List<WriterFixture> slow = new ArrayList<>();
    List<WriterFixture> attempts = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      WriterFixture fixture = writer();
      writers.add(fixture);
      when(fixture
              .store()
              .initState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(7L)))
          .thenAnswer(
              call -> {
                attempts.add(fixture);
                if (slow.size() < 2) slow.add(fixture);
                if (slow.contains(fixture)) {
                  now.addAndGet(100_000_000L);
                  throw new IllegalStateException("slow store down");
                }
                return StateWriteResult.UPDATED;
              });
    }
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(2, attempts.size());
    assertEquals(1_200_000_000L, now.get());
    assertTrue(writers.stream().allMatch(w -> w.writer().hasUnflushed()));
    assertEquals(2, scheduled.size());
    verify(executor).schedule(any(Runnable.class), eq(0L), eq(TimeUnit.NANOSECONDS));

    scheduled.get(1).run();

    assertEquals(5, attempts.size());
    assertEquals(5, attempts.stream().distinct().count());
    for (WriterFixture fixture : writers) {
      verifyWritten(fixture);
      assertEquals(slow.contains(fixture), fixture.writer().hasUnflushed());
    }
    assertEquals(3, scheduled.size());
    verify(executor).schedule(any(Runnable.class), eq(900_000_000L), eq(TimeUnit.NANOSECONDS));
  }

  @Test
  void removeDeregistersWriter() {
    WriterFixture fixture = writer();
    flusher.remove(fixture.writer());
    flusher.start(executor, () -> Runnable::run);
    flusher.flushAll();
    verify(fixture.store(), never()).getState(any(), anyString());
    verify(fixture.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verifyNoInteractions(executor);
  }

  @Test
  void pendingAfterSuccessfulFlushIsReenqueued() {
    WriterFixture fixture = writer();
    when(fixture.store().initState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              fixture.writer().write("newer");
              fixture.commits().get(1).run();
              return StateWriteResult.UPDATED;
            });
    when(fixture
            .store()
            .updateState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(0), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(2, scheduled.size());
    assertTrue(fixture.writer().hasUnflushed());
    now.set(2_000_000_000L);
    scheduled.get(1).run();
    verifyWritten(fixture);
    verify(fixture.store())
        .updateState(
            eq(fixture.writer().jobId()),
            eq(JobCheckpointWriter.NAMESPACE),
            anyString(),
            eq(0),
            eq(7L));
    assertFalse(fixture.writer().hasUnflushed());
    assertEquals(Optional.of("newer"), fixture.writer().read());
    assertEquals(2, scheduled.size());
  }

  @Test
  void shutdownWaitsForScheduledDrainAndThenDrainsNewWriters() throws Exception {
    WriterFixture first = writer();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch shutdownStarted = new CountDownLatch(1);
    when(first.store().initState(eq(first.writer().jobId()), anyString(), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              entered.countDown();
              assertTrue(release.await(5, TimeUnit.SECONDS));
              return StateWriteResult.UPDATED;
            });
    flusher.start(executor, () -> Runnable::run);
    var threads = Executors.newFixedThreadPool(2);
    try {
      now.set(1_000_000_000L);
      var scheduledDrain = threads.submit(scheduled.get(0));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      WriterFixture second = writer();
      var shutdown =
          threads.submit(
              () -> {
                shutdownStarted.countDown();
                flusher.flushAll();
              });
      assertTrue(shutdownStarted.await(5, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> shutdown.get(200, TimeUnit.MILLISECONDS));
      release.countDown();
      scheduledDrain.get(5, TimeUnit.SECONDS);
      shutdown.get(5, TimeUnit.SECONDS);
      verifyWritten(first);
      verifyWritten(second);
      assertFalse(second.writer().hasUnflushed());
    } finally {
      release.countDown();
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void intervalsRescheduleEarlierAndShutdownSkipsProgress() {
    FlushableState progress = mock(FlushableState.class);
    FlushableState checkpoint = mock(FlushableState.class);
    when(progress.flushIntervalMs()).thenReturn(10000L);
    when(checkpoint.flushIntervalMs()).thenReturn(1000L);
    when(checkpoint.flushOnShutdown()).thenReturn(true);
    flusher.start(executor, () -> Runnable::run);
    flusher.markDirty(progress);
    flusher.markDirty(checkpoint);
    verify(handle).cancel(false);
    verify(executor).schedule(any(Runnable.class), eq(10_000_000_000L), eq(TimeUnit.NANOSECONDS));
    verify(executor).schedule(any(Runnable.class), eq(1_000_000_000L), eq(TimeUnit.NANOSECONDS));
    flusher.flushAll();
    verify(checkpoint).flushForShutdown();
    verify(progress, never()).flushForShutdown();
    verify(progress, never()).flush();
  }

  @Test
  void drainsOnlyDueWritersWithDifferentIntervals() {
    FlushableState checkpoint = mock(FlushableState.class);
    FlushableState progress = mock(FlushableState.class);
    when(checkpoint.flushIntervalMs()).thenReturn(1000L);
    when(progress.flushIntervalMs()).thenReturn(10000L);
    flusher.markDirty(checkpoint);
    flusher.markDirty(progress);
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verify(checkpoint).flush();
    verify(progress, never()).flush();
    verify(executor).schedule(any(Runnable.class), eq(9_000_000_000L), eq(TimeUnit.NANOSECONDS));
    now.set(10_000_000_000L);
    scheduled.get(1).run();
    verify(progress).flush();
  }

  @Test
  void redirtiedWriterWaitsOneIntervalAfterFlushFinishes() {
    FlushableState writer = mock(FlushableState.class);
    when(writer.flushIntervalMs()).thenReturn(1000L);
    when(writer.hasUnflushed()).thenReturn(true, false);
    doAnswer(
            call -> {
              now.set(1_500_000_000L);
              flusher.markDirty(writer);
              now.set(1_700_000_000L);
              return null;
            })
        .when(writer)
        .flush();
    flusher.markDirty(writer);
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verify(executor, times(2))
        .schedule(any(Runnable.class), eq(1_000_000_000L), eq(TimeUnit.NANOSECONDS));
    now.set(2_600_000_000L);
    flusher.flushDirty();
    verify(writer).flush();
    doNothing().when(writer).flush();
    now.set(2_700_000_000L);
    scheduled.get(1).run();
    verify(writer, times(2)).flush();
    assertEquals(2, scheduled.size());
  }

  @Test
  void rejectedScheduleIsRetriedByTheNextMarkOfAQueuedWriter() {
    FlushableState writer = mock(FlushableState.class);
    when(writer.flushIntervalMs()).thenReturn(1000L);
    doThrow(new RejectedExecutionException("busy"))
        .doAnswer(
            call -> {
              scheduled.add(call.getArgument(0));
              return handle;
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    flusher.markDirty(writer);
    assertTrue(scheduled.isEmpty());
    flusher.markDirty(writer);
    assertEquals(1, scheduled.size());
    flusher.markDirty(writer);
    verify(executor, times(2)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verify(writer).flush();
  }

  @Test
  void dirtyProgressWriterRetriesARejectedScheduleOnTheNextReport() {
    UUID id = UUID.randomUUID();
    Instant start = Instant.parse("2026-11-06T12:00:00Z");
    JobStateStore store = mock(JobStateStore.class);
    JobProgressWriter progress =
        new JobProgressWriter(
            id,
            new Attempt(id, start.plusSeconds(30), 30, start, 0, 7L, "node"),
            store,
            new JsonbTestPayloadSerializer(),
            flusher,
            Clock.fixed(start, ZoneOffset.UTC));
    doThrow(new RejectedExecutionException("busy"))
        .doAnswer(
            call -> {
              scheduled.add(call.getArgument(0));
              return handle;
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    progress.report(1, 10);
    assertTrue(scheduled.isEmpty());
    assertTrue(flusher.scheduleFailed());
    progress.report(2, 10);
    assertEquals(1, scheduled.size());
    assertFalse(flusher.scheduleFailed());
    progress.report(3, 10);
    verify(executor, times(2)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    now.set(TimeUnit.MILLISECONDS.toNanos(flusher.progressFlushIntervalMs()) + 1);
    scheduled.get(0).run();
    verifyProgressWritten(store, id, 3, 10);
  }

  @Test
  void rejectedProgressScheduleIsRetriedWithoutAnotherReport() {
    UUID id = UUID.randomUUID();
    Instant start = Instant.parse("2026-11-06T12:00:00Z");
    JobStateStore store = mock(JobStateStore.class);
    JobProgressWriter progress =
        new JobProgressWriter(
            id,
            new Attempt(id, start.plusSeconds(30), 30, start, 0, 7L, "node"),
            store,
            new JsonbTestPayloadSerializer(),
            flusher,
            Clock.fixed(start, ZoneOffset.UTC));
    doThrow(new RejectedExecutionException("busy"))
        .doAnswer(
            call -> {
              scheduled.add(call.getArgument(0));
              return handle;
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    progress.report(1, 10);
    assertTrue(flusher.scheduleFailed());
    assertTrue(scheduled.isEmpty());

    flusher.retryRejectedSchedule();

    assertEquals(1, scheduled.size());
    assertFalse(flusher.scheduleFailed());
    verify(executor, times(2)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    now.set(TimeUnit.MILLISECONDS.toNanos(flusher.progressFlushIntervalMs()) + 1);
    scheduled.get(0).run();
    verifyProgressWritten(store, id, 1, 10);
    assertFalse(flusher.scheduleFailed());
  }

  @Test
  void retryRejectedScheduleDoesNothingOnAnIdleHealthyFlusher() {
    flusher.start(executor, () -> Runnable::run);

    flusher.retryRejectedSchedule();

    verifyNoInteractions(executor);
    assertFalse(flusher.scheduleFailed());
  }

  @Test
  void retryRejectedScheduleClearsFailureWhenWriterWasRemoved() {
    FlushableState writer = mock(FlushableState.class);
    when(writer.flushIntervalMs()).thenReturn(1000L);
    doThrow(new RejectedExecutionException("busy"))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    flusher.markDirty(writer);
    assertTrue(flusher.scheduleFailed());

    flusher.remove(writer);
    flusher.retryRejectedSchedule();

    assertFalse(flusher.scheduleFailed());
    verify(executor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void stopClearsRejectedScheduleFailure() {
    FlushableState writer = mock(FlushableState.class);
    when(writer.flushIntervalMs()).thenReturn(1000L);
    doThrow(new RejectedExecutionException("busy"))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    flusher.markDirty(writer);
    assertTrue(flusher.scheduleFailed());

    flusher.stop();

    assertFalse(flusher.scheduleFailed());
  }

  @Test
  void backlogContinuesWithoutIntervalDelay() {
    for (int i = 0; i < 250; i++) {
      FlushableState writer = mock(FlushableState.class);
      when(writer.flushIntervalMs()).thenReturn(1000L);
      flusher.markDirty(writer);
    }
    flusher.start(executor, () -> Runnable::run);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(2, scheduled.size());
    scheduled.get(1).run();
    assertEquals(3, scheduled.size());
    scheduled.get(2).run();
    assertEquals(3, scheduled.size());
    verify(executor, times(2)).schedule(any(Runnable.class), eq(0L), eq(TimeUnit.NANOSECONDS));
  }

  @Test
  void timerSubmitsDrainAndDoesNotStartAnotherWhileOwned() throws Exception {
    List<Runnable> writes = new ArrayList<>();
    WriterFixture fixture = writer();
    flusher.start(executor, () -> writes::add);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verify(fixture.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    flusher.markDirty(fixture.writer());
    flusher.retryRejectedSchedule();
    assertEquals(1, scheduled.size());
    assertEquals(1, writes.size());
    Thread timer = Thread.currentThread();
    when(fixture.store().initState(eq(fixture.writer().jobId()), anyString(), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              assertFalse(Thread.currentThread() == timer);
              flusher.markDirty(fixture.writer());
              assertEquals(1, scheduled.size());
              return StateWriteResult.UPDATED;
            });
    var worker = Executors.newSingleThreadExecutor();
    try {
      worker.submit(writes.remove(0)).get(5, TimeUnit.SECONDS);
      verifyWritten(fixture);
      assertEquals(2, scheduled.size());
    } finally {
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void refusedWriteStaysDirtyWithoutSpinningAndRetryTickDrainsIt() {
    WriterFixture fixture = writer();
    Executor refusing =
        task -> {
          throw new RejectedExecutionException("busy");
        };
    List<Runnable> writes = new ArrayList<>();
    var destination = new AtomicReference<Executor>(refusing);
    flusher.start(executor, destination::get);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertTrue(flusher.scheduleFailed());
    assertTrue(fixture.writer().hasUnflushed());
    assertEquals(1, scheduled.size());
    verify(fixture.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    destination.set(writes::add);
    flusher.retryRejectedSchedule();
    assertEquals(2, scheduled.size());
    scheduled.get(1).run();
    assertEquals(1, writes.size());
    writes.remove(0).run();
    verifyWritten(fixture);
    assertFalse(flusher.scheduleFailed());
    assertFalse(fixture.writer().hasUnflushed());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void memoryFailureSubmittingFlushStopsClaimsAndAllowsRetry(boolean wrapped) {
    var fixture = new PollerFixture(new DefaultDrainController());
    var engine = new EngineScheduler(executor, fixture.poller);
    fixture.poller.init(engine);
    WriterFixture pending = writer();
    var oom = new OutOfMemoryError("fake");
    var attempts = new AtomicInteger();
    flusher.start(
        engine,
        () -> {
          if (attempts.getAndIncrement() == 0) {
            if (wrapped) throw new IllegalStateException(oom);
            throw oom;
          }
          return Runnable::run;
        });
    now.set(1_000_000_000L);

    assertThrows(OutOfMemoryError.class, scheduled.get(0)::run);
    assertTrue(flusher.scheduleFailed());
    flusher.retryRejectedSchedule();
    scheduled.get(1).run();
    verifyWritten(pending);
    assertFalse(flusher.scheduleFailed());
    fixture.assertClaims(0);
  }

  @Test
  void errorSubmittingFlushDoesNotStopLaterFlushes() {
    WriterFixture pending = writer();
    var attempts = new AtomicInteger();
    flusher.start(
        executor,
        () -> {
          if (attempts.getAndIncrement() == 0) throw new NoClassDefFoundError("fake");
          return Runnable::run;
        });
    now.set(1_000_000_000L);

    scheduled.get(0).run();
    flusher.retryRejectedSchedule();
    assertEquals(2, scheduled.size());
    scheduled.get(1).run();
    verifyWritten(pending);
    assertFalse(flusher.scheduleFailed());
  }

  @Test
  void errorSchedulingFlushIsRetriedWithoutAnotherReport() {
    WriterFixture pending = writer();
    doThrow(new NoClassDefFoundError("fake"))
        .doAnswer(
            call -> {
              scheduled.add(call.getArgument(0));
              return handle;
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    flusher.start(executor, () -> Runnable::run);
    flusher.retryRejectedSchedule();
    assertEquals(1, scheduled.size());
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    verifyWritten(pending);
  }

  @Test
  void failingWriteSupplierCanBeRetriedByMarkDirty() {
    WriterFixture fixture = writer();
    AtomicLong calls = new AtomicLong();
    flusher.start(
        executor,
        () -> {
          if (calls.getAndIncrement() == 0) throw new IllegalStateException("unavailable");
          return Runnable::run;
        });
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertTrue(flusher.scheduleFailed());
    assertEquals(1, scheduled.size());
    flusher.markDirty(fixture.writer());
    scheduled.get(1).run();
    verifyWritten(fixture);
    assertFalse(flusher.scheduleFailed());
  }

  @Test
  void droppedDrainDoesNotStrandSchedulingAfterRestart() {
    WriterFixture fixture = writer();
    List<Runnable> writes = new ArrayList<>();
    flusher.start(executor, () -> writes::add);
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    assertEquals(1, writes.size());
    writes.clear();
    flusher.stop();
    flusher.start(executor, () -> writes::add);
    assertEquals(2, scheduled.size());
    scheduled.get(1).run();
    writes.remove(0).run();
    verifyWritten(fixture);
    assertFalse(fixture.writer().hasUnflushed());
  }

  @Test
  void oldDrainCompletingAfterRestartDoesNotClearNewDrainOwnership() {
    FlushableState first = mock(FlushableState.class);
    FlushableState next = mock(FlushableState.class);
    when(first.flushIntervalMs()).thenReturn(1000L);
    when(next.flushIntervalMs()).thenReturn(1000L);
    List<Runnable> writes = new ArrayList<>();
    flusher.markDirty(first);
    flusher.start(executor, () -> writes::add);
    doAnswer(
            call -> {
              flusher.stop();
              flusher.markDirty(next);
              flusher.start(executor, () -> writes::add);
              now.set(2_000_000_000L);
              scheduled.get(1).run();
              return null;
            })
        .when(first)
        .flush();
    now.set(1_000_000_000L);
    scheduled.get(0).run();
    writes.remove(0).run();
    assertEquals(1, writes.size());
    flusher.markDirty(next);
    assertEquals(2, scheduled.size());
    writes.remove(0).run();
    verify(next).flush();
    assertEquals(2, scheduled.size());
  }

  private void verifyProgressWritten(JobStateStore store, UUID id, long done, long total) {
    ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
    verify(store).initState(eq(id), eq(JobProgressWriter.NAMESPACE), json.capture(), eq(7L));
    Map<?, ?> value = new JsonbTestPayloadSerializer().deserialize(json.getValue(), Map.class);
    assertEquals(done, ((Number) value.get("done")).longValue());
    assertEquals(total, ((Number) value.get("total")).longValue());
  }

  private void verifyWritten(WriterFixture fixture) {
    verify(fixture.store())
        .initState(
            eq(fixture.writer().jobId()), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
  }

  private WriterFixture writer() {
    return writer(flusher);
  }

  private WriterFixture writer(JobStateFlusher stateFlusher) {
    UUID id = UUID.randomUUID();
    JobStateStore store = mock(JobStateStore.class);
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    List<Runnable> commits = new ArrayList<>();
    when(registrar.registerAfterCommit(any()))
        .thenAnswer(
            call -> {
              commits.add(call.getArgument(0));
              return Result.REGISTERED;
            });
    when(store.getState(id, JobCheckpointWriter.NAMESPACE)).thenReturn(Optional.empty());
    when(store.initState(eq(id), anyString(), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    Attempt attempt =
        new Attempt(id, Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 7L, "node");
    JobCheckpointWriter writer =
        new JobCheckpointWriter(
            id, attempt, store, registrar, new JsonbTestPayloadSerializer(), stateFlusher);
    writer.write("pending");
    commits.get(0).run();
    return new WriterFixture(writer, store, commits);
  }

  private record WriterFixture(
      JobCheckpointWriter writer, JobStateStore store, List<Runnable> commits) {}
}
