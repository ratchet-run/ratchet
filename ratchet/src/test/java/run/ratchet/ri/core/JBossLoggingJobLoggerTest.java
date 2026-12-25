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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logging.MDC;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.spi.JobLoggerContext;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.tck.api.SteppingTestClock;
import run.ratchet.tck.store.clocked.ClockedAuditStore;
import run.ratchet.tck.store.clocked.InMemoryJobStore;

class JBossLoggingJobLoggerTest {
  private final JobAuditStore store = mock(JobAuditStore.class);
  private final MetricsCollector metrics = mock(MetricsCollector.class);
  private final SteppingTestClock clock = new SteppingTestClock(Instant.EPOCH);
  private final JobLogBuffer buffer =
      new JobLogBuffer(store, new BatchCompletionTransaction(), metrics, LogLevel.INFO, clock);
  private final UUID id = UUID.randomUUID();
  private final JBossLoggingJobLogger logger = new JBossLoggingJobLogger(id, buffer, false);

  @Test
  void fullDropsNewLinesAndBoundsText() {
    for (int i = 0; i < JobLogBuffer.CAPACITY; i++) buffer.offer(id, LogLevel.INFO, "ok", false);
    buffer.offer(id, LogLevel.INFO, "overflow", false);
    verifyNoInteractions(store);
    verify(metrics).jobLogsLost("full", 1);
    buffer.flush();
    String text = "x".repeat(16384);
    for (int i = 0; i < JobLogBuffer.MAX_CHARS / text.length(); i++)
      buffer.offer(id, LogLevel.INFO, text, false);
    verify(metrics, times(2)).jobLogsLost("full", 1);
  }

  @Test
  void replacesNulInMessageAndNestedContext() {
    MDC.put("key\0", List.of(Map.of("inner\0", "a\0b", "literal", "\\u0000")));
    try {
      buffer.offer(id, LogLevel.INFO, "a\0b", false);
    } finally {
      MDC.remove("key\0");
    }
    var row = savedLine();
    assertEquals("a\uFFFDb", row.getMessage());
    assertEquals(
        List.of(Map.of("inner\uFFFD", "a\uFFFDb", "literal", "\\u0000")),
        row.getMdc().get("key\uFFFD"));
  }

  @Test
  void cutsHugeMessageBeforeSurrogatePair() {
    String prefix = "x".repeat(16384 - " [truncated]".length() - 1);
    buffer.offer(id, LogLevel.INFO, prefix + "😀" + "y".repeat(JobLogBuffer.MAX_CHARS), false);
    assertEquals(prefix + " [truncated]", savedLine().getMessage());
  }

  @Test
  void dropsOnlyOversizedContext() {
    MDC.put("large", "x".repeat(16384));
    try {
      buffer.offer(id, LogLevel.INFO, "keep", false);
    } finally {
      MDC.remove("large");
    }
    var row = savedLine();
    assertEquals("keep", row.getMessage());
    assertEquals(Map.of("ratchet.context", "omitted: too large"), row.getMdc());
  }

  private JobLogEntity savedLine() {
    when(store.appendLogs(anyList())).thenReturn(1);
    buffer.flush();
    ArgumentCaptor<List<JobLogEntity>> rows = ArgumentCaptor.captor();
    verify(store).appendLogs(rows.capture());
    assertEquals(1, rows.getValue().size());
    return rows.getValue().get(0);
  }

  @Test
  void concurrentProducersKeepEveryLineBelowCapacity() throws Exception {
    var workers = Executors.newFixedThreadPool(4);
    try {
      var start = new CountDownLatch(1);
      for (int i = 0; i < 4; i++) {
        workers.submit(
            () -> {
              start.await();
              for (int n = 0; n < 20; n++) buffer.offer(id, LogLevel.INFO, "message", false);
              return null;
            });
      }
      start.countDown();
      workers.shutdown();
      assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
      when(store.appendLogs(anyList())).thenReturn(80);
      buffer.flush();
      verify(store).appendLogs(argThat(rows -> rows.size() == 80));
      verifyNoInteractions(metrics);
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  void backgroundWriterRecoversAfterFailedGroup() throws Exception {
    var executor = Executors.newSingleThreadScheduledExecutor();
    var recovered = new CountDownLatch(1);
    when(store.appendLogs(anyList()))
        .thenThrow(new IllegalStateException())
        .thenThrow(new IllegalStateException())
        .thenThrow(new IllegalStateException())
        .thenAnswer(
            call -> {
              recovered.countDown();
              return 1;
            });
    try {
      buffer.start(executor, () -> executor);
      logger.info("lost");
      verify(metrics, timeout(3000)).jobLogsLost("store", 1);
      logger.info("recovered");
      assertTrue(recovered.await(3, TimeUnit.SECONDS));
    } finally {
      buffer.beginDrain(System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
      buffer.stop();
      executor.shutdownNow();
    }
  }

  @Test
  void retriesThenLosesOnlyFailedGroup() {
    when(store.appendLogs(anyList()))
        .thenThrow(new IllegalStateException())
        .thenThrow(new IllegalStateException())
        .thenThrow(new IllegalStateException())
        .thenReturn(1);
    logger.warn("lost");
    buffer.flush();
    verify(store).appendLogs(anyList());
    buffer.flush();
    verifyNoInteractions(metrics);
    buffer.flush();
    verify(metrics).jobLogsLost("store", 1);
    logger.error("saved");
    buffer.flush();
    verify(store, times(4)).appendLogs(anyList());
    verifyNoMoreInteractions(metrics);
  }

  @Test
  void drainFiltersAndSavesLastLine() {
    var executor = Executors.newSingleThreadScheduledExecutor();
    try {
      buffer.start(executor, () -> executor);
      buffer.beginDrain(System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
      logger.debug("filtered");
      logger.info("during drain");
      buffer.stop();
      verify(store)
          .appendLogs(
              argThat(rows -> rows.size() == 1 && rows.get(0).getMessage().equals("during drain")));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void deadlineStopsTimerAndQueuedWriterBeforeFinalCleanup() {
    var timer = mock(ScheduledExecutorService.class);
    var executor = mock(ExecutorService.class);
    buffer.start(timer, () -> executor);
    var tick = ArgumentCaptor.forClass(Runnable.class);
    verify(timer).scheduleWithFixedDelay(tick.capture(), anyLong(), anyLong(), any());
    logger.info("pending");
    tick.getValue().run();
    var writer = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).execute(writer.capture());

    buffer.beginDrain(System.nanoTime());
    writer.getValue().run();
    tick.getValue().run();
    verifyNoMoreInteractions(executor);
    verifyNoInteractions(store);

    buffer.stop();
    verify(metrics).jobLogsLost("shutdown", 1);
    verifyNoInteractions(store);
  }

  @Test
  void customFactoryHasNoSink() {
    var factory = new DefaultJobLoggerFactory(Clock.systemUTC());
    var sink =
        factory.configure(
            RatchetOptions.builder().maintenance(m -> m.logSaveEnabled(true)).build().maintenance(),
            store,
            new BatchCompletionTransaction(),
            metrics);
    var context = new JobLoggerContext(id, null, null, null, null, null, false);
    JobLoggerFactory custom = ctx -> new JBossLoggingJobLogger(ctx.jobId());
    custom.create(context).info("external");
    factory.create(context).info("internal");
    sink.flush();
    verify(store)
        .appendLogs(
            argThat(rows -> rows.size() == 1 && rows.get(0).getMessage().equals("internal")));
  }

  @Test
  void logReturnsWhileWriterIsBlockedInStore() throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    when(store.appendLogs(anyList()))
        .thenAnswer(
            call -> {
              entered.countDown();
              release.await();
              return 1;
            });
    var threads = Executors.newFixedThreadPool(2);
    try {
      logger.info("first");
      var writer = threads.submit(buffer::flush);
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      threads.submit(() -> logger.info("second")).get(3, TimeUnit.SECONDS);
      assertFalse(writer.isDone());
      release.countDown();
      writer.get(3, TimeUnit.SECONDS);
      buffer.flush();
      verify(store).appendLogs(argThat(rows -> rows.get(0).getMessage().equals("second")));
    } finally {
      release.countDown();
      threads.shutdownNow();
    }
  }

  @Test
  void deadlineCancelsBlockedWriter() throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    when(store.appendLogs(anyList()))
        .thenAnswer(
            call -> {
              entered.countDown();
              release.await();
              return 1;
            });
    var executor = Executors.newSingleThreadScheduledExecutor();
    try {
      buffer.start(executor, () -> executor);
      logger.info("pending");
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      long start = System.nanoTime();
      buffer.beginDrain(start + TimeUnit.MILLISECONDS.toNanos(30));
      buffer.stop();
      assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(1));
      verify(metrics).jobLogsLost("shutdown", 1);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void drainsAtMostTenGroupsPerRun() {
    when(store.appendLogs(anyList())).thenReturn(100);
    for (int i = 0; i < 1100; i++) buffer.offer(id, LogLevel.INFO, "line", false);
    buffer.flush();
    verify(store, times(10)).appendLogs(argThat(rows -> rows.size() == 100));
    buffer.flush();
    verify(store, times(11)).appendLogs(anyList());
  }

  @Test
  void savesNullAsText() {
    logger.info(null);
    buffer.flush();
    verify(store).appendLogs(argThat(rows -> "null".equals(rows.get(0).getMessage())));
  }

  @Test
  void transientFailureKeepsOriginalGroupUntilRecovery() {
    when(store.appendLogs(anyList()))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(1);
    logger.info("first");
    buffer.flush();
    logger.info("next");
    buffer.flush();
    buffer.flush();
    verifyNoInteractions(metrics);
    buffer.flush();
    verify(store, times(4))
        .appendLogs(argThat(rows -> rows.size() == 1 && rows.get(0).getMessage().equals("first")));
    buffer.flush();
    verify(store).appendLogs(argThat(rows -> rows.get(0).getMessage().equals("next")));
  }

  @Test
  void transientFailureExpiresAfterOneMinute() {
    when(store.appendLogs(anyList())).thenThrow(new RatchetTransientStoreException("busy"));
    logger.info("first");
    buffer.flush();
    clock.advanceTo(Instant.EPOCH.plusSeconds(59));
    buffer.flush();
    verifyNoInteractions(metrics);
    clock.advanceTo(Instant.EPOCH.plusSeconds(60));
    buffer.flush();
    verify(store, times(3)).appendLogs(anyList());
    verify(metrics).jobLogsLost("store", 1);
  }

  @Test
  void storeThatRecoversAsTheRetryWindowEndsKeepsTheGroup() {
    when(store.appendLogs(anyList()))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(2);
    logger.info("first");
    logger.info("second");
    buffer.flush();
    clock.advanceTo(Instant.EPOCH.plusSeconds(61));
    buffer.flush();
    verify(store, times(2)).appendLogs(argThat(rows -> rows.size() == 2));
    verifyNoInteractions(metrics);
  }

  @Test
  void savesLinesOnceTheExecutorBecomesAvailable() {
    when(store.appendLogs(anyList())).thenReturn(1);
    var timer = mock(ScheduledExecutorService.class);
    var available = new AtomicBoolean();
    buffer.start(
        timer,
        () -> {
          if (!available.get()) throw new IllegalStateException("unavailable");
          return Runnable::run;
        });
    var tick = ArgumentCaptor.forClass(Runnable.class);
    verify(timer).scheduleWithFixedDelay(tick.capture(), anyLong(), anyLong(), any());
    logger.info("waiting");
    tick.getValue().run();
    verifyNoInteractions(store);
    available.set(true);
    tick.getValue().run();
    verify(store).appendLogs(argThat(rows -> rows.get(0).getMessage().equals("waiting")));
    verifyNoInteractions(metrics);
  }

  @Test
  void lastAttemptIsolatesBadLineAndLimitsWarnings() {
    UUID other = UUID.randomUUID();
    var otherLogger = new JBossLoggingJobLogger(other, buffer, false);
    var server = Logger.getLogger(JobLogBuffer.class.getName());
    var handler = mock(Handler.class);
    server.addHandler(handler);
    try {
      when(store.appendLogs(anyList()))
          .thenAnswer(
              call -> {
                var rows = call.<List<JobLogEntity>>getArgument(0);
                if (rows.stream().anyMatch(row -> row.getMessage().equals("bad")))
                  throw new IllegalArgumentException("private");
                return rows.size();
              });
      for (int second : List.of(0, 59, 60)) {
        clock.advanceTo(Instant.EPOCH.plusSeconds(second));
        logger.info("bad");
        otherLogger.info("good");
        buffer.flush();
        buffer.flush();
        buffer.flush();
      }
      verify(store, times(3))
          .appendLogs(
              argThat(
                  rows ->
                      rows.size() == 1
                          && rows.get(0).getJobId().equals(other)
                          && rows.get(0).getMessage().equals("good")));
      verify(metrics, times(3)).jobLogsLost("store", 1);
      var records = ArgumentCaptor.forClass(LogRecord.class);
      verify(handler, times(2)).publish(records.capture());
      for (var record : records.getAllValues()) {
        assertTrue(record.getMessage().contains("store"));
        assertTrue(record.getMessage().contains("1"));
        assertTrue(record.getMessage().contains("IllegalArgumentException"));
        assertFalse(record.getMessage().contains("private"));
        assertNull(record.getThrown());
      }
    } finally {
      server.removeHandler(handler);
    }
  }

  @Test
  void optInProtectsMessageAndContext() throws Exception {
    EncryptionTestKit.install(false);
    try {
      var jobs = new InMemoryJobStore(Clock.systemUTC());
      var job = jobs.create(new JobEntity());
      var factory = new DefaultJobLoggerFactory(Clock.systemUTC());
      var sink =
          factory.configure(
              RatchetOptions.builder()
                  .maintenance(m -> m.logSaveEnabled(true))
                  .build()
                  .maintenance(),
              new ClockedAuditStore(jobs),
              new BatchCompletionTransaction(),
              metrics);
      MDC.put("secret", "private");
      factory
          .create(new JobLoggerContext(job.getId(), null, null, null, null, null, true))
          .info("sensitive");
      MDC.remove("secret");
      sink.flush();
      // The public read method decrypts both fields.
      var field = InMemoryJobStore.class.getDeclaredField("logs");
      field.setAccessible(true);
      var row = (JobLogEntity) ((List<?>) field.get(jobs)).get(0);
      assertTrue(row.isEncryptedMessage());
      assertTrue(row.isEncryptedMdc());
      assertFalse(row.getMessage().contains("sensitive"));
      assertFalse(row.getMdcJson().contains("private"));
    } finally {
      MDC.remove("secret");
      EncryptionHolder.disable();
    }
  }
}
