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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.RetryBufferManager;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.NodeStore;

class EngineSchedulerTest {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void periodicTaskRunsAgainAfterAnError(boolean memory) throws Exception {
    var executor = Executors.newSingleThreadScheduledExecutor();
    try {
      var engine =
          new EngineScheduler(executor, new PollerFixture(new DefaultDrainController()).poller);
      var runs = new CountDownLatch(2);
      engine.scheduleAtFixedRate(
          () -> {
            runs.countDown();
            throw memory ? new OutOfMemoryError("fake") : new NoClassDefFoundError("fake");
          },
          1,
          1,
          TimeUnit.MILLISECONDS);
      assertTrue(runs.await(2, TimeUnit.SECONDS), "the task was cancelled after its first run");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void repeatedErrorOfAPeriodicTaskIsLoggedOnce() {
    var executor = mock(ScheduledExecutorService.class);
    var engine =
        new EngineScheduler(executor, new PollerFixture(new DefaultDrainController()).poller);
    var failure = new NoClassDefFoundError("fake");
    engine.scheduleWithFixedDelay(
        () -> {
          throw failure;
        },
        1,
        1,
        TimeUnit.SECONDS);
    var task = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).scheduleWithFixedDelay(task.capture(), eq(1L), eq(1L), eq(TimeUnit.SECONDS));
    var errors = new ArrayList<LogRecord>();
    var handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLevel().intValue() == Level.SEVERE.intValue()) errors.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    var logger = Logger.getLogger(EngineScheduler.class.getName());
    logger.addHandler(handler);
    try {
      task.getValue().run();
      task.getValue().run();
    } finally {
      logger.removeHandler(handler);
    }

    assertEquals(1, errors.size());
    assertSame(failure, errors.get(0).getThrown());
  }

  @Test
  void retryBufferKeepsDrainingAfterAnError() throws Exception {
    var executor = Executors.newSingleThreadScheduledExecutor();
    try {
      var engine =
          new EngineScheduler(executor, new PollerFixture(new DefaultDrainController()).poller);
      var runs = new CountDownLatch(2);
      var drain = mock(DefaultDrainController.class);
      when(drain.isDraining())
          .thenAnswer(
              invocation -> {
                runs.countDown();
                throw new NoClassDefFoundError("fake");
              });
      var drainer =
          new RetryBufferDrainer(
              mock(RetryBufferManager.class),
              mock(JobSubmissionService.class),
              mock(PoolRegistry.class),
              drain,
              RatchetOptions.builder().retryBuffer(buffer -> buffer.drainIntervalMs(50)).build(),
              null);
      drainer.start(engine);
      assertTrue(runs.await(3, TimeUnit.SECONDS), "the retry buffer was never drained again");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void orphanRecoveryKeepsScanningAfterAnError() throws Exception {
    var executor = Executors.newSingleThreadScheduledExecutor();
    try {
      var engine =
          new EngineScheduler(executor, new PollerFixture(new DefaultDrainController()).poller);
      var scans = new CountDownLatch(2);
      var leases = mock(SingletonLeaseService.class);
      when(leases.tryAcquire(any(), any()))
          .thenAnswer(
              invocation -> {
                scans.countDown();
                throw new NoClassDefFoundError("fake");
              });
      var timer =
          new OrphanRecoveryTimer(
              mock(JobBulkStore.class),
              mock(JobCrudStore.class),
              mock(NodeStore.class),
              mock(ResourcePermitService.class),
              leases,
              mock(PostExecutionHandler.class),
              (job, failure) -> {},
              mock(ErrorSanitizer.class),
              3,
              60,
              30,
              null);
      timer.start(engine, 1);
      assertTrue(scans.await(5, TimeUnit.SECONDS), "orphan recovery never scanned again");
    } finally {
      executor.shutdownNow();
    }
  }
}
