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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.store.spi.LockStore;

class SubmissionLeaseTest {
  private final UUID id = UUID.randomUUID();
  private final LockStore locks = mock(LockStore.class);
  private final SingletonLease lease = new SingletonLease(locks, "lease", "owner");
  private final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);

  @Test
  void renewalsContinueAfterWarningsUntilClose() {
    var task = ArgumentCaptor.forClass(Runnable.class);
    var future = mock(ScheduledFuture.class);
    doReturn(future)
        .when(executor)
        .scheduleWithFixedDelay(task.capture(), eq(100L), eq(100L), eq(TimeUnit.SECONDS));
    var ttl = Duration.ofMinutes(5);
    when(locks.tryLock("lease", ttl, "owner"))
        .thenReturn(false)
        .thenThrow(new IllegalStateException())
        .thenThrow(new StackOverflowError())
        .thenReturn(true);
    var logger = Logger.getLogger(SubmissionLease.class.getName());
    var handler = mock(Handler.class);
    logger.addHandler(handler);
    try (var submission = new SubmissionLease(id, lease, executor)) {
      for (int i = 0; i < 4; i++) task.getValue().run();
      verify(locks, times(4)).tryLock("lease", ttl, "owner");
      verify(handler, times(3))
          .publish(
              argThat(
                  record ->
                      record.getLevel().intValue() == Level.WARNING.intValue()
                          && record.getMessage().contains(id.toString())
                          && record.getMessage().contains("may cancel")));
    } finally {
      logger.removeHandler(handler);
    }
    verify(future).cancel(false);
    verify(locks).unlock("lease", "owner");
  }

  @Test
  void aBlockedRenewalDoesNotHoldUpTheEndOfTheSubmission() throws Exception {
    var blocked = new CountDownLatch(1);
    var end = new CountDownLatch(1);
    when(locks.tryLock(any(), any(), any()))
        .thenAnswer(
            call -> {
              blocked.countDown();
              return end.await(30, TimeUnit.SECONDS);
            });
    var task = ArgumentCaptor.forClass(Runnable.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .scheduleWithFixedDelay(task.capture(), eq(100L), eq(100L), eq(TimeUnit.SECONDS));
    var submission = new SubmissionLease(id, lease, executor);
    var renewal = new Thread(task.getValue());
    renewal.start();
    try {
      assertTrue(blocked.await(30, TimeUnit.SECONDS));
      assertTimeoutPreemptively(Duration.ofSeconds(10), submission::close);
      verify(locks).unlock("lease", "owner");
    } finally {
      end.countDown();
      renewal.join();
    }
    // The late renewal took the lease again, so it must release it again.
    verify(locks, times(2)).unlock("lease", "owner");
  }

  @Test
  void rejectedRenewalReleasesTheLease() {
    when(executor.scheduleWithFixedDelay(any(), eq(100L), eq(100L), eq(TimeUnit.SECONDS)))
        .thenThrow(new RejectedExecutionException());
    assertThrows(RejectedExecutionException.class, () -> new SubmissionLease(id, lease, executor));
    verify(locks).unlock("lease", "owner");
  }
}
