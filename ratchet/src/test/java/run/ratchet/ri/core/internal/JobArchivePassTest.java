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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class JobArchivePassTest {
  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Duration RETENTION = Duration.ofDays(7);
  @Mock private ArchiveStore archiveStore;
  @Mock private SingletonLeaseService singletonLeaseService;
  @Mock private LockStore lockStore;
  private JobArchivePass pass;

  @BeforeEach
  void setup() {
    pass =
        new JobArchivePass(
            archiveStore, singletonLeaseService, Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
  }

  private static UUID id(long id) {
    return new UUID(0, id);
  }

  private Optional<SingletonLease> acquiredLease() {
    return Optional.of(new SingletonLease(lockStore, "jobArchiver", "node-1"));
  }

  @Test
  void run_skipsArchiving_whenLockCannotBeAcquired() {
    when(singletonLeaseService.tryAcquire(eq("jobArchiver"), any(Duration.class)))
        .thenReturn(Optional.empty());

    pass.run(Duration.ofDays(7), 100);

    verify(archiveStore, never()).countJobsForArchiving(any());
    verify(archiveStore, never()).purgeArchivedJobs(any());
    verify(archiveStore, never()).findJobIdsForArchiving(any(), anyInt());
    verify(archiveStore, never()).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void run_acquiresLockWithTwoHourTtl_whenEnabled() {
    when(singletonLeaseService.tryAcquire(eq("jobArchiver"), any(Duration.class)))
        .thenReturn(Optional.empty());

    pass.run(Duration.ofDays(7), 100);

    verify(singletonLeaseService).tryAcquire(eq("jobArchiver"), eq(Duration.ofHours(2)));
  }

  @Test
  void run_doesNotCallFindOrArchive_whenNoJobsEligible() {
    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());
    when(archiveStore.countJobsForArchiving(any())).thenReturn(0L);

    pass.run(Duration.ofDays(7), 100);

    verify(archiveStore).purgeArchivedJobs(any());
    verify(archiveStore, never()).findJobIdsForArchiving(any(), anyInt());
    verify(archiveStore, never()).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void run_movesJobsAtomically_happyPathSingleBatch() {
    int batchSize = 50;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<UUID> batch = List.of(id(1L), id(2L));

    when(archiveStore.countJobsForArchiving(any())).thenReturn(2L);
    when(archiveStore.findJobIdsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), eq("retention_policy"), eq("system")))
        .thenReturn(2);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    pass.run(Duration.ofDays(7), batchSize);

    verify(archiveStore).findJobIdsForArchiving(any(), eq(batchSize));
    verify(archiveStore).archiveAndDeleteJobsBatch(eq(batch), eq("retention_policy"), eq("system"));
    verify(archiveStore).purgeArchivedJobs(any());
  }

  @Test
  void run_stopsAfterIncompleteBatch_withoutQueryingAgain() {
    int batchSize = 50;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<UUID> smallBatch = List.of(id(10L), id(11L), id(12L));

    when(archiveStore.countJobsForArchiving(any())).thenReturn(3L);
    when(archiveStore.findJobIdsForArchiving(any(), eq(batchSize))).thenReturn(smallBatch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(smallBatch), anyString(), anyString()))
        .thenReturn(3);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    pass.run(Duration.ofDays(7), batchSize);

    verify(archiveStore, times(1)).findJobIdsForArchiving(any(), eq(batchSize));
  }

  @Test
  void run_queriesAgainAfterFullBatchUntilNoMoreJobs() {
    int batchSize = 2;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<UUID> fullBatch = List.of(id(20L), id(21L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(2L);
    when(archiveStore.findJobIdsForArchiving(any(), eq(batchSize)))
        .thenReturn(fullBatch)
        .thenReturn(List.of());
    when(archiveStore.archiveAndDeleteJobsBatch(eq(fullBatch), anyString(), anyString()))
        .thenReturn(2);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    pass.run(Duration.ofDays(7), batchSize);

    verify(archiveStore, times(2)).findJobIdsForArchiving(any(), eq(batchSize));
    verify(archiveStore, times(1))
        .archiveAndDeleteJobsBatch(eq(fullBatch), anyString(), anyString());
  }

  @Test
  void run_purgesOldArchivedJobs_afterArchivingCompletes() {
    int batchSize = 50;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<UUID> batch = List.of(id(1L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(1L);
    when(archiveStore.findJobIdsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), anyString(), anyString())).thenReturn(1);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(5);

    pass.run(Duration.ofDays(7), batchSize);

    verify(archiveStore).purgeArchivedJobs(any());
  }

  @Test
  void performArchiveCleanup_usesCutoffOfThreeTimesRetentionPeriod() {
    int retentionDays = 10;
    int batchSize = 50;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<UUID> batch = List.of(id(99L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(1L);
    when(archiveStore.findJobIdsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), anyString(), anyString())).thenReturn(1);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    pass.run(Duration.ofDays(retentionDays), batchSize);

    ArgumentCaptor<Instant> cutoffCaptor = ArgumentCaptor.forClass(Instant.class);
    verify(archiveStore).purgeArchivedJobs(cutoffCaptor.capture());

    Instant cutoff = cutoffCaptor.getValue();
    Instant expected = FIXED_NOW.minus(Duration.ofDays((long) retentionDays * 3));

    Assertions.assertEquals(expected, cutoff);
  }

  @Test
  void runUsesFixedClockForArchiveCutoff() {
    int retentionDays = 7;
    int batchSize = 50;

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());
    when(archiveStore.countJobsForArchiving(any())).thenReturn(0L);

    pass.run(Duration.ofDays(retentionDays), batchSize);

    verify(archiveStore).countJobsForArchiving(FIXED_NOW.minus(Duration.ofDays(retentionDays)));
  }

  private void eligible() {
    when(singletonLeaseService.tryAcquire("jobArchiver", Duration.ofHours(2)))
        .thenReturn(acquiredLease());
    when(archiveStore.countJobsForArchiving(any())).thenReturn(3L);
  }

  private void page() {
    eligible();
    when(archiveStore.findJobIdsForArchiving(any(), eq(2)))
        .thenReturn(List.of(id(1), id(2)))
        .thenReturn(List.of());
  }

  private void assertFailed(RuntimeException failure) {
    assertSame(failure, assertThrows(RuntimeException.class, () -> pass.run(RETENTION, 2)));
    verify(archiveStore).purgeArchivedJobs(FIXED_NOW.minus(RETENTION.multipliedBy(3)));
  }

  @Test
  void purgesAfterCountFailure() {
    eligible();
    var failure = new IllegalStateException();
    when(archiveStore.countJobsForArchiving(any())).thenThrow(failure);
    assertFailed(failure);
  }

  @Test
  void suppressesPurgeFailureAfterFindFailure() {
    eligible();
    var failure = new IllegalStateException();
    var purge = new IllegalArgumentException();
    when(archiveStore.findJobIdsForArchiving(any(), eq(2))).thenThrow(failure);
    when(archiveStore.purgeArchivedJobs(any())).thenThrow(purge);
    assertFailed(failure);
    assertArrayEquals(new Throwable[] {purge}, failure.getSuppressed());
  }

  @Test
  void propagatesPurgeFailureAlone() {
    eligible();
    var failure = new IllegalStateException();
    when(archiveStore.purgeArchivedJobs(any())).thenThrow(failure);
    assertFailed(failure);
  }

  @Test
  void movesHealthyJobsAroundRejectedJobAndLogsItOnce() {
    page();
    var failure =
        new IllegalStateException("secret", new SQLException("rejected secret", "22001", 1406));
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(new IllegalArgumentException())
        .thenThrow(failure)
        .thenReturn(1);
    when(archiveStore.findJobIdsForArchiving(any(), eq(3))).thenReturn(List.of(id(1), id(3)));
    Logger logger = Logger.getLogger(JobArchivePass.class.getName());
    List<LogRecord> warnings = new ArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLevel().intValue() == Level.WARNING.intValue()) warnings.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Level previous = logger.getLevel();
    logger.setLevel(Level.ALL);
    logger.addHandler(handler);
    try {
      assertFailed(failure);
    } finally {
      logger.removeHandler(handler);
      logger.setLevel(previous);
    }
    verify(archiveStore).findJobIdsForArchiving(any(), eq(3));
    for (long i = 1; i <= 3; i++)
      verify(archiveStore).archiveAndDeleteJobsBatch(List.of(id(i)), "retention_policy", "system");
    assertEquals(1, warnings.size());
    var record = warnings.get(0);
    assertNull(record.getThrown());
    String line = record.getMessage() + Arrays.toString(record.getParameters());
    assertTrue(line.contains(id(1).toString()));
    assertFalse(line.contains(id(2).toString()));
    assertTrue(line.contains("SQLException"));
    assertTrue(line.contains("22001"));
    assertTrue(line.contains("1406"));
    assertFalse(line.contains("secret"));
  }

  @Test
  void transientBatchStopsImmediately() {
    page();
    var failure = new RatchetTransientStoreException("retry");
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(failure);
    assertFailed(failure);
    verify(archiveStore).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
    verify(archiveStore).findJobIdsForArchiving(any(), anyInt());
  }

  @Test
  void transientSingleStopsImmediately() {
    page();
    var failure = new RatchetTransientStoreException("retry");
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(new IllegalStateException())
        .thenThrow(failure);
    assertFailed(failure);
    verify(archiveStore, times(2)).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
    verify(archiveStore).findJobIdsForArchiving(any(), anyInt());
  }

  @Test
  void allRejectedStopsAfterOnePageAndReportsFirstSingleFailure() {
    page();
    var failure = new IllegalArgumentException("first");
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(new IllegalStateException())
        .thenThrow(failure)
        .thenThrow(new IllegalArgumentException("second"));
    assertFailed(failure);
    verify(archiveStore, times(3)).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
    verify(archiveStore).findJobIdsForArchiving(any(), anyInt());
  }

  @Test
  void noProgressStopsAfterOnePage() {
    page();
    pass.run(RETENTION, 2);
    verify(archiveStore).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
    verify(archiveStore).findJobIdsForArchiving(any(), anyInt());
    verify(archiveStore).purgeArchivedJobs(any());
  }

  @Test
  void suspendsCallerTransaction() {
    assertEquals(
        TxType.NOT_SUPPORTED, JobArchivePass.class.getAnnotation(Transactional.class).value());
  }

  @Test
  void singleRejectedJobIsTriedOnceBeforePurge() {
    eligible();
    var failure = new IllegalStateException("invalid job");
    when(archiveStore.findJobIdsForArchiving(any(), eq(2))).thenReturn(List.of(id(1)));
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(failure);
    assertFailed(failure);
    verify(archiveStore).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void reachesEveryJobWhenRejectedJobLeavesTheTableDuringThePass() {
    page();
    var failure = new IllegalStateException();
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenAnswer(call -> call.<List<UUID>>getArgument(0).size());
    when(archiveStore.archiveAndDeleteJobsBatch(
            List.of(id(1), id(2)), "retention_policy", "system"))
        .thenThrow(failure);
    when(archiveStore.archiveAndDeleteJobsBatch(List.of(id(1)), "retention_policy", "system"))
        .thenThrow(failure);
    when(archiveStore.findJobIdsForArchiving(any(), eq(3)))
        .thenReturn(List.of(id(3), id(4), id(5)))
        .thenReturn(List.of(id(5)));
    assertFailed(failure);
    verify(archiveStore)
        .archiveAndDeleteJobsBatch(List.of(id(3), id(4)), "retention_policy", "system");
    verify(archiveStore).archiveAndDeleteJobsBatch(List.of(id(5)), "retention_policy", "system");
  }

  @Test
  void cyclicCauseDoesNotHangThePass() {
    eligible();
    var failure = new IllegalStateException("outer");
    failure.initCause(new IllegalStateException("inner", failure));
    when(archiveStore.findJobIdsForArchiving(any(), eq(2))).thenReturn(List.of(id(1)));
    when(archiveStore.archiveAndDeleteJobsBatch(any(), anyString(), anyString()))
        .thenThrow(failure);
    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertFailed(failure));
  }
}
