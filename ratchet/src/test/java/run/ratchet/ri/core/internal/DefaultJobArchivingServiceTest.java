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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.lang.reflect.Modifier;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class DefaultJobArchivingServiceTest {

  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));
  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  // Fires once a day — a valid Quartz cron used to satisfy init() without real scheduling
  private static final String DAILY_CRON = "0 0 2 * * ?";

  @Mock private ArchiveStore archiveStore;
  @Mock private SingletonLeaseService singletonLeaseService;
  @Mock private ExecutorProvider executorProvider;
  @Mock private ExecutorService jobExecutor;
  @Mock private ScheduledExecutorService scheduledExecutor;
  @Mock private LockStore lockStore;

  @SuppressWarnings("rawtypes")
  @Mock
  private ScheduledFuture scheduledFuture;

  private DefaultJobArchivingService service;

  private static Cron parsedCron() {
    return CRON_PARSER.parse(DAILY_CRON);
  }

  private static JobEntity jobEntity(long id) {
    JobEntity entity = new JobEntity();
    entity.setId(new UUID(0L, id));
    return entity;
  }

  @BeforeEach
  void setUp() {
    service =
        new DefaultJobArchivingService(
            archiveStore, singletonLeaseService, executorProvider, FIXED_CLOCK);

    lenient()
        .when(scheduledExecutor.schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class)))
        .thenAnswer(inv -> scheduledFuture);
  }

  @Test
  void run_skipsAllStoreInteractions_whenDisabled() {
    service.init(scheduledExecutor, false, 7, 100, parsedCron());

    service.run();

    verify(singletonLeaseService, never()).tryAcquire(anyString(), any(Duration.class));
    verify(archiveStore, never()).countJobsForArchiving(any());
    verify(archiveStore, never()).findJobsForArchiving(any(), anyInt());
    verify(archiveStore, never()).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void run_skipsArchiving_whenLockCannotBeAcquired() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());

    when(singletonLeaseService.tryAcquire(eq("jobArchiver"), any(Duration.class)))
        .thenReturn(Optional.empty());

    service.run();

    verify(archiveStore, never()).countJobsForArchiving(any());
    verify(archiveStore, never()).findJobsForArchiving(any(), anyInt());
    verify(archiveStore, never()).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void run_acquiresLockWithTwoHourTtl_whenEnabled() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());

    when(singletonLeaseService.tryAcquire(eq("jobArchiver"), any(Duration.class)))
        .thenReturn(Optional.empty());

    service.run();

    verify(singletonLeaseService).tryAcquire(eq("jobArchiver"), eq(Duration.ofHours(2)));
  }

  @Test
  void triggerArchiving_doesNotSubmitWork_whenDisabled() {
    service.init(scheduledExecutor, false, 7, 100, parsedCron());

    Future<?> result = service.triggerArchiving();

    Assertions.assertTrue(result.isDone());
    verify(executorProvider, never()).getJobExecutor();
  }

  @Test
  void triggerArchiving_submitsToJobExecutor_whenEnabled() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());

    when(executorProvider.getJobExecutor()).thenReturn(jobExecutor);

    service.triggerArchiving();

    verify(executorProvider).getJobExecutor();
    verify(jobExecutor).submit(any(Runnable.class));
  }

  @Test
  void run_doesNotCallFindOrArchive_whenNoJobsEligible() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());
    when(archiveStore.countJobsForArchiving(any())).thenReturn(0L);

    service.run();

    verify(archiveStore, never()).findJobsForArchiving(any(), anyInt());
    verify(archiveStore, never()).archiveAndDeleteJobsBatch(any(), anyString(), anyString());
  }

  @Test
  void run_movesJobsAtomically_happyPathSingleBatch() {
    int batchSize = 50;
    service.init(scheduledExecutor, true, 7, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> batch = List.of(jobEntity(1L), jobEntity(2L));

    when(archiveStore.countJobsForArchiving(any())).thenReturn(2L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), eq("retention_policy"), eq("system")))
        .thenReturn(2);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    service.run();

    verify(archiveStore).findJobsForArchiving(any(), eq(batchSize));
    verify(archiveStore).archiveAndDeleteJobsBatch(eq(batch), eq("retention_policy"), eq("system"));
    verify(archiveStore).purgeArchivedJobs(any());
  }

  @Test
  void run_stopsAfterIncompleteBatch_withoutQueryingAgain() {
    int batchSize = 50;
    service.init(scheduledExecutor, true, 7, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> smallBatch = List.of(jobEntity(10L), jobEntity(11L), jobEntity(12L));

    when(archiveStore.countJobsForArchiving(any())).thenReturn(3L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize))).thenReturn(smallBatch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(smallBatch), anyString(), anyString()))
        .thenReturn(3);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    service.run();

    verify(archiveStore, times(1)).findJobsForArchiving(any(), eq(batchSize));
  }

  @Test
  void run_queriesAgainAfterFullBatchUntilNoMoreJobs() {
    int batchSize = 2;
    service.init(scheduledExecutor, true, 7, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> fullBatch = List.of(jobEntity(20L), jobEntity(21L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(2L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize)))
        .thenReturn(fullBatch)
        .thenReturn(List.of());
    when(archiveStore.archiveAndDeleteJobsBatch(eq(fullBatch), anyString(), anyString()))
        .thenReturn(2);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    service.run();

    verify(archiveStore, times(2)).findJobsForArchiving(any(), eq(batchSize));
    verify(archiveStore, times(1))
        .archiveAndDeleteJobsBatch(eq(fullBatch), anyString(), anyString());
  }

  @Test
  void run_purgesOldArchivedJobs_afterArchivingCompletes() {
    int batchSize = 50;
    service.init(scheduledExecutor, true, 7, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> batch = List.of(jobEntity(1L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(1L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), anyString(), anyString())).thenReturn(1);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(5);

    service.run();

    verify(archiveStore).purgeArchivedJobs(any());
  }

  @Test
  void schedulerConfigurationReadByWorkerThreads_isVolatile() throws Exception {
    Assertions.assertTrue(
        Modifier.isVolatile(
            DefaultJobArchivingService.class.getDeclaredField("enabled").getModifiers()));
    Assertions.assertTrue(
        Modifier.isVolatile(
            DefaultJobArchivingService.class.getDeclaredField("cron").getModifiers()));
    Assertions.assertTrue(
        Modifier.isVolatile(
            DefaultJobArchivingService.class.getDeclaredField("zone").getModifiers()));
    Assertions.assertTrue(
        Modifier.isVolatile(
            DefaultJobArchivingService.class.getDeclaredField("retentionPeriod").getModifiers()));
    Assertions.assertTrue(
        Modifier.isVolatile(
            DefaultJobArchivingService.class.getDeclaredField("batchSize").getModifiers()));
  }

  @Test
  void run_stopsCurrentPass_whenAtomicMoveFails() {
    int batchSize = 2;
    service.init(scheduledExecutor, true, 7, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> batch = List.of(jobEntity(1L), jobEntity(2L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(2L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize)))
        .thenReturn(batch)
        .thenReturn(List.of());
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), anyString(), anyString()))
        .thenThrow(new IllegalStateException("archive failed"));
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    service.run();

    verify(archiveStore, times(1)).findJobsForArchiving(any(), eq(batchSize));
  }

  @Test
  void performArchiveCleanup_usesCutoffOfThreeTimesRetentionPeriod() {
    int retentionDays = 10;
    int batchSize = 50;
    service.init(scheduledExecutor, true, retentionDays, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());

    List<JobEntity> batch = List.of(jobEntity(99L));
    when(archiveStore.countJobsForArchiving(any())).thenReturn(1L);
    when(archiveStore.findJobsForArchiving(any(), eq(batchSize))).thenReturn(batch);
    when(archiveStore.archiveAndDeleteJobsBatch(eq(batch), anyString(), anyString())).thenReturn(1);
    when(archiveStore.purgeArchivedJobs(any())).thenReturn(0);

    service.run();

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
    service.init(scheduledExecutor, true, retentionDays, batchSize, parsedCron());

    when(singletonLeaseService.tryAcquire(anyString(), any(Duration.class)))
        .thenReturn(acquiredLease());
    when(archiveStore.countJobsForArchiving(any())).thenReturn(0L);

    service.run();

    verify(archiveStore).countJobsForArchiving(FIXED_NOW.minus(Duration.ofDays(retentionDays)));
  }

  @Test
  @ResourceLock(Resources.TIME_ZONE)
  void initSkipsRepeatedLocalTimeDuringFallBack() {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("America/Chicago"));
      Instant now = Instant.parse("2026-11-01T06:45:00Z");
      Cron cron = CRON_PARSER.parse("0 30 1 ? * *");
      service =
          new DefaultJobArchivingService(
              archiveStore,
              singletonLeaseService,
              executorProvider,
              Clock.fixed(now, ZoneOffset.UTC));
      service.init(scheduledExecutor, true, 7, 100, cron);

      verify(scheduledExecutor)
          .schedule(
              any(Runnable.class),
              eq(Duration.between(now, Instant.parse("2026-11-02T07:30:00Z")).toMillis()),
              eq(TimeUnit.MILLISECONDS));
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @Test
  void initSchedulesNextExecutionFromFixedClock() {
    Cron cron = parsedCron();

    service.init(scheduledExecutor, true, 7, 100, cron);

    Instant next =
        ExecutionTime.forCron(cron)
            .nextExecution(FIXED_NOW.atZone(ZoneId.systemDefault()))
            .map(ZonedDateTime::toInstant)
            .orElseThrow();
    verify(scheduledExecutor)
        .schedule(
            any(Runnable.class),
            eq(Duration.between(FIXED_NOW, next).toMillis()),
            eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void stopPreventsRunFromSchedulingNextExecution() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    service.stop();

    when(singletonLeaseService.tryAcquire(eq("jobArchiver"), any(Duration.class)))
        .thenReturn(Optional.empty());

    service.run();

    verify(scheduledExecutor, times(1))
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDoesNotAdvertiseTransactionalRollbackSemantics() throws Exception {
    Transactional tx =
        DefaultJobArchivingService.class.getMethod("stop").getAnnotation(Transactional.class);

    Assertions.assertNotNull(tx);
    Assertions.assertEquals(TxType.NOT_SUPPORTED, tx.value());
  }

  private Optional<SingletonLease> acquiredLease() {
    return Optional.of(new SingletonLease(lockStore, "jobArchiver", "node-1"));
  }
}
