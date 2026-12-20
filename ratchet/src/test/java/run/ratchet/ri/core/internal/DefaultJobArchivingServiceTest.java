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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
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
import java.lang.reflect.Modifier;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.TimeZone;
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
import run.ratchet.spi.ExecutorProvider;

@ExtendWith(MockitoExtension.class)
class DefaultJobArchivingServiceTest {

  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));
  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  // Fires once a day — a valid Quartz cron used to satisfy init() without real scheduling
  private static final String DAILY_CRON = "0 0 2 * * ?";

  @Mock private JobArchivePass archivePass;
  @Mock private ExecutorProvider executorProvider;
  @Mock private ExecutorService jobExecutor;
  @Mock private ScheduledExecutorService scheduledExecutor;

  @SuppressWarnings("rawtypes")
  @Mock
  private ScheduledFuture scheduledFuture;

  private DefaultJobArchivingService service;

  private static Cron parsedCron() {
    return CRON_PARSER.parse(DAILY_CRON);
  }

  @BeforeEach
  void setUp() {
    service = new DefaultJobArchivingService(archivePass, executorProvider, FIXED_CLOCK);
    lenient().when(archivePass.isSupported()).thenReturn(true);
    lenient()
        .when(scheduledExecutor.schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class)))
        .thenAnswer(inv -> scheduledFuture);
  }

  @Test
  void run_skipsAllStoreInteractions_whenDisabled() {
    service.init(scheduledExecutor, false, 7, 100, parsedCron());

    service.run();

    verify(archivePass, never()).run(any(), anyInt());
  }

  @Test
  void scheduledFailureStillReschedules() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    doThrow(new IllegalStateException()).when(archivePass).run(Duration.ofDays(7), 100);
    service.run();
    verify(archivePass).run(Duration.ofDays(7), 100);
    verify(scheduledExecutor, times(2))
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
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
    var task = ArgumentCaptor.forClass(Runnable.class);
    verify(jobExecutor).submit(task.capture());
    task.getValue().run();
    verify(archivePass).run(Duration.ofDays(7), 100);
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
  @ResourceLock(Resources.TIME_ZONE)
  void initSkipsRepeatedLocalTimeDuringFallBack() {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("America/Chicago"));
      Instant now = Instant.parse("2026-11-01T06:45:00Z");
      Cron cron = CRON_PARSER.parse("0 30 1 ? * *");
      service =
          new DefaultJobArchivingService(
              archivePass, executorProvider, Clock.fixed(now, ZoneOffset.UTC));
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
  void runShortlyBeforeItsTimeDoesNotPlanThatTimeAgain() {
    Instant cronTime =
        ExecutionTime.forCron(parsedCron())
            .nextExecution(FIXED_NOW.atZone(ZoneId.systemDefault()))
            .map(ZonedDateTime::toInstant)
            .orElseThrow();
    Clock clock = Clock.fixed(cronTime.minusMillis(5), ZoneOffset.UTC);
    service = new DefaultJobArchivingService(archivePass, executorProvider, clock);
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    service.run();

    var order = inOrder(scheduledExecutor);
    order
        .verify(scheduledExecutor)
        .schedule(any(Runnable.class), eq(5L), eq(TimeUnit.MILLISECONDS));
    order
        .verify(scheduledExecutor)
        .schedule(any(Runnable.class), longThat(delay -> delay > 5), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void stopPreventsRunFromSchedulingNextExecution() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    service.stop();
    verify(scheduledFuture).cancel(false);

    service.run();
    verify(archivePass, never()).run(any(), anyInt());

    verify(scheduledExecutor, times(1))
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void declaresNoTransactionThatCouldWrapAScheduledPass() {
    Assertions.assertFalse(
        DefaultJobArchivingService.class.isAnnotationPresent(Transactional.class));
  }

  @Test
  void initAfterStopDoesNotSchedule() {
    service.stop();
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    verify(scheduledExecutor, never())
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringRunPreventsRescheduling() {
    service.init(scheduledExecutor, true, 7, 100, parsedCron());
    doAnswer(
            call -> {
              assertFalse(Thread.holdsLock(service));
              service.stop();
              return null;
            })
        .when(archivePass)
        .run(any(), anyInt());
    service.run();
    verify(scheduledExecutor).schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringScheduleCancelsPlan() throws InterruptedException {
    TimerStopAssertions.assertStopDuringSchedule(
        scheduledExecutor,
        () -> service.init(scheduledExecutor, true, 7, 100, parsedCron()),
        service::stop);
  }
}
