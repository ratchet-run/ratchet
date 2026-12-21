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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class LogPurgeTimerTest {

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));
  private static final String DAILY_CRON = "0 0 2 * * ?";

  @Mock private JobAuditStore jobLogStore;
  @Mock private SingletonLeaseService singletonLeaseService;
  @Mock private ScheduledExecutorService scheduledExecutor;
  @Mock private LockStore lockStore;

  private LogPurgeTimer timer;

  @BeforeEach
  void setUp() {
    timer = new LogPurgeTimer(jobLogStore, singletonLeaseService, FIXED_CLOCK);
  }

  @Test
  void run_beforeInit_skipsPurgeAndReschedule() {
    assertDoesNotThrow(timer::run);

    verify(singletonLeaseService, never()).tryAcquire(any(), any());
    verify(jobLogStore, never()).purgeLogsOlderThan(any());
    verify(scheduledExecutor, never())
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void runUsesFixedClockCutoff() {
    timer.init(scheduledExecutor, 7, parsedCron());
    when(singletonLeaseService.tryAcquire(eq("logPurger"), any(Duration.class)))
        .thenReturn(acquiredLease());

    timer.run();

    verify(jobLogStore).purgeLogsOlderThan(FIXED_NOW.minus(Duration.ofDays(7)));
  }

  @Test
  @ResourceLock(Resources.TIME_ZONE)
  void initSkipsRepeatedLocalTimeDuringFallBack() {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("America/Chicago"));
      Instant now = Instant.parse("2026-11-01T06:45:00Z");
      Cron cron = CRON_PARSER.parse("0 30 1 ? * *");
      timer =
          new LogPurgeTimer(jobLogStore, singletonLeaseService, Clock.fixed(now, ZoneOffset.UTC));
      timer.init(scheduledExecutor, 7, cron);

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

    timer.init(scheduledExecutor, 7, cron);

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

  private static Cron parsedCron() {
    return CRON_PARSER.parse(DAILY_CRON);
  }

  private Optional<SingletonLease> acquiredLease() {
    return Optional.of(new SingletonLease(lockStore, "logPurger", "node-1"));
  }

  @Test
  void runShortlyBeforeItsTimeDoesNotPlanThatTimeAgain() {
    Instant cronTime =
        ExecutionTime.forCron(parsedCron())
            .nextExecution(FIXED_NOW.atZone(ZoneId.systemDefault()))
            .map(ZonedDateTime::toInstant)
            .orElseThrow();
    Clock clock = Clock.fixed(cronTime.minusMillis(5), ZoneOffset.UTC);
    timer = new LogPurgeTimer(jobLogStore, singletonLeaseService, clock);
    timer.init(scheduledExecutor, 7, parsedCron());
    timer.run();

    var order = inOrder(scheduledExecutor);
    order
        .verify(scheduledExecutor)
        .schedule(any(Runnable.class), eq(5L), eq(TimeUnit.MILLISECONDS));
    order
        .verify(scheduledExecutor)
        .schedule(any(Runnable.class), longThat(delay -> delay > 5), eq(TimeUnit.MILLISECONDS));
  }

  @Test
  void stopCancelsPlanAndPreventsPurge() {
    var handle = mock(ScheduledFuture.class);
    when(scheduledExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
        .thenAnswer(call -> handle);
    timer.init(scheduledExecutor, 7, parsedCron());
    timer.stop();
    timer.run();
    verify(handle).cancel(false);
    verify(singletonLeaseService, never()).tryAcquire(any(), any());
    verify(scheduledExecutor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void initAfterStopDoesNotSchedule() {
    timer.stop();
    timer.init(scheduledExecutor, 7, parsedCron());
    verify(scheduledExecutor, never())
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringRunPreventsRescheduling() {
    timer.init(scheduledExecutor, 7, parsedCron());
    when(singletonLeaseService.tryAcquire(any(), any()))
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(timer));
              timer.stop();
              return Optional.empty();
            });
    timer.run();
    verify(scheduledExecutor).schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringScheduleCancelsPlan() throws InterruptedException {
    TimerStopAssertions.assertStopDuringSchedule(
        scheduledExecutor, () -> timer.init(scheduledExecutor, 7, parsedCron()), timer::stop);
  }
}
