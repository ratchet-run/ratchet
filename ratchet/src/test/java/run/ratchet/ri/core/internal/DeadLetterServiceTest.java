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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.JobPriority;
import run.ratchet.api.event.JobDlqEvent;
import run.ratchet.api.event.JobExecutionTimedOutEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.event.JobSignalTimedOutEvent;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.ri.core.internal.DurableTerminalEvents.PreparedDlqEvents;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class DeadLetterServiceTest {

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));
  private static final String DAILY_CRON = "0 0 2 * * ?";

  @Mock private JobBulkStore jobBulkStore;
  @Mock private JobTerminalStore jobTerminalStore;
  @Mock private SingletonLeaseService singletonLeaseService;
  @Mock private InternalEventPublisher eventPublisher;
  @Mock private ErrorSanitizer errorSanitizer;
  @Mock private TransactionSynchronizationRegistry txRegistry;
  @Mock private ScheduledExecutorService scheduledExecutor;
  @Mock private LockStore lockStore;

  private DeadLetterService service;

  @BeforeEach
  void setUp() {
    lenient().when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);
    service =
        new DeadLetterService(
            jobBulkStore,
            jobTerminalStore,
            singletonLeaseService,
            eventPublisher,
            errorSanitizer,
            FIXED_CLOCK,
            new JakartaAfterCommitRegistrar(txRegistry));
  }

  @Test
  void recordDlqTransitionPublishesWithoutRepeatingTheTerminalMutation() {
    JobEntity job = jobWithAttempts(2);
    RuntimeException cause = new RuntimeException("boom");
    when(errorSanitizer.sanitize(cause)).thenReturn("safe error");
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);

    service.recordDlqTransition(job, cause);

    verify(jobTerminalStore, never())
        .markJobFailedTerminal(eq(job.getId()), any(), anyInt(), eq(0L));
    verify(eventPublisher).publish(any(JobDlqEvent.class));
    verify(eventPublisher, never()).publish(any(JobFailedEvent.class));
  }

  @Test
  void preparedBatchDlqPublishesWithoutDurableEvents() {
    JobEntity job = jobWithAttempts(2);
    job.setLastError("prepared terminal error");
    JobDlqEvent dlq = service.prepareDlqEvent(job, null);
    JobFailedEvent failed =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            dlq.getErrorMessage(),
            job.getAttempts());
    job.setLastError(null);

    service.recordPreparedDlqTransitionAfterCommit(
        job, new PreparedDlqEvents(List.of(failed), dlq));

    assertEquals("prepared terminal error", job.getLastError());
    ArgumentCaptor<Object> events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(2)).publish(events.capture());
    assertEquals(List.of(failed, dlq), events.getAllValues());
    verify(jobTerminalStore, never())
        .markJobFailedTerminal(eq(job.getId()), any(), anyInt(), eq(0L));
  }

  @Test
  void recordDlqTransitionPublishesTheExactPersistedTerminalError() {
    JobEntity job = jobWithAttempts(2);
    job.setLastError("exact persisted terminal error");
    RuntimeException cause = new RuntimeException("raw secret");
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);

    service.recordDlqTransition(job, cause);

    verify(errorSanitizer, never()).sanitize(any());
    ArgumentCaptor<JobDlqEvent> event = ArgumentCaptor.forClass(JobDlqEvent.class);
    verify(eventPublisher).publish(event.capture());
    assertEquals("exact persisted terminal error", event.getValue().getErrorMessage());
  }

  @Test
  void recordDlqTransitionUsesAnIndependentTransaction() throws NoSuchMethodException {
    Transactional transactional =
        DeadLetterService.class
            .getMethod("recordDlqTransition", JobEntity.class, Throwable.class)
            .getAnnotation(Transactional.class);

    assertNotNull(transactional);
    assertEquals(Transactional.TxType.REQUIRES_NEW, transactional.value());
  }

  @Test
  void timeoutDlqSequenceRequiresTheCallersTransaction() throws NoSuchMethodException {
    Transactional transactional =
        DeadLetterService.class
            .getMethod(
                "recordDlqTransitionInCurrentTransaction",
                JobEntity.class,
                Throwable.class,
                List.class)
            .getAnnotation(Transactional.class);

    assertNotNull(transactional);
    assertEquals(Transactional.TxType.MANDATORY, transactional.value());
  }

  @Test
  void terminalHardTimeoutPublishesOneOrderedSequenceAfterTheAmbientTransactionCommits() {
    JobEntity job = jobWithAttempts(2);
    job.setLastError("Hard timeout exceeded (30s)");
    Instant timestamp = FIXED_NOW.minusSeconds(1);
    JobExecutionTimedOutEvent timedOut =
        new JobExecutionTimedOutEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            Duration.ofSeconds(30),
            Duration.ofSeconds(31),
            2);
    JobFailedEvent failed =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            timestamp,
            job.getLastError(),
            2);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronization =
        ArgumentCaptor.forClass(Synchronization.class);

    service.recordDlqTransitionInCurrentTransaction(
        job, new RuntimeException(), List.of(timedOut, failed));

    verify(txRegistry).registerInterposedSynchronization(synchronization.capture());
    verify(eventPublisher, never()).publish(any());
    synchronization.getValue().afterCompletion(Status.STATUS_COMMITTED);

    ArgumentCaptor<Object> events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(3)).publish(events.capture());
    assertEquals(List.of(timedOut, failed), events.getAllValues().subList(0, 2));
    assertTrue(events.getAllValues().get(2) instanceof JobDlqEvent);
  }

  @Test
  void terminalSignalTimeoutSuppressesTheWholeSequenceWhenTheAmbientTransactionRollsBack() {
    JobEntity job = jobWithAttempts(1);
    job.setLastError("Signal timeout exceeded for key: approval");
    JobSignalTimedOutEvent timedOut =
        new JobSignalTimedOutEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            "approval",
            Duration.ofSeconds(30));
    JobFailedEvent failed =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            job.getLastError(),
            1);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronization =
        ArgumentCaptor.forClass(Synchronization.class);

    service.recordDlqTransitionInCurrentTransaction(
        job, new RuntimeException(), List.of(timedOut, failed));
    verify(txRegistry).registerInterposedSynchronization(synchronization.capture());

    synchronization.getValue().afterCompletion(Status.STATUS_ROLLEDBACK);

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void terminalTimeoutSuppressesTheWholeSequenceWhenAfterCommitRegistrationFails() {
    JobEntity job = jobWithAttempts(1);
    job.setLastError("Hard timeout exceeded (30s)");
    JobFailedEvent failed =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            job.getLastError(),
            1);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doThrow(new IllegalStateException("registration failed"))
        .when(txRegistry)
        .registerInterposedSynchronization(any(Synchronization.class));

    service.recordDlqTransitionInCurrentTransaction(job, new RuntimeException(), List.of(failed));

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void terminalSignalTimeoutPublishesOneOrderedSequenceAfterTheAmbientTransactionCommits() {
    JobEntity job = jobWithAttempts(1);
    job.setLastError("Signal timeout exceeded for key: approval");
    JobSignalTimedOutEvent timedOut =
        new JobSignalTimedOutEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            "approval",
            Duration.ofSeconds(30));
    JobFailedEvent failed =
        new JobFailedEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            FIXED_NOW,
            job.getLastError(),
            1);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronization =
        ArgumentCaptor.forClass(Synchronization.class);

    service.recordDlqTransitionInCurrentTransaction(
        job, new RuntimeException(), List.of(timedOut, failed));
    verify(txRegistry).registerInterposedSynchronization(synchronization.capture());

    synchronization.getValue().afterCompletion(Status.STATUS_COMMITTED);

    ArgumentCaptor<Object> events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(3)).publish(events.capture());
    assertEquals(List.of(timedOut, failed), events.getAllValues().subList(0, 2));
    assertTrue(events.getAllValues().get(2) instanceof JobDlqEvent);
  }

  @Test
  void purgeUsesFixedClockCutoff() {
    service.init(scheduledExecutor, 7, parsedCron());
    when(singletonLeaseService.tryAcquire(eq("dlqPurger"), any(Duration.class)))
        .thenReturn(acquiredLease());

    service.purge();

    verify(jobBulkStore).deleteDlqOlderThan(FIXED_NOW.minus(Duration.ofDays(7)));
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
          new DeadLetterService(
              jobBulkStore,
              jobTerminalStore,
              singletonLeaseService,
              eventPublisher,
              errorSanitizer,
              Clock.fixed(now, ZoneOffset.UTC),
              new JakartaAfterCommitRegistrar(txRegistry));
      service.init(scheduledExecutor, 7, cron);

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

    service.init(scheduledExecutor, 7, cron);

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
  void runDoesNotPropagateWhenRescheduleIsRejectedDuringShutdown() {
    when(singletonLeaseService.tryAcquire(eq("dlqPurger"), any(Duration.class)))
        .thenReturn(Optional.empty());
    service.init(scheduledExecutor, 7, parsedCron());

    reset(scheduledExecutor);
    when(scheduledExecutor.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
        .thenThrow(new RejectedExecutionException("executor stopping"));

    assertDoesNotThrow(service::run);
  }

  private static JobEntity jobWithAttempts(int attempts) {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setBusinessKey("business-key");
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.HIGH);
    job.setPickedBy("node-1");
    job.setAttempts(attempts);
    return job;
  }

  private static Cron parsedCron() {
    return CRON_PARSER.parse(DAILY_CRON);
  }

  private Optional<SingletonLease> acquiredLease() {
    return Optional.of(new SingletonLease(lockStore, "dlqPurger", "node-1"));
  }

  @Test
  void runShortlyBeforeItsTimeDoesNotPlanThatTimeAgain() {
    Instant cronTime =
        ExecutionTime.forCron(parsedCron())
            .nextExecution(FIXED_NOW.atZone(ZoneId.systemDefault()))
            .map(ZonedDateTime::toInstant)
            .orElseThrow();
    Clock clock = Clock.fixed(cronTime.minusMillis(5), ZoneOffset.UTC);
    service =
        new DeadLetterService(
            jobBulkStore,
            jobTerminalStore,
            singletonLeaseService,
            eventPublisher,
            errorSanitizer,
            clock,
            new JakartaAfterCommitRegistrar(txRegistry));
    service.init(scheduledExecutor, 7, parsedCron());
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
  void stopCancelsPlanAndPreventsPurge() {
    var handle = mock(ScheduledFuture.class);
    when(scheduledExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
        .thenAnswer(call -> handle);
    service.init(scheduledExecutor, 7, parsedCron());
    service.stop();
    service.run();
    verify(handle).cancel(false);
    verify(singletonLeaseService, never()).tryAcquire(any(), any());
    verify(scheduledExecutor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
  }

  @Test
  void initAfterStopDoesNotSchedule() {
    service.stop();
    service.init(scheduledExecutor, 7, parsedCron());
    verify(scheduledExecutor, never())
        .schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringRunPreventsRescheduling() {
    service.init(scheduledExecutor, 7, parsedCron());
    when(singletonLeaseService.tryAcquire(any(), any()))
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(service));
              service.stop();
              return Optional.empty();
            });
    service.run();
    verify(scheduledExecutor).schedule(any(Runnable.class), any(Long.class), any(TimeUnit.class));
  }

  @Test
  void stopDuringScheduleCancelsPlan() throws InterruptedException {
    TimerStopAssertions.assertStopDuringSchedule(
        scheduledExecutor, () -> service.init(scheduledExecutor, 7, parsedCron()), service::stop);
  }
}
