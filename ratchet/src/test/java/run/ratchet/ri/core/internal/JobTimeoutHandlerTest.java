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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logging.MDC;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.SerializableBiConsumer;
import run.ratchet.api.event.JobCallbackFailedEvent;
import run.ratchet.api.event.JobExecutionTimedOutEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobSignalTimedOutEvent;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.SignalTimeoutException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.api.internal.ExecutorProviderClosedException;
import run.ratchet.ri.cdi.DefaultRetryPolicy;
import run.ratchet.ri.core.JBossLoggingJobLogger;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.ri.core.internal.PostExecutionHandler.TerminalTimeoutTransition;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.store.dto.JobCompletionPlan.BatchAssociationChanged;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.tck.api.ManualScheduler;

@ExtendWith(MockitoExtension.class)
class JobTimeoutHandlerTest {

  private static final UUID JOB_ID = new UUID(0L, 42L);
  private static final long TIMEOUT_SEC = 30L;

  @Mock private JobCrudStore jobCrudStore;
  @Mock private JobRetryStore jobRetryStore;
  @Mock private JobBatchStatusStore jobBatchStatusStore;
  @Mock private PostExecutionHandler lifecycleFacade;
  @Mock private MetricsCollector metricsCollector;
  @Mock private SignalStore signalStore;
  @Mock private InternalEventPublisher eventPublisher;
  @Mock private TransactionSynchronizationRegistry txRegistry;
  @Mock private ErrorSanitizer errorSanitizer;

  @Mock private PreExecutionValidator validationFacade;
  @Mock private JobPayloadInvoker payloadInvoker;
  @Mock private PayloadSerializer payloadSerializer;
  @Mock private ExecutionObserver observabilityFacade;

  private JobTimeoutHandler handler;
  private TerminalTimeoutTransition terminalTimeoutTransition;

  private JobTimeoutHandler handlerWithGrace(long grace) {
    return new JobTimeoutHandler(
        new JakartaAfterCommitRegistrar(null),
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        Clock.systemUTC(),
        eventPublisher,
        signalStore,
        metricsCollector,
        500,
        grace,
        null,
        null,
        null,
        120);
  }

  @Test
  void timeoutHandlesCancelEveryScheduledTask() {
    ScheduledFuture<?> soft = mock(ScheduledFuture.class);
    ScheduledFuture<?> request = mock(ScheduledFuture.class);
    ScheduledFuture<?> hard = mock(ScheduledFuture.class);
    new JobTimeoutHandler.TimeoutHandles(soft, request, hard, null, () -> {}).cancel();
    verify(soft).cancel(false);
    verify(request).cancel(false);
    verify(hard).cancel(false);
    assertDoesNotThrow(
        () -> new JobTimeoutHandler.TimeoutHandles(null, null, null, null, () -> {}).cancel());
  }

  @Test
  void handedBackTimeoutKeepsHardTaskWhenHandlesAreCancelled() {
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    assertTrue(attempt.handBackTimeoutToWatchdog());
    ScheduledFuture<?> soft = mock(ScheduledFuture.class);
    ScheduledFuture<?> request = mock(ScheduledFuture.class);
    ScheduledFuture<?> hard = mock(ScheduledFuture.class);

    new JobTimeoutHandler.TimeoutHandles(soft, request, hard, attempt, () -> {}).cancel();

    verify(soft).cancel(false);
    verify(request).cancel(false);
    verify(hard, never()).cancel(anyBoolean());
  }

  @Test
  void workerOwnedTimeoutCancelsAllHandles() {
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    ScheduledFuture<?> soft = mock(ScheduledFuture.class);
    ScheduledFuture<?> request = mock(ScheduledFuture.class);
    ScheduledFuture<?> hard = mock(ScheduledFuture.class);

    new JobTimeoutHandler.TimeoutHandles(soft, request, hard, attempt, () -> {}).cancel();

    verify(soft).cancel(false);
    verify(request).cancel(false);
    verify(hard).cancel(false);
  }

  @Test
  void handedBackTimeoutSurvivesCancelAndReschedulesWithoutSecondCharge() {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(3);
    job.setClaimSeq(7L);
    job.setPickedBy("node-1");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 3, true)))
        .thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 7L, "node-1");

    hardTaskAfterHandlesCancel(attempt, true).run();

    verify(jobRetryStore).retryClaim(retryRequest(7L, 3, true));
  }

  @Test
  void handedBackTimeoutChargesAnUnchargedClaim() {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(2);
    job.setClaimSeq(7L);
    job.setPickedBy("node-1");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 7L, "node-1");

    hardTaskAfterHandlesCancel(attempt, true).run();

    verify(jobRetryStore).retryClaim(retryRequest(7L, 2));
  }

  @Test
  void cancelledTimeoutWithoutHandbackDoesNotFire() {
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 7L, "node-1");

    hardTaskAfterHandlesCancel(attempt, false).run();

    verify(jobCrudStore, never()).findById(any());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  private Runnable hardTaskAfterHandlesCancel(Attempt attempt, boolean handBack) {
    // Advance scheduled tasks explicitly; FutureTask preserves cancellation before the deadline.
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    List<FutureTask<Void>> tasks = new ArrayList<>();
    when(scheduler.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.SECONDS)))
        .thenAnswer(
            invocation -> {
              FutureTask<Void> task =
                  new FutureTask<>(invocation.getArgument(0, Runnable.class), null);
              tasks.add(task);
              ScheduledFuture<?> scheduled = mock(ScheduledFuture.class);
              lenient().when(scheduled.cancel(false)).thenAnswer(ignored -> task.cancel(false));
              return scheduled;
            });
    Future<?> future = mock(Future.class);
    // Without a handback the cancelled task never reads the worker's future.
    lenient().when(future.isDone()).thenReturn(true);
    var handles =
        handler.scheduleTimeoutMonitoring(attempt, future, scheduler, attempt.executionStartTime());
    assertTrue(attempt.holdTimeoutForWorker());
    if (handBack) {
      assertTrue(attempt.handBackTimeoutToWatchdog());
    }

    handles.cancel();

    FutureTask<Void> hard = tasks.get(tasks.size() - 1);
    assertEquals(!handBack, hard.isCancelled());
    return () -> {
      hard.run();
      if (handBack) {
        assertDoesNotThrow(() -> hard.get());
      }
    };
  }

  @Test
  void hardTimeoutOfSingleJobLeavesItsDurationUnchanged() {
    JobEntity job = jobWithMaxRetries(0);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(lifecycleFacade)
        .completeTimeoutFailure(eq(job), eq(JobStatus.RUNNING), eq(false), any(), any());
    assertNull(job.getExecutionDurationMs());
  }

  @Test
  void hardTimeoutOfCancelledBatchChildIsTerminal() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = jobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.CANCELED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    assertEquals(TIMEOUT_SEC * 1000L, job.getExecutionDurationMs());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeTimeoutFailure(eq(job), eq(JobStatus.RUNNING), eq(false), any(), any(), eq(true));
  }

  @Test
  void hardTimeoutOfPendingBatchChildRetries() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = jobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING);
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    var order = inOrder(jobCrudStore, jobRetryStore);
    order.verify(jobCrudStore).getJobStatus(parentId);
    order.verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    Mockito.verifyNoInteractions(jobBatchStatusStore);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void hardTimeoutOfPausedBatchChildRetries() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = jobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PAUSED);
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    var order = inOrder(jobCrudStore, jobRetryStore);
    order.verify(jobCrudStore).getJobStatus(parentId);
    order.verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    Mockito.verifyNoInteractions(jobBatchStatusStore);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void hardTimeoutLeavesAnAtomicRetryOwedWhenParentCheckIsTransient() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = jobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING);
    when(jobRetryStore.retryClaim(retryRequest(0L, 0)))
        .thenThrow(new RatchetTransientStoreException("parent lock unavailable"));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1"));

    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    Mockito.verifyNoInteractions(jobBatchStatusStore);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertEquals(0, job.getAttempts());
  }

  @Test
  void hardTimeoutFinalizesWhenAtomicRetryFindsAClosedParent() {
    UUID parentId = UUID.randomUUID();
    UUID closedParent = UUID.randomUUID();
    JobEntity job = jobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING);
    when(jobRetryStore.retryClaim(retryRequest(0L, 0)))
        .thenReturn(ClaimRetryResult.parentClosed(closedParent, JobStatus.CANCELED));
    List<Integer> attemptsAtFailureWrite = new ArrayList<>();
    List<UUID> parentsAtFailureWrite = new ArrayList<>();
    when(lifecycleFacade.completeTimeoutFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), any(), any(), eq(true)))
        .thenAnswer(
            invocation -> {
              JobEntity child = invocation.getArgument(0);
              attemptsAtFailureWrite.add(child.getAttempts());
              parentsAtFailureWrite.add(child.getDependsOn());
              return true;
            });

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    Mockito.verifyNoInteractions(jobBatchStatusStore);
    verify(lifecycleFacade)
        .completeTimeoutFailure(eq(job), eq(JobStatus.RUNNING), eq(false), any(), any(), eq(true));
    assertEquals(List.of(1), attemptsAtFailureWrite);
    assertEquals(List.of(closedParent), parentsAtFailureWrite);
    assertEquals(JobStatus.FAILED, job.getStatus());
    assertEquals(1, job.getAttempts());
    assertSame(job, terminalTimeoutTransition.job());
  }

  @Test
  void watchdogReplansAChangedBatchWithoutReevaluatingTheRetryPolicy() throws Exception {
    UUID original = UUID.randomUUID();
    UUID closed = UUID.randomUUID();
    UUID current = UUID.randomUUID();
    JobEntity first = jobWithMaxRetries(3, 7L);
    first.setJobType(JobExecutionType.BATCH_CHILD);
    first.setDependsOn(original);
    JobEntity fresh = jobWithMaxRetries(3, 7L);
    fresh.setJobType(JobExecutionType.BATCH_CHILD);
    fresh.setDependsOn(current);

    RetryPolicy policy = mock(RetryPolicy.class);
    when(policy.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(true);
    when(policy.getDelay(1)).thenReturn(Duration.ofSeconds(3));
    List<Runnable> afterCommit = new ArrayList<>();
    handler =
        timeoutHandlerWithPolicy(
            policy,
            Instant.EPOCH,
            action -> {
              afterCommit.add(action);
              return AfterCommitRegistrar.Result.REGISTERED;
            });
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(first), Optional.of(fresh));
    when(jobCrudStore.getJobStatus(original)).thenReturn(JobStatus.PENDING);
    when(jobCrudStore.getJobStatus(current)).thenReturn(JobStatus.PENDING);
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenReturn(
            ClaimRetryResult.parentClosed(closed, JobStatus.CANCELED), ClaimRetryResult.SCHEDULED);
    when(lifecycleFacade.completeTimeoutFailure(
            eq(first),
            eq(JobStatus.RUNNING),
            eq(false),
            any(TimeoutException.class),
            any(),
            eq(true)))
        .thenAnswer(
            call -> {
              assertEquals(closed, first.getDependsOn());
              throw new BatchAssociationChanged(JOB_ID, current);
            });

    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    AttemptWrites writes = mock(AttemptWrites.class);
    when(writes.executeTimeout(anyString(), any()))
        .thenAnswer(
            call -> {
              call.getArgument(1, Runnable.class).run();
              return true;
            });
    invokeHardTimeout(attempt, mock(Future.class), writes);
    var owed = ArgumentCaptor.forClass(Runnable.class);
    verify(writes).retryOutcome(anyString(), owed.capture());
    assertThrows(BatchAssociationChanged.class, owed.getValue()::run);
    assertTrue(afterCommit.isEmpty());

    owed.getValue().run();
    Mockito.verifyNoInteractions(eventPublisher);
    assertEquals(1, afterCommit.size());
    afterCommit.get(0).run();

    verify(jobCrudStore).getJobStatus(current);
    verify(policy).shouldRetry(eq(1), any(TimeoutException.class));
    verify(policy).getDelay(1);
    var requests = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobRetryStore, times(2)).retryClaim(requests.capture());
    assertEquals(requests.getAllValues().get(0), requests.getValue());
    assertEquals(Instant.EPOCH.plusSeconds(3), requests.getValue().scheduledTime());
    var events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(2)).publish(events.capture());
    assertInstanceOf(JobExecutionTimedOutEvent.class, events.getAllValues().get(0));
    assertInstanceOf(JobRetryingEvent.class, events.getAllValues().get(1));
  }

  @Test
  void signalTimeoutOfCancelledBatchChildIsTerminal() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.CANCELED);

    handler.processSignalTimeout(expiredWait(job), Instant.now());

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeTimeoutFailure(eq(job), eq(JobStatus.WAITING), eq(true), any(), any());
  }

  @Test
  void signalTimeoutOfPendingBatchChildRetries() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING);
    when(jobBatchStatusStore.compareAndSwapStatus(
            parentId, JobStatus.PENDING, JobStatus.PENDING, null))
        .thenReturn(true);
    when(jobRetryStore.retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4)))
        .thenReturn(true);

    handler.processSignalTimeout(expiredWait(job), Instant.now());

    var order = inOrder(jobBatchStatusStore, jobRetryStore);
    order
        .verify(jobBatchStatusStore)
        .compareAndSwapStatus(parentId, JobStatus.PENDING, JobStatus.PENDING, null);
    order
        .verify(jobRetryStore)
        .retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void signalTimeoutOfPausedBatchChildRetries() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PAUSED);
    when(jobBatchStatusStore.compareAndSwapStatus(
            parentId, JobStatus.PAUSED, JobStatus.PAUSED, null))
        .thenReturn(true);
    when(jobRetryStore.retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4)))
        .thenReturn(true);

    handler.processSignalTimeout(expiredWait(job), Instant.now());

    var order = inOrder(jobBatchStatusStore, jobRetryStore);
    order
        .verify(jobBatchStatusStore)
        .compareAndSwapStatus(parentId, JobStatus.PAUSED, JobStatus.PAUSED, null);
    order
        .verify(jobRetryStore)
        .retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void signalTimeoutDefersRetryWhenParentLockLoses() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING);

    handler.processSignalTimeout(expiredWait(job), Instant.now());

    verify(jobBatchStatusStore, times(3))
        .compareAndSwapStatus(parentId, JobStatus.PENDING, JobStatus.PENDING, null);
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertEquals(JobStatus.WAITING, job.getStatus());
    assertEquals(0, job.getAttempts());
  }

  @Test
  void signalTimeoutFinalizesWhenParentClosesDuringLock() {
    UUID parentId = UUID.randomUUID();
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCrudStore.getJobStatus(parentId))
        .thenReturn(JobStatus.PAUSED, JobStatus.PAUSED, JobStatus.CANCELED);
    when(lifecycleFacade.completeTimeoutFailure(
            eq(job), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    handler.processSignalTimeout(expiredWait(job), Instant.now());

    verify(jobBatchStatusStore)
        .compareAndSwapStatus(parentId, JobStatus.PAUSED, JobStatus.PAUSED, null);
    verify(jobCrudStore, times(3)).getJobStatus(parentId);
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeTimeoutFailure(eq(job), eq(JobStatus.WAITING), eq(true), any(), any());
    assertEquals(JobStatus.FAILED, job.getStatus());
    assertSame(job, terminalTimeoutTransition.job());
  }

  @Test
  void handedBackTimeoutTransitionsEvenWhenWorkerFutureIsDone() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.markBodyStarted());
    assertTrue(attempt.claimTimeoutForWorker());
    assertTrue(attempt.handBackTimeoutToWatchdog());
    Future<?> future = mock(Future.class);
    when(future.isDone()).thenReturn(true);

    invokeHardTimeout(attempt, future);

    verify(future).cancel(true);
    verify(jobCrudStore, never()).getJobStatus(any());
    verify(jobCrudStore).findById(JOB_ID);
    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    verify(lifecycleFacade)
        .handleTimeoutTransition(any(TimeoutException.class), eq(false), any(Supplier.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertFalse(attempt.isTimeoutHandedBack());
  }

  @Test
  void finishedBodyTimeoutCancelsWithoutInterrupt() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.markBodyStarted());
    assertTrue(attempt.claimTimeoutForWorker());
    assertTrue(attempt.handBackTimeoutToWatchdog());
    Future<?> future = mock(Future.class);
    attempt.markBodyFinished();

    invokeHardTimeout(attempt, future);

    verify(future).cancel(false);
    verify(jobCrudStore, never()).getJobStatus(any());
    verify(jobCrudStore).findById(JOB_ID);
    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    verify(lifecycleFacade)
        .handleTimeoutTransition(any(TimeoutException.class), eq(false), any(Supplier.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertFalse(attempt.isTimeoutHandedBack());
  }

  @Test
  void completedWorkerOwnedTimeoutDoesNotTransition() throws Exception {
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    Future<?> future = mock(Future.class);
    when(future.isDone()).thenReturn(true);

    invokeHardTimeout(attempt, future);

    verify(future, never()).cancel(anyBoolean());
    Mockito.verifyNoInteractions(jobCrudStore, jobRetryStore, jobBatchStatusStore, lifecycleFacade);
    assertFalse(attempt.isTimeoutHandedBack());
  }

  @Test
  void runningWorkerOwnedTimeoutRecordsThatWatchdogPassed() throws Exception {
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    Future<?> future = mock(Future.class);

    invokeHardTimeout(attempt, future);

    verify(future, never()).cancel(anyBoolean());
    Mockito.verifyNoInteractions(jobCrudStore, jobRetryStore, jobBatchStatusStore, lifecycleFacade);
    assertFalse(attempt.handBackTimeoutToWatchdog());
  }

  @Test
  void watchdogFlushesAfterClaimAndInterruptBeforeTransition() throws Exception {
    assertWatchdogFlush(false);
  }

  @Test
  void throwingCheckpointHookDoesNotStopTimeoutTransition() throws Exception {
    assertWatchdogFlush(true);
  }

  private void assertWatchdogFlush(boolean throwing) throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.markBodyStarted());
    Runnable hook = mock(Runnable.class);
    doAnswer(
            call -> {
              assertTrue(attempt.isSuperseded());
              assertFalse(attempt.claimTimeoutForWorker());
              if (throwing) throw new AssertionError("checkpoint store failed");
              return null;
            })
        .when(hook)
        .run();
    attempt.attachStateFlush(hook);
    Future<?> future = mock(Future.class);
    invokeHardTimeout(attempt, future);
    var order = inOrder(future, hook, jobCrudStore, jobRetryStore);
    order.verify(future).cancel(true);
    order.verify(hook).run();
    order.verify(jobCrudStore).findById(JOB_ID);
    order.verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
  }

  private void invokeHardTimeout(Attempt attempt, Future<?> future) throws Exception {
    invokeHardTimeout(attempt, future, null);
  }

  private void invokeHardTimeout(Attempt attempt, Future<?> future, AttemptWrites retries)
      throws Exception {
    Method method =
        JobTimeoutHandler.class.getDeclaredMethod(
            "handleHardTimeoutById", Attempt.class, Future.class, AttemptWrites.class);
    method.setAccessible(true);
    method.invoke(handler, attempt, future, retries);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void hardTimeoutFirstTryRunsOnReleaseThreadAndKeepsMarkerUntilFinished(boolean handedBack)
      throws Exception {
    ScheduledThreadPoolExecutor releases = new ScheduledThreadPoolExecutor(1);
    ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1);
    AtomicReference<Thread> flushThread = new AtomicReference<>();
    AtomicReference<Thread> transitionThread = new AtomicReference<>();
    CountDownLatch occupied = new CountDownLatch(1);
    CountDownLatch free = new CountDownLatch(1);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch complete = new CountDownLatch(1);
    Thread caller = Thread.currentThread();
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    assertTrue(attempt.markBodyStarted());
    if (handedBack) {
      assertTrue(attempt.claimTimeoutForWorker());
      assertTrue(attempt.handBackTimeoutToWatchdog());
    }
    Future<?> future = mock(Future.class);
    if (handedBack) when(future.isDone()).thenReturn(true);
    doAnswer(
            call -> {
              assertTrue(handler.isWatchdogCancelled(JOB_ID));
              return true;
            })
        .when(future)
        .cancel(true);
    attempt.attachStateFlush(
        () -> {
          flushThread.set(Thread.currentThread());
          assertTrue(handler.isWatchdogCancelled(JOB_ID));
        });
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(jobWithMaxRetries(3, 7L)));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            call -> {
              transitionThread.set(Thread.currentThread());
              assertTrue(handler.isWatchdogCancelled(JOB_ID));
              entered.countDown();
              assertTrue(complete.await(5, TimeUnit.SECONDS));
              return ClaimRetryResult.SCHEDULED;
            });
    try {
      releases.execute(
          () -> {
            occupied.countDown();
            awaitTimeoutLatch(free);
          });
      assertTrue(occupied.await(5, TimeUnit.SECONDS));
      timers
          .submit(
              () -> {
                invokeHardTimeout(
                    attempt, future, new AttemptWrites(2, jobRetryStore, () -> releases, null));
                return null;
              })
          .get(1, TimeUnit.SECONDS);
      assertTrue(attempt.isSuperseded());
      verify(future).cancel(true);
      assertTrue(handler.isWatchdogCancelled(JOB_ID));
      verify(jobCrudStore, never()).findById(any());
      assertEquals(1, releases.getQueue().size());
      free.countDown();
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertNotNull(flushThread.get());
      assertSame(flushThread.get(), transitionThread.get());
      assertFalse(flushThread.get() == caller);
      assertFalse(
          flushThread.get() == timers.submit(Thread::currentThread).get(1, TimeUnit.SECONDS));
      assertTrue(handler.isWatchdogCancelled(JOB_ID));
      complete.countDown();
      releases.submit(() -> {}).get(5, TimeUnit.SECONDS);
      assertFalse(handler.isWatchdogCancelled(JOB_ID));
      verify(jobRetryStore).retryClaim(retryRequest(7L, 0));
    } finally {
      free.countDown();
      complete.countDown();
      releases.shutdownNow();
      timers.shutdownNow();
      assertTrue(releases.awaitTermination(5, TimeUnit.SECONDS));
      assertTrue(timers.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void overlappingClaimsShareTheWatchdogMarkerAndRevokeIndependently() {
    var timers = new ManualScheduler(Instant.EPOCH);
    var firstWrites = new ManualScheduler(Instant.EPOCH);
    var secondWrites = new ManualScheduler(Instant.EPOCH);
    Attempt first = handler.newAttempt(JOB_ID, 10, Instant.EPOCH, 0, 7, "node-1");
    Attempt second = handler.newAttempt(JOB_ID, 20, Instant.EPOCH, 0, 8, "node-1");
    var firstHandles =
        handler.scheduleTimeoutMonitoring(
            first,
            mock(Future.class),
            timers,
            Instant.EPOCH,
            new AttemptWrites(1, jobRetryStore, () -> firstWrites, null));
    var secondHandles =
        handler.scheduleTimeoutMonitoring(
            second,
            mock(Future.class),
            timers,
            Instant.EPOCH,
            new AttemptWrites(1, jobRetryStore, () -> secondWrites, null));
    List<Boolean> markerAtStoreRead = new ArrayList<>();
    when(jobCrudStore.findById(JOB_ID))
        .thenAnswer(
            call -> {
              markerAtStoreRead.add(handler.isWatchdogCancelled(JOB_ID));
              return Optional.empty();
            });

    timers.advance(Duration.ofSeconds(10));
    assertTrue(handler.isWatchdogCancelled(second.jobId()));
    assertTrue(first.isRevoked());
    assertFalse(second.isRevoked());
    firstHandles.cancel();
    assertEquals(List.of(second), handler.localAttemptsStartedBefore(Instant.MAX));

    timers.advance(Duration.ofSeconds(10));
    assertTrue(second.isRevoked());
    assertTrue(handler.isWatchdogCancelled(JOB_ID));
    firstWrites.advance(Duration.ZERO);
    // Either watchdog's first transition clears the one marker for the UUID.
    assertFalse(handler.isWatchdogCancelled(JOB_ID));
    secondWrites.advance(Duration.ZERO);
    assertEquals(List.of(true, false), markerAtStoreRead);
    secondHandles.cancel();
    assertTrue(handler.localAttemptsStartedBefore(Instant.MAX).isEmpty());
  }

  private static void awaitTimeoutLatch(CountDownLatch latch) {
    try {
      assertTrue(latch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void stoppingReleaseExecutorSkipsHardTimeoutStoreWrites(boolean closedSupplier) throws Exception {
    ScheduledThreadPoolExecutor releases = new ScheduledThreadPoolExecutor(1);
    releases.shutdown();
    Supplier<ScheduledExecutorService> supplier =
        () -> {
          if (closedSupplier) throw new ExecutorProviderClosedException("closed");
          return releases;
        };
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    Runnable flush = mock(Runnable.class);
    attempt.attachStateFlush(flush);
    Logger logger = Logger.getLogger(JobTimeoutHandler.class.getName());
    List<LogRecord> records = new ArrayList<>();
    Handler capture =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getMessage().startsWith("This node is stopping;")) records.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Level previous = logger.getLevel();
    boolean previousParents = logger.getUseParentHandlers();
    logger.setLevel(Level.ALL);
    logger.setUseParentHandlers(false);
    logger.addHandler(capture);
    try {
      invokeHardTimeout(
          attempt, mock(Future.class), new AttemptWrites(2, jobRetryStore, supplier, null));
      assertEquals(1, records.size());
      assertEquals(Level.INFO.intValue(), records.get(0).getLevel().intValue());
      assertEquals(
          "This node is stopping; hard-timeout transition for job "
              + JOB_ID
              + " left to shutdown reset or orphan recovery",
          records.get(0).getMessage());
    } finally {
      logger.removeHandler(capture);
      logger.setLevel(previous);
      logger.setUseParentHandlers(previousParents);
    }
    verify(flush, never()).run();
    verify(jobCrudStore, never()).findById(any());
    assertFalse(handler.isWatchdogCancelled(JOB_ID));
  }

  @Test
  void unavailableReleaseExecutorRunsHardTimeoutInline() throws Exception {
    Thread caller = Thread.currentThread();
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    attempt.attachStateFlush(() -> assertSame(caller, Thread.currentThread()));
    when(jobCrudStore.findById(JOB_ID))
        .thenAnswer(
            call -> {
              assertSame(caller, Thread.currentThread());
              assertTrue(handler.isWatchdogCancelled(JOB_ID));
              return Optional.empty();
            });
    invokeHardTimeout(
        attempt,
        mock(Future.class),
        new AttemptWrites(
            2,
            jobRetryStore,
            () -> {
              throw new IllegalStateException("unavailable");
            },
            null));
    verify(jobCrudStore).findById(JOB_ID);
    assertFalse(handler.isWatchdogCancelled(JOB_ID));
  }

  @Test
  void graceSchedulesRequestBeforeHardTimeoutWithoutInterrupting() {
    handler = handlerWithGrace(3L);
    Attempt attempt = handler.newAttempt(JOB_ID, 10, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.markBodyStarted());
    Future<?> future = mock(Future.class);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    handler.scheduleTimeoutMonitoring(attempt, future, scheduler, attempt.executionStartTime());
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    ArgumentCaptor<Long> delays = ArgumentCaptor.forClass(Long.class);
    verify(scheduler, times(3)).schedule(tasks.capture(), delays.capture(), eq(TimeUnit.SECONDS));
    assertEquals(List.of(8L, 7L, 10L), delays.getAllValues());
    tasks.getAllValues().get(1).run();
    assertTrue(attempt.isCancellationRequested());
    verify(future, never()).cancel(anyBoolean());
    tasks.getAllValues().get(2).run();
    verify(future).cancel(true);
  }

  @Test
  void zeroGraceSetsFlagBeforeInterruptAndSchedulesNoEarlyRequest() {
    handler = handlerWithGrace(0L);
    Attempt attempt = handler.newAttempt(JOB_ID, 10, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.markBodyStarted());
    Future<?> future = mock(Future.class);
    AtomicBoolean flagAtInterrupt = new AtomicBoolean();
    when(future.cancel(true))
        .thenAnswer(
            invocation -> {
              flagAtInterrupt.set(attempt.isCancellationRequested());
              return true;
            });
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    JobTimeoutHandler.TimeoutHandles handles =
        handler.scheduleTimeoutMonitoring(attempt, future, scheduler, attempt.executionStartTime());
    assertNull(handles.cancellationRequest());
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(scheduler, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));
    tasks.getAllValues().get(1).run();
    assertTrue(flagAtInterrupt.get());
    verify(future).cancel(true);
  }

  @Test
  void graceAtOrAboveTimeoutDoesNotScheduleEarlyRequest() {
    for (long grace : List.of(10L, 11L)) {
      handler = handlerWithGrace(grace);
      Attempt attempt = handler.newAttempt(JOB_ID, 10, Instant.now(), 0, 0L, "node-1");
      ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
      assertNull(
          handler
              .scheduleTimeoutMonitoring(
                  attempt, mock(Future.class), scheduler, attempt.executionStartTime())
              .cancellationRequest());
      verify(scheduler, times(2)).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.SECONDS));
    }
  }

  @Test
  void attemptsHaveIndependentFlagsAndEffectiveDeadlines() {
    Instant start = Instant.parse("2026-10-01T12:00:00Z");
    Attempt first = handler.newAttempt(JOB_ID, 10, start, 0, 0L, "node-1");
    Attempt retry = handler.newAttempt(JOB_ID, 10, start, 0, 0L, "node-1");
    first.requestCancellation();
    assertTrue(first.isCancellationRequested());
    assertFalse(retry.isCancellationRequested());
    assertEquals(start.plusSeconds(10), first.deadline());
    assertEquals(
        start.plusSeconds(60), handler.newAttempt(JOB_ID, 0, start, 0, 0L, "node-1").deadline());
    assertEquals(
        start.plusSeconds(60), handler.newAttempt(JOB_ID, -1, start, 0, 0L, "node-1").deadline());
  }

  @Test
  void workerClaimPreventsHardInterruptAndTransition() {
    Attempt attempt = handler.newAttempt(JOB_ID, 10, Instant.now(), 0, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    Future<?> future = mock(Future.class);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    handler.scheduleTimeoutMonitoring(attempt, future, scheduler, attempt.executionStartTime());
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(scheduler, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));
    tasks.getAllValues().get(1).run();
    verify(future, never()).cancel(anyBoolean());
    verify(jobCrudStore, never()).findById(any(UUID.class));
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void cooperativeTimeoutUsesHardTimeoutRetryTransition() {
    handler = handlerWithGrace(3L);
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    attempt.requestCancellation();
    assertTrue(attempt.claimTimeoutForWorker());
    handler.processCooperativeTimeout(attempt);
    verify(jobRetryStore).retryClaim(retryRequest(7L, 0));
    verify(eventPublisher).publish(any(JobExecutionTimedOutEvent.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void trackedTimeoutRetryPassesAuditInTheClaimTransaction(boolean accepted) {
    var job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    var auditRetry =
        mock(JobRetryStore.class, Mockito.withSettings().extraInterfaces(JobAuditStore.class));
    var request = ArgumentCaptor.forClass(ClaimRetry.class);
    when(lifecycleFacade.retryClaimInCurrentTransaction(eq(auditRetry), request.capture()))
        .thenReturn(accepted ? ClaimRetryResult.SCHEDULED : ClaimRetryResult.SUPERSEDED);
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    var clock = Clock.fixed(now, ZoneOffset.UTC);
    var attempt = handler.newAttempt(JOB_ID, 30, now.minusSeconds(30), 0, 7L, "node-1");
    var auditId = UUID.randomUUID();
    var audit = mock(ClaimExecutionAuditStore.class);
    var claim =
        new AttemptHistory.Claim(auditId, JOB_ID, 7L, "node-1", 1, now.minusSeconds(30), clock);
    beginTrackedHistory(attempt, claim, audit);
    var services =
        new AttemptTimeout.Services(
            jobCrudStore,
            auditRetry,
            lifecycleFacade,
            new DefaultRetryPolicy(),
            ex -> false,
            clock,
            null);

    attempt.outcome().timeout(attempt).settle(services, handler, Duration.ofSeconds(30), false);

    var history = request.getValue().failedExecution();
    assertEquals(auditId, history.id());
    assertEquals(7L, request.getValue().claimSeq());
    assertTrue(history.existingClaimOnly());
    var execution = attempt.history.execution();
    assertEquals(
        accepted ? ExecutionStatus.FAILED : ExecutionStatus.RUNNING, execution.getStatus());
    if (accepted) {
      assertEquals(history.id(), execution.getId());
      assertEquals(history.endedAt(), execution.getEndedAt());
      assertEquals(history.errorClass(), execution.getErrorClass());
      assertEquals(history.errorMessage(), execution.getErrorMessage());
    }
    verify(audit, never()).finishFailedExecution(any(), anyLong());
  }

  @Test
  void supersededRetryResultDoesNotReadAgain() {
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");

    hardTaskAfterHandlesCancel(attempt, true).run();

    assertTrue(attempt.isSuperseded());
    verify(jobRetryStore).retryClaim(retryRequest(7L, 0));
    verify(jobCrudStore, never()).findByIdLatest(any());
    verify(jobCrudStore, never()).wasCanceledUnderClaim(any(), anyLong());
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void cooperativeTimeoutSupersededRetryDoesNotPublish() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher);
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    attempt.requestCancellation();
    assertTrue(attempt.claimTimeoutForWorker());

    handler.processCooperativeTimeout(attempt);
    assertTrue(attempt.isSuperseded());
    verify(jobRetryStore).retryClaim(retryRequest(7L, 0));

    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void cooperativeTimeoutOfAJobThatLeftRunning_supersedesTheAttemptWithoutWriting() {
    // A cancel before the handler reads the job makes the cooperative transition miss.
    // The handler marks the attempt superseded so the worker checks for the cancel.
    JobEntity job = jobWithMaxRetries(3);
    job.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    attempt.requestCancellation();
    assertTrue(attempt.claimTimeoutForWorker());

    handler.processCooperativeTimeout(attempt);

    assertTrue(attempt.isSuperseded());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void cooperativeRerunDoesNotRepeatACommittedRetry() {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(2);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 2)))
        .thenAnswer(
            call -> {
              job.setAttempts(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              job.setStatus(JobStatus.PENDING);
              throw new IllegalStateException("retry committed, response lost");
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 0L, "node-1");

    assertThrows(IllegalStateException.class, () -> handler.processCooperativeTimeout(attempt));
    handler.processCooperativeTimeout(attempt);

    verify(jobRetryStore).retryClaim(retryRequest(0L, 2));
    assertEquals(3, job.getAttempts());
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void handedBackRerunRetriesRolledBackRequest() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(2);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 2)))
        .thenThrow(new IllegalStateException("retry rolled back"))
        .thenAnswer(
            call -> {
              job.setAttempts(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              return ClaimRetryResult.SCHEDULED;
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 0L, "node-1");
    assertTrue(attempt.claimTimeoutForWorker());
    assertThrows(IllegalStateException.class, () -> handler.processCooperativeTimeout(attempt));
    assertTrue(attempt.handBackTimeoutToWatchdog());
    Future<?> future = mock(Future.class);
    when(future.isDone()).thenReturn(true);

    invokeHardTimeout(attempt, future);

    verify(jobRetryStore, times(2)).retryClaim(retryRequest(0L, 2));
    assertEquals(3, job.getAttempts());
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void terminalRerunReusesAttemptsAboveBaseline() {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(4);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenThrow(new IllegalStateException("completion store down"))
        .thenReturn(true);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 2, 0L, "node-1");

    assertThrows(IllegalStateException.class, () -> handler.processCooperativeTimeout(attempt));
    handler.processCooperativeTimeout(attempt);

    assertEquals(4, job.getAttempts());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, times(2))
        .completeTimeoutFailure(eq(job), eq(JobStatus.RUNNING), eq(false), any(), any());
  }

  @Test
  void uncommittedTerminalRerunCountsTheFailureOnce() {
    JobEntity firstRead = jobWithMaxRetries(3);
    firstRead.setAttempts(3);
    JobEntity secondRead = jobWithMaxRetries(3);
    secondRead.setAttempts(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(firstRead), Optional.of(secondRead));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenThrow(new IllegalStateException("completion store down"))
        .thenReturn(true);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 3, 0L, "node-1");

    assertThrows(IllegalStateException.class, () -> handler.processCooperativeTimeout(attempt));
    handler.processCooperativeTimeout(attempt);

    assertEquals(4, firstRead.getAttempts());
    assertEquals(4, secondRead.getAttempts());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, times(2))
        .completeTimeoutFailure(any(), eq(JobStatus.RUNNING), eq(false), any(), any());
  }

  @Test
  void noBaselineRerunChargesCurrentAttemptsAfterRollback() {
    JobEntity job = jobWithMaxRetries(3);
    job.setAttempts(1);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 1)))
        .thenThrow(new IllegalStateException("retry rolled back"))
        .thenAnswer(
            call -> {
              job.setAttempts(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              return ClaimRetryResult.SCHEDULED;
            });

    assertThrows(
        IllegalStateException.class,
        () -> handler.processHardTimeout(JOB_ID, 30, Duration.ofSeconds(31), 0L, "node-1"));
    assertEquals(1, job.getAttempts());
    handler.processHardTimeout(JOB_ID, 30, 0L, "node-1");

    verify(jobRetryStore, times(2)).retryClaim(retryRequest(0L, 1));
    assertEquals(2, job.getAttempts());
  }

  @Test
  void maximumDefaultTimeoutStartsAndSchedulesWithoutOverflow() {
    handler =
        new JobTimeoutHandler(
            jobCrudStore,
            jobRetryStore,
            jobBatchStatusStore,
            lifecycleFacade,
            80,
            Integer.MAX_VALUE,
            Clock.systemUTC(),
            eventPublisher,
            signalStore,
            metricsCollector,
            500);
    Attempt attempt = handler.newAttempt(JOB_ID, 0, Instant.EPOCH, 2, 0L, "node-1");
    assertEquals(Instant.EPOCH.plusSeconds(Integer.MAX_VALUE), attempt.deadline());
    assertEquals(2, attempt.baselineAttempts());
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    Future<?> future = mock(Future.class);

    handler.scheduleTimeoutMonitoring(attempt, future, scheduler, Instant.EPOCH);

    verify(scheduler)
        .schedule(any(Runnable.class), eq(Integer.MAX_VALUE * 80L / 100), eq(TimeUnit.SECONDS));
    verify(scheduler)
        .schedule(any(Runnable.class), eq((long) Integer.MAX_VALUE), eq(TimeUnit.SECONDS));
  }

  @BeforeEach
  void setUp() {
    lenient()
        .when(
            lifecycleFacade.retryClaimInCurrentTransaction(
                eq(jobRetryStore), any(ClaimRetry.class)))
        .thenAnswer(call -> jobRetryStore.retryClaim(call.getArgument(1)));
    lenient()
        .when(lifecycleFacade.handleTimeoutTransition(any(), anyBoolean(), any(Supplier.class)))
        .thenAnswer(
            invocation -> {
              Optional<?> terminalJob =
                  (Optional<?>) invocation.getArgument(2, Supplier.class).get();
              terminalJob.ifPresent(
                  outcome -> terminalTimeoutTransition = (TerminalTimeoutTransition) outcome);
              return terminalJob.isPresent();
            });
    handler = newHandler(null, null, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);
  }

  @Test
  void hardTimeoutSuppliesContextAndTheTimeoutException() throws Exception {
    JobEntity job = callbackJob(0);
    job.setOnFailurePayload(
        JobPayloadFactory.fromLambda(
            (SerializableBiConsumer<JobContext, Throwable>) CallbackRecorder::failure));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);
    captureRuntimeCallback(
        job, TimeoutException.class, "Hard timeout exceeded (" + TIMEOUT_SEC + "s)");

    callbackHandler().processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    verify(payloadInvoker).invoke(invoked.capture());
    ArgumentCaptor<Throwable> timeout = ArgumentCaptor.forClass(Throwable.class);
    verify(lifecycleFacade)
        .handleTimeoutTransition(timeout.capture(), anyBoolean(), any(Supplier.class));
    assertSame(timeout.getValue(), invoked.getValue().args().get(1));
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void signalTimeoutSuppliesContextAndTheSignalTimeoutException() throws Exception {
    JobEntity job = signalCallbackJob(0);
    job.setOnFailurePayload(
        JobPayloadFactory.fromLambda(
            (SerializableBiConsumer<JobContext, Throwable>)
                (ctx, error) -> CallbackRecorder.failure(ctx, error)));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);
    captureRuntimeCallback(
        job, SignalTimeoutException.class, "Signal timeout exceeded for key: approval");

    callbackHandler().processSignalTimeout(expiredWait(job), Instant.now());

    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    verify(payloadInvoker).invoke(invoked.capture());
    ArgumentCaptor<Throwable> timeout = ArgumentCaptor.forClass(Throwable.class);
    verify(lifecycleFacade)
        .handleTimeoutTransition(timeout.capture(), anyBoolean(), any(Supplier.class));
    assertSame(timeout.getValue(), invoked.getValue().args().get(1));
    assertNull(JobContext.currentOrNull());
  }

  private void captureRuntimeCallback(
      JobEntity job, Class<? extends Throwable> errorType, String message) throws Exception {
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    doAnswer(
            invocation -> {
              JobPayload payload = invocation.getArgument(0);
              JobContext ctx = assertInstanceOf(JobContext.class, payload.args().get(0));
              assertEquals(JOB_ID, ctx.jobId());
              assertSame(JobContext.currentOrNull(), ctx);
              Throwable failure = assertInstanceOf(errorType, payload.args().get(1));
              assertEquals(message, failure.getMessage());
              return null;
            })
        .when(payloadInvoker)
        .invoke(any(JobPayload.class));
  }

  @Test
  void terminalHardTimeoutInvokesCallbackOnceInJobContextAfterTransition() throws Exception {
    JobEntity job = callbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    doAnswer(
            invocation -> {
              assertNotNull(terminalTimeoutTransition);
              JobContext context = JobContext.currentOrNull();
              assertNotNull(context);
              assertEquals(JOB_ID, context.jobId());
              assertEquals(job.getCallerPrincipal(), context.callerPrincipal());
              return null;
            })
        .when(payloadInvoker)
        .invoke(job.getOnFailurePayload());

    callbackHandler().processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(validationFacade).validateSecurity(job.getOnFailurePayload());
    verify(payloadInvoker, times(1)).invoke(job.getOnFailurePayload());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalCooperativeTimeoutRunsCallbackInWorkerContext() throws Exception {
    JobEntity job = callbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    JobTimeoutHandler callbackHandler = callbackHandler();
    Attempt attempt =
        callbackHandler.newAttempt(JOB_ID, (int) TIMEOUT_SEC, Instant.now(), 0, 0L, "node-1");
    try {
      JobMdcContext.bindJobContext(JOB_ID, Map.of());
      JobContext workerContext = JobContext.currentOrNull();
      assertNotNull(workerContext);
      doAnswer(
              invocation -> {
                assertNotNull(terminalTimeoutTransition);
                assertSame(workerContext, JobContext.currentOrNull());
                return null;
              })
          .when(payloadInvoker)
          .invoke(job.getOnFailurePayload());
      attempt.requestCancellation();
      assertTrue(attempt.claimTimeoutForWorker());

      callbackHandler.processCooperativeTimeout(attempt);

      verify(validationFacade).validateSecurity(job.getOnFailurePayload());
      verify(payloadInvoker, times(1)).invoke(job.getOnFailurePayload());
      assertSame(workerContext, JobContext.currentOrNull());
      assertEquals(JOB_ID.toString(), MDC.get(JobMdcContext.MDC_JOB_ID));
    } finally {
      JobMdcContext.clear();
    }
  }

  @Test
  void hardTimeoutInvokesCallbackWhenTheStoreCommitReplyWasLost() throws Exception {
    JobEntity job = callbackJob(0);
    IllegalStateException lostReply = new IllegalStateException("commit reply lost");
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenThrow(lostReply);
    doAnswer(
            invocation -> {
              Supplier<?> transition = invocation.getArgument(2);
              assertSame(lostReply, assertThrows(IllegalStateException.class, transition::get));
              return true; // The completion transaction read the persisted commit token.
            })
        .when(lifecycleFacade)
        .handleTimeoutTransition(any(), anyBoolean(), any());
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));

    callbackHandler().processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    assertEquals(JobStatus.FAILED, job.getStatus());
    verify(payloadInvoker).invoke(job.getOnFailurePayload());
  }

  @ParameterizedTest
  @CsvSource({"true, false", "false, false", "true, true", "false, true"})
  void watchdogSettlesAnUnconfirmedTerminalWrite(boolean committed, boolean closeAdmission)
      throws Exception {
    boolean retriesTransition = !committed && !closeAdmission;
    boolean settled = committed || retriesTransition;
    long claimSeq = 7L;
    JobEntity prepared = callbackJob(0);
    prepared.setClaimSeq(claimSeq);
    prepared.setOnFailurePayload(
        JobPayloadFactory.fromLambda(
            (SerializableBiConsumer<JobContext, Throwable>) CallbackRecorder::failure));
    JobEntity fresh = jobWithMaxRetries(0, claimSeq);
    fresh.setCallerPrincipal(prepared.getCallerPrincipal());
    fresh.setOnFailurePayload(prepared.getOnFailurePayload());
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(prepared), Optional.of(fresh));
    JobTimeoutHandler callbackHandler = callbackHandler();
    var timers = new ManualScheduler(Instant.EPOCH);
    var releases = new ManualScheduler(Instant.EPOCH);
    Attempt attempt =
        callbackHandler.newAttempt(JOB_ID, (int) TIMEOUT_SEC, Instant.EPOCH, 0, claimSeq, "node-1");
    var admission = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(admission);
    attempt.enableClaimAudit();
    List<String> terminalHistory = new ArrayList<>();
    var audit = mock(ClaimExecutionAuditStore.class);
    var claim =
        new AttemptHistory.Claim(
            JOB_ID, claimSeq, "node-1", 1, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
    lenient()
        .when(audit.finishFailedExecution(any(), eq(claimSeq)))
        .thenAnswer(
            call -> {
              FailedExecution failure = call.getArgument(0);
              terminalHistory.add(failure.errorMessage());
              return true;
            });
    beginTrackedHistory(attempt, claim, audit);
    AtomicBoolean receiptRead = new AtomicBoolean();
    var unresolved =
        new AttemptOutcome.UnconfirmedCompletion(
            "commit confirmation unavailable",
            new IllegalStateException("commit reply lost"),
            () -> {
              assertFalse(receiptRead.getAndSet(true));
              return committed;
            });
    when(lifecycleFacade.completeTimeoutFailure(
            same(prepared), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenThrow(unresolved);
    if (retriesTransition) {
      when(lifecycleFacade.completeTimeoutFailure(
              same(fresh), eq(JobStatus.RUNNING), eq(false), any(), any()))
          .thenReturn(true);
    }
    if (settled) {
      captureRuntimeCallback(
          prepared,
          TimeoutException.class,
          JobTimeoutHandler.hardTimeoutException(TIMEOUT_SEC).getMessage());
    }

    callbackHandler.scheduleTimeoutMonitoring(
        attempt,
        mock(Future.class),
        timers,
        Instant.EPOCH,
        new AttemptWrites(1, jobRetryStore, () -> releases, null, releases::nanoTime));
    timers.advance(Duration.ofSeconds(TIMEOUT_SEC));
    releases.advance(Duration.ZERO);

    assertTrue(attempt.isRevoked());
    assertFalse(receiptRead.get());
    assertTrue(terminalHistory.isEmpty());
    verify(payloadInvoker, never()).invoke(any());
    if (closeAdmission) assertEquals(0, admission.close());

    releases.advance(Duration.ofSeconds(5));
    releases.advance(Duration.ofMinutes(1));

    assertTrue(receiptRead.get());
    assertEquals(
        settled
            ? List.of(JobTimeoutHandler.hardTimeoutException(TIMEOUT_SEC).getMessage())
            : List.of(),
        terminalHistory);
    verify(payloadInvoker, times(settled ? 1 : 0)).invoke(any());
    verify(jobCrudStore, times(retriesTransition ? 2 : 1)).findById(JOB_ID);
    verify(lifecycleFacade, times(retriesTransition ? 2 : 1))
        .completeTimeoutFailure(any(), eq(JobStatus.RUNNING), eq(false), any(), any());
    JobEntity completed = committed ? prepared : fresh;
    assertEquals(settled ? JobStatus.FAILED : JobStatus.RUNNING, completed.getStatus());
    assertEquals(claimSeq, completed.getClaimSeq());
    assertEquals(settled ? 1 : 0, completed.getAttempts());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void hardTimeoutWithRetriesRemainingDoesNotInvokeCallback() throws Exception {
    callbackJob(1);
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    callbackHandler().processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(payloadInvoker, never()).invoke(any());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalHardTimeoutLosingCasDoesNotInvokeCallback() throws Exception {
    callbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(false);

    callbackHandler().processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(payloadInvoker, never()).invoke(any());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalHardTimeoutCallbackFailureIsReportedAndContextCleared() throws Exception {
    JobEntity job = callbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    RuntimeException failure = new RuntimeException("callback failed");
    doThrow(failure).when(payloadInvoker).invoke(job.getOnFailurePayload());

    JobTimeoutHandler callbackHandler = callbackHandler();
    assertDoesNotThrow(() -> callbackHandler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1"));

    verify(observabilityFacade).recordCallbackFailure(job, failure, 1);
    ArgumentCaptor<JobCallbackFailedEvent> event =
        ArgumentCaptor.forClass(JobCallbackFailedEvent.class);
    verify(observabilityFacade).publishEvent(event.capture());
    assertEquals(
        JobCallbackFailedEvent.CallbackType.ON_FAILURE, event.getValue().getCallbackType());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void unreadableWaitFailsInNewTransactionWithoutCallback() throws Exception {
    JobEntity job = waitingJob(JOB_ID, 0);
    when(jobCrudStore.findById(JOB_ID)).thenThrow(new IllegalArgumentException("bad payload"));
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    callbackHandler().processSignalTimeout(expiredWait(job), Instant.now());

    verify(lifecycleFacade, times(2)).handleTimeoutTransition(any(), eq(true), any());
    verify(jobCrudStore).findMetadataById(JOB_ID);
    var failed = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .completeTimeoutFailure(failed.capture(), eq(JobStatus.WAITING), eq(true), any(), any());
    assertEquals(JobStatus.FAILED, failed.getValue().getStatus());
    assertEquals(JOB_ID, failed.getValue().getId());
    assertEquals(1, failed.getValue().getAttempts());
    assertNull(terminalTimeoutTransition.callbackJob());
    verify(payloadInvoker, never()).invoke(any());
  }

  @Test
  void unreadableWaitWithRetriesIsRescheduledImmediately() {
    Instant now = Instant.now();
    JobEntity job = waitingJob(JOB_ID, 1);
    when(jobCrudStore.findById(JOB_ID)).thenThrow(new IllegalArgumentException("bad payload"));
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobRetryStore.retryWaitingAfterSignalTimeout(
            eq(JOB_ID), anyString(), eq(now), eq(0), eq(4)))
        .thenReturn(true);

    handler.processSignalTimeout(expiredWait(job), now);

    verify(jobCrudStore).findMetadataById(JOB_ID);
    verify(jobRetryStore)
        .retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), eq(now), eq(0), eq(4));
  }

  @Test
  void newerEnvelopeAndKeyOutageLeaveTheWaitForAnotherScan() {
    JobEntity job = waitingJob(JOB_ID, 0);
    var newer = new UnsupportedEnvelopeVersionException(2, 1);
    var outage = new KeyProviderUnavailableException("down");
    when(jobCrudStore.findById(JOB_ID)).thenThrow(newer).thenThrow(outage);
    for (RuntimeException expected : List.of(newer, outage)) {
      assertSame(
          expected,
          assertThrows(
              RuntimeException.class,
              () -> handler.processSignalTimeout(expiredWait(job), Instant.now())));
    }
    verify(jobCrudStore, never()).findMetadataById(any());
  }

  @Test
  void terminalSignalTimeoutInvokesCallbackOnceInJobContextAfterTransition() throws Exception {
    JobEntity job = signalCallbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    doAnswer(
            invocation -> {
              assertNotNull(terminalTimeoutTransition);
              JobContext context = JobContext.currentOrNull();
              assertNotNull(context);
              assertEquals(JOB_ID, context.jobId());
              assertEquals(job.getCallerPrincipal(), context.callerPrincipal());
              return null;
            })
        .when(payloadInvoker)
        .invoke(job.getOnFailurePayload());

    callbackHandler().processSignalTimeout(expiredWait(job), Instant.now());

    verify(jobCrudStore, never()).findMetadataById(any());
    verify(validationFacade).validateSecurity(job.getOnFailurePayload());
    verify(payloadInvoker, times(1)).invoke(job.getOnFailurePayload());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void signalTimeoutWithRetriesRemainingDoesNotInvokeCallback() throws Exception {
    JobEntity job = signalCallbackJob(1);
    when(jobRetryStore.retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4)))
        .thenReturn(true);

    callbackHandler().processSignalTimeout(expiredWait(job), Instant.now());

    verify(payloadInvoker, never()).invoke(any());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalSignalTimeoutLosingCasDoesNotInvokeCallback() throws Exception {
    JobEntity job = signalCallbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(false);

    callbackHandler().processSignalTimeout(expiredWait(job), Instant.now());

    verify(payloadInvoker, never()).invoke(any());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalSignalTimeoutCallbackFailureIsReportedAndContextCleared() throws Exception {
    JobEntity job = signalCallbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    RuntimeException failure = new RuntimeException("callback failed");
    doThrow(failure).when(payloadInvoker).invoke(job.getOnFailurePayload());

    JobTimeoutHandler callbackHandler = callbackHandler();
    assertDoesNotThrow(() -> callbackHandler.processSignalTimeout(expiredWait(job), Instant.now()));

    verify(observabilityFacade).recordCallbackFailure(job, failure, 1);
    ArgumentCaptor<JobCallbackFailedEvent> event =
        ArgumentCaptor.forClass(JobCallbackFailedEvent.class);
    verify(observabilityFacade).publishEvent(event.capture());
    assertEquals(
        JobCallbackFailedEvent.CallbackType.ON_FAILURE, event.getValue().getCallbackType());
    assertNull(JobContext.currentOrNull());
  }

  @Test
  void terminalSignalTimeoutCallbackErrorDoesNotEscapeTheTimeoutTransition() throws Exception {
    JobEntity job = signalCallbackJob(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);
    when(payloadInvoker.materializeArguments(any(JobPayload.class), eq(payloadSerializer)))
        .thenAnswer(invocation -> invocation.getArgument(0));
    LinkageError failure = new LinkageError("callback error");
    doThrow(failure).when(payloadInvoker).invoke(job.getOnFailurePayload());

    JobTimeoutHandler callbackHandler = callbackHandler();
    assertDoesNotThrow(() -> callbackHandler.processSignalTimeout(expiredWait(job), Instant.now()));

    verify(observabilityFacade).recordCallbackFailure(job, failure, 1);
    ArgumentCaptor<JobCallbackFailedEvent> event =
        ArgumentCaptor.forClass(JobCallbackFailedEvent.class);
    verify(observabilityFacade).publishEvent(event.capture());
    assertEquals(LinkageError.class.getName(), event.getValue().getCauseClassName());
    assertNull(JobContext.currentOrNull());
  }

  private JobEntity signalCallbackJob(int maxRetries) {
    JobEntity job = waitingJobWithMaxRetries(maxRetries);
    job.setCallerPrincipal("callback-owner");
    job.setOnFailurePayload(
        new JobPayload(getClass().getName(), "onFailure", "()V", true, List.of(), null));
    return job;
  }

  private JobEntity callbackJob(int maxRetries) {
    JobEntity job = jobWithMaxRetries(maxRetries);
    job.setCallerPrincipal("callback-owner");
    job.setOnFailurePayload(
        new JobPayload(getClass().getName(), "onFailure", "()V", true, List.of(), null));
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    return job;
  }

  private JobTimeoutHandler callbackHandler() {
    Clock clock = Clock.systemUTC();
    return new JobTimeoutHandler(
        new JakartaAfterCommitRegistrar(null),
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        clock,
        null,
        null,
        null,
        JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
        0L,
        null,
        null,
        new LifecycleCallbackInvoker(
            validationFacade,
            payloadInvoker,
            payloadSerializer,
            observabilityFacade,
            clock,
            new DefaultErrorSanitizer(),
            ctx -> new JBossLoggingJobLogger(ctx.jobId())),
        120);
  }

  @Test
  void constructorRejectsNullClock() {
    assertThrows(
        NullPointerException.class,
        () ->
            new JobTimeoutHandler(
                jobCrudStore,
                jobRetryStore,
                jobBatchStatusStore,
                lifecycleFacade,
                80,
                60L,
                null,
                null,
                signalStore,
                metricsCollector,
                JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE));
  }

  @Test
  void hardTimeoutRetriesTheSameAtomicRequestOnReleaseScheduler() {
    assertRetriedHardTimeout(false);
  }

  @Test
  void hardTimeoutRetryStopsWhenRowNoLongerRunsUnderClaim() {
    assertRetriedHardTimeout(true);
  }

  @Test
  void unknownWatchdogRescheduleSkipsForeignCancelAndHoldRelease() {
    assertCancelAfterFailedTimeoutWrite(true);
  }

  @Test
  void rolledBackWatchdogRetryStillRecordsCancelAndReleasesHold() {
    assertCancelAfterFailedTimeoutWrite(false);
  }

  private void assertCancelAfterFailedTimeoutWrite(boolean committed) {
    JobEntity first = jobWithMaxRetries(3, 7L);
    JobEntity canceled = jobWithMaxRetries(3, 7L);
    canceled.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(first), Optional.of(canceled));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenThrow(new IllegalStateException(committed ? "retry committed" : "retry rolled back"));
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(!committed);
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    ScheduledExecutorService releases = mock(ScheduledExecutorService.class);
    AtomicLong clock = new AtomicLong();
    List<Runnable> pending = new ArrayList<>();
    List<Runnable> firstTries = new ArrayList<>();
    doAnswer(
            call -> {
              firstTries.add(call.getArgument(0));
              return null;
            })
        .when(releases)
        .execute(any(Runnable.class));
    when(releases.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenAnswer(
            invocation -> {
              pending.add(invocation.getArgument(0));
              return null;
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    assertFalse(attempt.workerEnded());
    handler.scheduleTimeoutMonitoring(
        attempt,
        mock(Future.class),
        timers,
        Instant.EPOCH,
        new AttemptWrites(2, jobRetryStore, () -> releases, null, clock::get));
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(timers, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));
    tasks.getAllValues().get(1).run();
    assertTrue(handler.isWatchdogCancelled(JOB_ID));
    firstTries.remove(0).run();
    assertEquals(1, pending.size());

    clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
    pending.remove(0).run();

    assertTrue(pending.isEmpty());
    verify(record, times(committed ? 0 : 1)).run();
    verify(release, times(committed ? 0 : 1)).run();
  }

  @Test
  void laterMissedRescheduleDoesNotAttributeAnotherClaimsCancel() {
    JobEntity first = jobWithMaxRetries(3, 7L);
    // The second read still sees claim 7. Another claim takes over before the fenced write.
    JobEntity retry = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(first), Optional.of(retry));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenThrow(new IllegalStateException("committed then threw"))
        .thenReturn(ClaimRetryResult.SUPERSEDED);
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    ScheduledExecutorService releases = mock(ScheduledExecutorService.class);
    AtomicLong clock = new AtomicLong();
    List<Runnable> pending = new ArrayList<>();
    List<Runnable> firstTries = new ArrayList<>();
    doAnswer(
            call -> {
              firstTries.add(call.getArgument(0));
              return null;
            })
        .when(releases)
        .execute(any(Runnable.class));
    when(releases.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenAnswer(
            invocation -> {
              pending.add(invocation.getArgument(0));
              return null;
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    assertFalse(attempt.workerEnded());
    handler.scheduleTimeoutMonitoring(
        attempt,
        mock(Future.class),
        timers,
        Instant.EPOCH,
        new AttemptWrites(2, jobRetryStore, () -> releases, null, clock::get));
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(timers, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));
    tasks.getAllValues().get(1).run();
    assertTrue(handler.isWatchdogCancelled(JOB_ID));
    firstTries.remove(0).run();
    assertEquals(1, pending.size());

    clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
    pending.remove(0).run();

    assertTrue(pending.isEmpty());
    verify(jobRetryStore, times(2)).retryClaim(retryRequest(7L, 0));
    verify(jobCrudStore, never()).wasCanceledUnderClaim(any(), anyLong());
    verify(record, never()).run();
    verify(release, never()).run();
  }

  private void assertRetriedHardTimeout(boolean claimEnded) {
    JobEntity first = jobWithMaxRetries(3, 7L);
    JobEntity retry = jobWithMaxRetries(3, 7L);
    if (claimEnded) {
      retry.setAttempts(1);
      retry.setStatus(JobStatus.PENDING);
    }
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(first), Optional.of(retry));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenThrow(new IllegalStateException("committed charge, failed retry write"))
        .thenReturn(ClaimRetryResult.SCHEDULED);
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    ScheduledExecutorService releases = mock(ScheduledExecutorService.class);
    List<Runnable> pending = new ArrayList<>();
    List<Runnable> firstTries = new ArrayList<>();
    doAnswer(
            call -> {
              firstTries.add(call.getArgument(0));
              return null;
            })
        .when(releases)
        .execute(any(Runnable.class));
    List<Long> delays = new ArrayList<>();
    AtomicLong clock = new AtomicLong();
    when(releases.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenAnswer(
            invocation -> {
              pending.add(invocation.getArgument(0));
              delays.add(TimeUnit.NANOSECONDS.toMillis(invocation.getArgument(1)));
              return null;
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    handler.scheduleTimeoutMonitoring(
        attempt,
        mock(Future.class),
        timers,
        Instant.EPOCH,
        new AttemptWrites(2, jobRetryStore, () -> releases, null, clock::get));
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(timers, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));

    assertDoesNotThrow(() -> tasks.getAllValues().get(1).run());
    assertTrue(handler.isWatchdogCancelled(JOB_ID));
    firstTries.remove(0).run();

    assertFalse(handler.isWatchdogCancelled(JOB_ID));
    assertEquals(List.of(5_000L), delays);
    assertEquals(1, pending.size());
    clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
    assertDoesNotThrow(() -> pending.remove(0).run());

    assertTrue(pending.isEmpty());
    var requests = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobRetryStore, times(claimEnded ? 1 : 2)).retryClaim(requests.capture());
    ClaimRetry firstRequest = requests.getAllValues().get(0);
    assertEquals(7L, firstRequest.claimSeq());
    assertEquals(0, firstRequest.expectedAttempts());
    assertFalse(firstRequest.alreadyCharged());
    if (!claimEnded) assertEquals(firstRequest, requests.getValue());
    verify(jobCrudStore, times(2)).findById(JOB_ID);
  }

  @Test
  void fourArgumentTimeoutMonitoringTriesOnceWithoutThrowingFromTask() {
    when(jobCrudStore.findById(JOB_ID)).thenThrow(new IllegalStateException("store down"));
    ScheduledExecutorService timers = mock(ScheduledExecutorService.class);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");
    handler.scheduleTimeoutMonitoring(attempt, mock(Future.class), timers, Instant.EPOCH);
    ArgumentCaptor<Runnable> tasks = ArgumentCaptor.forClass(Runnable.class);
    verify(timers, times(2)).schedule(tasks.capture(), anyLong(), eq(TimeUnit.SECONDS));

    assertDoesNotThrow(() -> tasks.getAllValues().get(1).run());

    verify(jobCrudStore, times(1)).findById(JOB_ID);
    assertFalse(handler.isWatchdogCancelled(JOB_ID));
  }

  @Test
  void hardTimeoutPostProcessingFailureIsLoggedAfterCancellingFuture() throws Exception {
    when(jobCrudStore.findById(JOB_ID)).thenThrow(new IllegalStateException("store down"));
    FutureTask<Void> future = new FutureTask<>(() -> null);

    assertDoesNotThrow(
        () ->
            invokeHardTimeout(
                handler.newAttempt(JOB_ID, (int) TIMEOUT_SEC, Instant.EPOCH, 0, 0L, "node-1"),
                future));

    assertTrue(future.isCancelled());
  }

  @Test
  void concurrentSignalTimeoutCannotChargeAChangedWait() {
    JobEntity job = waitingJobWithMaxRetries(1);
    handler.processSignalTimeout(expiredWait(job), Instant.now());
    verify(jobRetryStore)
        .retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertEquals(0, job.getAttempts());
    assertEquals(JobStatus.WAITING, job.getStatus());
  }

  @Test
  void retriesRemainingReschedulesInsteadOfDlq() {
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.fixed(now, ZoneOffset.UTC),
            eventPublisher,
            txRegistry);
    JobEntity job = jobWithMaxRetries(3);
    job.setBusinessKey("timeout-key");
    job.setPickedBy("node-a");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronizationCaptor =
        ArgumentCaptor.forClass(Synchronization.class);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, Duration.ofSeconds(31), 0L, "node-a");

    verify(jobRetryStore, times(1)).retryClaim(retryRequest(0L, 0));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
    verify(txRegistry).registerInterposedSynchronization(synchronizationCaptor.capture());
    verify(eventPublisher, never()).publish(any());

    synchronizationCaptor.getValue().afterCompletion(Status.STATUS_COMMITTED);

    ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(2)).publish(eventCaptor.capture());
    JobExecutionTimedOutEvent timedOutEvent =
        assertInstanceOf(JobExecutionTimedOutEvent.class, eventCaptor.getAllValues().get(0));
    assertEquals(JOB_ID, timedOutEvent.getJobId());
    assertEquals("timeout-key", timedOutEvent.getBusinessKey());
    assertEquals("node-a", timedOutEvent.getNodeId());
    assertEquals(now, timedOutEvent.getTimestamp());
    assertEquals(Duration.ofSeconds(TIMEOUT_SEC), timedOutEvent.getExecutionTimeout());
    assertEquals(Duration.ofSeconds(31), timedOutEvent.getElapsedTime());
    assertEquals(1, timedOutEvent.getRetryAttempt());
    JobRetryingEvent retryingEvent =
        assertInstanceOf(JobRetryingEvent.class, eventCaptor.getAllValues().get(1));
    assertEquals(1, retryingEvent.getRetryAttempt());
  }

  @Test
  void hardTimeoutRetryDefersEventsThroughSuppliedRegistrar() {
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    when(registrar.registerAfterCommit(any(Runnable.class)))
        .thenReturn(AfterCommitRegistrar.Result.REGISTERED);
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        new JobTimeoutHandler(
            registrar,
            jobCrudStore,
            jobRetryStore,
            jobBatchStatusStore,
            lifecycleFacade,
            80,
            60L,
            Clock.fixed(now, ZoneOffset.UTC),
            eventPublisher,
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            0L,
            null,
            null,
            null,
            120);
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
    verify(registrar).registerAfterCommit(callback.capture());
    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    verify(eventPublisher, never()).publish(any());

    callback.getValue().run();

    ArgumentCaptor<Object> events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(2)).publish(events.capture());
    JobExecutionTimedOutEvent timedOut =
        assertInstanceOf(JobExecutionTimedOutEvent.class, events.getAllValues().get(0));
    JobRetryingEvent retrying =
        assertInstanceOf(JobRetryingEvent.class, events.getAllValues().get(1));
    assertEquals(JOB_ID, timedOut.getJobId());
    assertEquals(JOB_ID, retrying.getJobId());
    assertEquals(1, retrying.getRetryAttempt());
  }

  @Test
  void hardTimeoutRetrySuppressesEventsWhenRegistrationFails() {
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    when(registrar.registerAfterCommit(any(Runnable.class)))
        .thenReturn(AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        new JobTimeoutHandler(
            registrar,
            jobCrudStore,
            jobRetryStore,
            jobBatchStatusStore,
            lifecycleFacade,
            80,
            60L,
            Clock.fixed(now, ZoneOffset.UTC),
            eventPublisher,
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            0L,
            null,
            null,
            null,
            120);
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    assertDoesNotThrow(() -> handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1"));

    verify(registrar).registerAfterCommit(any(Runnable.class));
    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));
    verify(eventPublisher, never()).publish(any());
  }

  private JobTimeoutHandler timeoutHandlerWithPolicy(RetryPolicy policy, Instant now) {
    return timeoutHandlerWithPolicy(policy, now, null);
  }

  private JobTimeoutHandler timeoutHandlerWithPolicy(
      RetryPolicy policy, Instant now, AfterCommitRegistrar registrar) {
    return new JobTimeoutHandler(
        registrar,
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        Clock.fixed(now, ZoneOffset.UTC),
        eventPublisher,
        null,
        null,
        JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
        0L,
        null,
        null,
        null,
        120L,
        false,
        policy,
        validationFacade::shouldNotRetry);
  }

  @Test
  void policyCanDeclineAHardTimeout() {
    RetryPolicy policy = mock(RetryPolicy.class);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), any(TimeoutException.class), any()))
        .thenReturn(true);
    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");
    assertEquals(JobStatus.FAILED, job.getStatus());
    assertEquals(1, job.getAttempts());
    var order = inOrder(validationFacade, policy, lifecycleFacade);
    order.verify(validationFacade).shouldNotRetry(any(TimeoutException.class));
    order.verify(policy).shouldRetry(eq(1), any(TimeoutException.class));
    order
        .verify(lifecycleFacade)
        .completeTimeoutFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), any(TimeoutException.class), any());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 7L})
  void staleTimeoutClaimDoesNotConsultTheRetryPolicy(long staleClaim) {
    RetryPolicy policy = mock(RetryPolicy.class);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    JobEntity job = jobWithMaxRetries(3, 8L);
    job.setPickedBy("current-node");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, staleClaim, "old-node");

    hardTaskAfterHandlesCancel(attempt, true).run();

    assertTrue(attempt.isSuperseded());
    assertEquals(JobStatus.RUNNING, job.getStatus());
    assertEquals(8L, job.getClaimSeq().longValue());
    assertEquals("current-node", job.getPickedBy());
    assertEquals(0, job.getAttempts());
    Mockito.verifyNoInteractions(policy, validationFacade, jobRetryStore, eventPublisher);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @ParameterizedTest
  @CsvSource({"veto, false", "retry, false", "delay, true"})
  void nonfatalPolicyErrorFinalizesTheWatchdogTimeout(String hook, boolean linkageFailure) {
    Error policyFailure =
        linkageFailure
            ? new NoClassDefFoundError("policy dependency")
            : new AssertionError("policy failed");
    RetryPolicy policy = failingTimeoutPolicy(hook, policyFailure);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), any(TimeoutException.class), any()))
        .thenReturn(true);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");

    hardTaskAfterHandlesCancel(attempt, true).run();

    assertEquals(JobStatus.FAILED, job.getStatus());
    assertEquals(1, job.getAttempts());
    assertEquals(7L, job.getClaimSeq().longValue());
    assertEquals("Hard timeout exceeded (30s)", job.getLastError());
    verifyPolicyEvaluation(hook, policy);
    verify(lifecycleFacade)
        .completeTimeoutFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), any(TimeoutException.class), any());
    Mockito.verifyNoInteractions(jobRetryStore, eventPublisher);
    assertTerminalTimeoutEvents();
  }

  @ParameterizedTest
  @CsvSource({"veto, false", "delay, true"})
  void fatalPolicyErrorEscapesTheWatchdogTimeoutWithoutCompleting(
      String hook, boolean threadDeath) {
    Error fatal = threadDeath ? new ThreadDeath() : new InternalError("test VM error");
    RetryPolicy policy = failingTimeoutPolicy(hook, fatal);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");

    var failure =
        assertThrows(
            InvocationTargetException.class, () -> invokeHardTimeout(attempt, mock(Future.class)));
    assertSame(fatal, failure.getCause());

    assertEquals(JobStatus.RUNNING, job.getStatus());
    assertEquals(0, job.getAttempts());
    verifyPolicyEvaluation(hook, policy);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    Mockito.verifyNoInteractions(jobRetryStore, eventPublisher);
  }

  @Test
  void storeErrorEscapesTheWatchdogTimeoutWithoutCompleting() {
    Error storeFailure = new AssertionError("store failed");
    RetryPolicy policy = mock(RetryPolicy.class);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    when(jobCrudStore.findById(JOB_ID)).thenThrow(storeFailure);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");

    var failure =
        assertThrows(
            InvocationTargetException.class, () -> invokeHardTimeout(attempt, mock(Future.class)));
    assertSame(storeFailure, failure.getCause());

    Mockito.verifyNoInteractions(validationFacade, policy, jobRetryStore, eventPublisher);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @ParameterizedTest
  @CsvSource({"retry, false", "delay, false", "veto, true", "retry, true", "delay, true"})
  void throwingRetryPolicyFinalizesTheTimeoutWithoutRerunningThePolicy(
      String hook, boolean throwsError) {
    Throwable policyFailure =
        throwsError
            ? new AssertionError("policy failed")
            : new IllegalStateException("policy failed");
    RetryPolicy policy = failingTimeoutPolicy(hook, policyFailure);
    handler = timeoutHandlerWithPolicy(policy, Instant.EPOCH);
    JobEntity firstRead = jobWithMaxRetries(3, 7L);
    JobEntity freshRead = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(firstRead), Optional.of(freshRead));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class),
            eq(JobStatus.RUNNING),
            eq(false),
            any(TimeoutException.class),
            any()))
        .thenThrow(new RatchetTransientStoreException("completion unavailable"))
        .thenReturn(true);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7L, "node-1");

    assertThrows(
        RatchetTransientStoreException.class, () -> handler.processCooperativeTimeout(attempt));
    handler.processCooperativeTimeout(attempt);

    assertEquals(JobStatus.FAILED, freshRead.getStatus());
    assertEquals(1, freshRead.getAttempts());
    assertEquals("Hard timeout exceeded (30s)", freshRead.getLastError());
    verifyPolicyEvaluation(hook, policy);
    verify(lifecycleFacade, times(2))
        .completeTimeoutFailure(
            any(JobEntity.class),
            eq(JobStatus.RUNNING),
            eq(false),
            any(TimeoutException.class),
            any());
    Mockito.verifyNoInteractions(jobRetryStore, eventPublisher);
    assertTerminalTimeoutEvents();
  }

  private RetryPolicy failingTimeoutPolicy(String hook, Throwable failure) {
    RetryPolicy policy = mock(RetryPolicy.class);
    switch (hook) {
      case "veto" ->
          when(validationFacade.shouldNotRetry(any(TimeoutException.class))).thenThrow(failure);
      case "retry" ->
          when(policy.shouldRetry(eq(1), any(TimeoutException.class))).thenThrow(failure);
      case "delay" -> {
        when(policy.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(true);
        when(policy.getDelay(1)).thenThrow(failure);
      }
      default -> throw new AssertionError("Unknown policy hook " + hook);
    }
    return policy;
  }

  private void verifyPolicyEvaluation(String hook, RetryPolicy policy) {
    verify(validationFacade).shouldNotRetry(any(TimeoutException.class));
    verify(policy, times(hook.equals("veto") ? 0 : 1))
        .shouldRetry(eq(1), any(TimeoutException.class));
    verify(policy, times(hook.equals("delay") ? 1 : 0)).getDelay(1);
  }

  private void assertTerminalTimeoutEvents() {
    var events = terminalTimeoutTransition.eventsBeforeDlq();
    assertEquals(2, events.size());
    assertEquals(
        1, assertInstanceOf(JobExecutionTimedOutEvent.class, events.get(0)).getRetryAttempt());
    assertEquals(1, assertInstanceOf(JobFailedEvent.class, events.get(1)).getRetryAttempt());
  }

  @ParameterizedTest
  @CsvSource({"1250, FIXED, 200, 1250", "0, FIXED, 200, 200", "0, NONE, 0, 0"})
  void hardTimeoutUsesPolicyDelayThenJobBackoff(
      long policyMillis, BackoffPolicy backoff, int baseMillis, long expectedMillis) {
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    RetryPolicy policy = policyMillis == 0 ? new DefaultRetryPolicy() : mock(RetryPolicy.class);
    if (policyMillis != 0) {
      when(policy.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(true);
      when(policy.getDelay(1)).thenReturn(Duration.ofMillis(policyMillis));
    }
    handler = timeoutHandlerWithPolicy(policy, now);
    JobEntity job = jobWithMaxRetries(3);
    job.setBackoffPolicy(backoff);
    job.setBackoffParamMs(baseMillis);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");
    var request = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobRetryStore).retryClaim(request.capture());
    assertEquals(now.plusMillis(expectedMillis), request.getValue().scheduledTime());
  }

  @Test
  void retriesExhaustedCasesToFailedAndEscalatesDlq() {
    JobEntity job = jobWithMaxRetries(0);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, times(1))
        .completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any());
    verify(lifecycleFacade)
        .handleTimeoutTransition(any(TimeoutException.class), eq(false), any(Supplier.class));
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void terminalHardTimeoutCarriesTimedOutThenFailedForTheLifecycleTransaction(
      boolean localPublisher, boolean durableEnabled) {
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.fixed(now, ZoneOffset.UTC),
            localPublisher ? eventPublisher : null,
            txRegistry,
            durableEnabled);
    JobEntity job = jobWithMaxRetries(0);
    job.setBusinessKey("timeout-key");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);
    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, Duration.ofSeconds(31), 0L, "node-1");

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(eventPublisher, never()).publish(any());
    assertEquals(job, terminalTimeoutTransition.job());
    if (!localPublisher) {
      assertEquals(durableEnabled ? 1 : 0, terminalTimeoutTransition.eventsBeforeDlq().size());
      if (durableEnabled) {
        JobFailedEvent failed =
            assertInstanceOf(
                JobFailedEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(0));
        assertEquals(1, failed.getRetryAttempt());
      }
      return;
    }
    assertEquals(2, terminalTimeoutTransition.eventsBeforeDlq().size());
    JobExecutionTimedOutEvent timedOutEvent =
        assertInstanceOf(
            JobExecutionTimedOutEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(0));
    assertEquals(JOB_ID, timedOutEvent.getJobId());
    assertEquals(Duration.ofSeconds(TIMEOUT_SEC), timedOutEvent.getExecutionTimeout());
    assertEquals(Duration.ofSeconds(31), timedOutEvent.getElapsedTime());
    assertEquals(1, timedOutEvent.getRetryAttempt());
    JobFailedEvent failedEvent =
        assertInstanceOf(JobFailedEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(1));
    assertEquals(JOB_ID, failedEvent.getJobId());
    assertEquals("timeout-key", failedEvent.getBusinessKey());
    assertEquals(1, failedEvent.getRetryAttempt());
  }

  @Test
  void hardTimeoutTerminalFailureSanitizesPersistedAndDeferredEventError() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher,
            null,
            errorSanitizer);
    JobEntity job = jobWithMaxRetries(0);
    when(errorSanitizer.sanitize(any(TimeoutException.class))).thenReturn("safe timeout");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any());
    assertEquals("safe timeout", job.getLastError());
    assertEquals(job, terminalTimeoutTransition.job());
    JobFailedEvent event =
        assertInstanceOf(JobFailedEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(1));
    assertEquals("safe timeout", event.getErrorMessage());
    verify(errorSanitizer, times(1)).sanitize(any(TimeoutException.class));
  }

  @Test
  void hardTimeoutRetryReusesSanitizedErrorForPersistenceAndDeferredEvent() {
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.fixed(now, ZoneOffset.UTC),
            eventPublisher,
            txRegistry,
            errorSanitizer);
    JobEntity job = jobWithMaxRetries(3);
    when(errorSanitizer.sanitize(any(TimeoutException.class))).thenReturn("safe timeout");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronization =
        ArgumentCaptor.forClass(Synchronization.class);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    var retryRequest = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobRetryStore).retryClaim(retryRequest.capture());
    assertEquals("safe timeout", retryRequest.getValue().error());
    verify(errorSanitizer, times(1)).sanitize(any(TimeoutException.class));
    verify(txRegistry).registerInterposedSynchronization(synchronization.capture());
    verify(eventPublisher, never()).publish(any());

    synchronization.getValue().afterCompletion(Status.STATUS_COMMITTED);

    ArgumentCaptor<Object> events = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(2)).publish(events.capture());
    JobRetryingEvent retryingEvent =
        assertInstanceOf(JobRetryingEvent.class, events.getAllValues().get(1));
    assertEquals("safe timeout", retryingEvent.getErrorMessage());
  }

  @Test
  void hardTimeoutUsesExceptionClassWhenSanitizerReturnsNull() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            null,
            null,
            errorSanitizer);
    JobEntity job = jobWithMaxRetries(0);
    when(errorSanitizer.sanitize(any(TimeoutException.class))).thenReturn(null);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    assertEquals(TimeoutException.class.getName(), job.getLastError());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(errorSanitizer, times(1)).sanitize(any(TimeoutException.class));
  }

  @Test
  void hardTimeoutUsesExceptionClassWhenSanitizerThrows() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            null,
            null,
            errorSanitizer);
    JobEntity job = jobWithMaxRetries(0);
    when(errorSanitizer.sanitize(any(TimeoutException.class)))
        .thenThrow(new AssertionError("broken sanitizer"));
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(true);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    assertEquals(TimeoutException.class.getName(), job.getLastError());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(errorSanitizer, times(1)).sanitize(any(TimeoutException.class));
  }

  @Test
  void supersededRetryDoesNotEscalateToDlq() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher);
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void terminalRacePathDoesNotPublishWhenStatusCasLoses() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher);
    JobEntity job = jobWithMaxRetries(0);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(false);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void supersededTimeoutRetryDoesNotFailTheJob() {
    JobEntity job = jobWithMaxRetries(3);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");
    verify(jobRetryStore).retryClaim(retryRequest(0L, 0));

    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
  }

  @Test
  void missingJobExitsCleanly() {
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.empty());

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void hardTimeoutDoesNotMutateStateBeforeEnteringRequiresNewBoundary() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            null,
            null,
            errorSanitizer);
    doReturn(false)
        .when(lifecycleFacade)
        .handleTimeoutTransition(any(TimeoutException.class), eq(false), any(Supplier.class));

    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 0L, "node-1");

    verify(lifecycleFacade)
        .handleTimeoutTransition(any(TimeoutException.class), eq(false), any(Supplier.class));
    verify(jobCrudStore, never()).findById(any(UUID.class));
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
    verify(errorSanitizer, never()).sanitize(any());
  }

  @ParameterizedTest
  @CsvSource({"0, 0", "0, 1", "1, 0", "1, 1"})
  void signalTimeoutWaitsForParentRelease(int lockOffsetSeconds, int maxRetries) {
    JobEntity scanned = waitingJobWithMaxRetries(maxRetries);
    JobEntity parent = waitingJobWithMaxRetries(maxRetries);
    parent.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME.minusSeconds(lockOffsetSeconds));
    Instant now = Instant.now();

    handler.processSignalTimeout(expiredWait(scanned), now);

    Mockito.verifyNoInteractions(jobRetryStore);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    assertEquals(Instant.EPOCH, parent.getSignalTimeout());
    assertEquals(JobStatus.WAITING, parent.getStatus());

    parent.setScheduledTime(now);
    handler.processSignalTimeout(expiredWait(scanned), now);

    if (maxRetries == 0) {
      verify(lifecycleFacade)
          .completeTimeoutFailure(
              any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any());
    } else {
      verify(jobRetryStore)
          .retryWaitingAfterSignalTimeout(eq(JOB_ID), anyString(), any(), eq(0), eq(4));
    }
  }

  @Test
  void signalTimeoutRetriesRemainingReschedulesInsteadOfDlq() {
    JobEntity job = waitingJobWithMaxRetries(3);
    job.setBackoffPolicy(BackoffPolicy.FIXED);
    job.setBackoffParamMs(2_500);
    Instant now = Instant.parse("2026-05-09T12:00:00Z");
    when(jobRetryStore.retryWaitingAfterSignalTimeout(
            eq(JOB_ID), anyString(), any(Instant.class), eq(0), eq(4)))
        .thenReturn(true);
    ArgumentCaptor<Instant> retryTimeCaptor = ArgumentCaptor.forClass(Instant.class);

    handler.processSignalTimeout(expiredWait(job), now);

    verify(jobRetryStore, times(1))
        .retryWaitingAfterSignalTimeout(
            eq(JOB_ID), anyString(), retryTimeCaptor.capture(), eq(0), eq(4));
    assertEquals(now.plusMillis(2_500), retryTimeCaptor.getValue());
    assertEquals(JobStatus.PENDING, job.getStatus());
    assertEquals(1, job.getAttempts());
    assertEquals("Signal timeout exceeded for key: approval", job.getLastError());
    assertEquals(now.plusMillis(2_500), job.getScheduledTime());
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
  }

  @Test
  void signalTimeoutRetryReschedulePublishesRetryingEventButNotTerminalTimedOutEvent() {
    JobTimeoutHandler eventHandler =
        newHandler(
            null,
            metricsCollector,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher,
            txRegistry);
    JobEntity job = waitingJobWithMaxRetries(3);
    when(jobRetryStore.retryWaitingAfterSignalTimeout(
            eq(JOB_ID), anyString(), any(Instant.class), eq(0), eq(4)))
        .thenReturn(true);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronizationCaptor =
        ArgumentCaptor.forClass(Synchronization.class);

    eventHandler.processSignalTimeout(expiredWait(job), Instant.now());

    verify(txRegistry).registerInterposedSynchronization(synchronizationCaptor.capture());
    verify(eventPublisher, never()).publish(any());

    synchronizationCaptor.getValue().afterCompletion(Status.STATUS_COMMITTED);

    ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher).publish(eventCaptor.capture());
    JobRetryingEvent retryingEvent =
        assertInstanceOf(JobRetryingEvent.class, eventCaptor.getValue());
    assertEquals(JOB_ID, retryingEvent.getJobId());
    assertEquals(1, retryingEvent.getRetryAttempt());
    assertEquals(job.getScheduledTime(), retryingEvent.getScheduledTime());
    verify(metricsCollector, never()).signalTimedOut(any(), any(), anyString());
  }

  @Test
  void softTimeoutWarningDoesNotPublishAnExecutionTimedOutEvent() throws Exception {
    Instant start = Instant.parse("2026-05-09T12:00:00Z");
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.fixed(start.plusSeconds(24), ZoneOffset.UTC),
            eventPublisher);
    FutureTask<Void> future = new FutureTask<>(() -> null);
    Method method =
        JobTimeoutHandler.class.getDeclaredMethod(
            "handleSoftTimeoutById",
            UUID.class,
            Future.class,
            AtomicBoolean.class,
            Instant.class,
            long.class);
    method.setAccessible(true);

    method.invoke(handler, JOB_ID, future, new AtomicBoolean(), start, TIMEOUT_SEC);

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void signalTimeoutRetriesExhaustedFailsAndEscalatesDlq() {
    JobEntity job = waitingJobWithMaxRetries(0);
    Instant now = Instant.now();
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    handler.processSignalTimeout(expiredWait(job), now);

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, times(1))
        .completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any());
    assertEquals(JobStatus.FAILED, job.getStatus());
    assertEquals(1, job.getAttempts());
    assertEquals("Signal timeout exceeded for key: approval", job.getLastError());
    verify(lifecycleFacade)
        .handleTimeoutTransition(any(SignalTimeoutException.class), eq(true), any(Supplier.class));
  }

  @Test
  void signalTimeoutPermanentFailureUsesSignalTimeoutException() {
    JobEntity job = waitingJobWithMaxRetries(0);
    Instant now = Instant.now();
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);
    handler.processSignalTimeout(expiredWait(job), now);

    ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .handleTimeoutTransition(throwableCaptor.capture(), eq(true), any(Supplier.class));
    assertInstanceOf(SignalTimeoutException.class, throwableCaptor.getValue());
    assertEquals(
        "Signal timeout exceeded for key: approval", throwableCaptor.getValue().getMessage());
  }

  @Test
  void unreadablePageDoesNotHideLaterSignalTimeouts() {
    var first = expiredWait(waitingJob(UUID.randomUUID(), 0));
    var second = expiredWait(waitingJob(UUID.randomUUID(), 0));
    var readable = waitingJob(UUID.randomUUID(), 0);
    Instant start = Instant.now();
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(start, start.plusSeconds(1), start.plusSeconds(2));
    var scanner = newHandler(signalStore, metricsCollector, 2, clock);
    when(signalStore.findTimedOutSignalJobs(start, 2, null)).thenReturn(List.of(first, second));
    when(signalStore.findTimedOutSignalJobs(start, 2, second))
        .thenReturn(List.of(expiredWait(readable)));
    when(jobCrudStore.findById(first.jobId())).thenThrow(new IllegalStateException());
    when(jobCrudStore.findById(second.jobId())).thenThrow(new IllegalStateException("store down"));

    scanner.scanSignalTimeouts();
    verify(jobCrudStore).findById(first.jobId());
    verify(jobCrudStore).findById(second.jobId());
    verify(jobCrudStore, never()).findById(readable.getId());
    scanner.scanSignalTimeouts();
    verify(lifecycleFacade)
        .completeTimeoutFailure(
            argThat(job -> readable.getId().equals(job.getId())),
            eq(JobStatus.WAITING),
            eq(true),
            any(),
            any());
    scanner.scanSignalTimeouts();

    var order = inOrder(signalStore);
    order.verify(signalStore).findTimedOutSignalJobs(start, 2, null);
    order.verify(signalStore).findTimedOutSignalJobs(start, 2, second);
    order.verify(signalStore).findTimedOutSignalJobs(start.plusSeconds(2), 2, null);
  }

  @Test
  void keyServiceOutageDoesNotHideTheWaitsBehindTheJob() {
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    when(leases.tryAcquire(anyString(), any(Duration.class)))
        .thenAnswer(call -> Optional.of(new SingletonLease(locks, "signalTimeoutScan", "node-1")));
    var scanner = newLeasedHandler(leases, 3);
    var encrypted = expiredWait(waitingJob(UUID.randomUUID(), 0));
    var alsoEncrypted = expiredWait(waitingJob(UUID.randomUUID(), 0));
    var readable = waitingJob(UUID.randomUUID(), 0);
    var last = expiredWait(readable);
    var cutoffs = ArgumentCaptor.forClass(Instant.class);
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of(encrypted));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(3), isNull()))
        .thenReturn(List.of(encrypted, alsoEncrypted, last));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(3), eq(encrypted)))
        .thenReturn(List.of(alsoEncrypted, last));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(3), eq(alsoEncrypted)))
        .thenReturn(List.of(last));
    var outage = new RuntimeException(new KeyProviderUnavailableException("unavailable"));
    when(jobCrudStore.findById(encrypted.jobId())).thenThrow(outage);
    when(jobCrudStore.findById(alsoEncrypted.jobId())).thenThrow(outage);

    assertSame(outage, assertThrows(RuntimeException.class, scanner::scanSignalTimeouts));
    verify(jobCrudStore, never()).findById(alsoEncrypted.jobId());
    assertSame(outage, assertThrows(RuntimeException.class, scanner::scanSignalTimeouts));
    verify(jobCrudStore, never()).findById(readable.getId());
    scanner.scanSignalTimeouts();
    verify(lifecycleFacade)
        .completeTimeoutFailure(
            argThat(job -> readable.getId().equals(job.getId())),
            eq(JobStatus.WAITING),
            eq(true),
            any(),
            any());
    assertSame(outage, assertThrows(RuntimeException.class, scanner::scanSignalTimeouts));

    verify(jobCrudStore, times(2)).findById(encrypted.jobId());
    verify(signalStore, times(4)).findTimedOutSignalJobs(cutoffs.capture(), eq(3), any());
    var pass = cutoffs.getAllValues();
    assertEquals(pass.get(0), pass.get(1));
    assertEquals(pass.get(0), pass.get(2));
  }

  @Test
  void keyServiceOutageAtTheLastWaitStillEndsThePass() {
    var only = expiredWait(waitingJob(UUID.randomUUID(), 0));
    Clock clock = mock(Clock.class);
    Instant start = Instant.now();
    when(clock.instant()).thenReturn(start, start.plusSeconds(1), start.plusSeconds(2));
    var scanner = newHandler(signalStore, metricsCollector, 3, clock);
    when(signalStore.findTimedOutSignalJobs(start, 3, null)).thenReturn(List.of(only));
    when(jobCrudStore.findById(only.jobId()))
        .thenThrow(new KeyProviderUnavailableException("unavailable"));

    assertThrows(KeyProviderUnavailableException.class, scanner::scanSignalTimeouts);
    scanner.scanSignalTimeouts();
    scanner.scanSignalTimeouts();

    var order = inOrder(signalStore);
    order.verify(signalStore).findTimedOutSignalJobs(start, 3, null);
    order.verify(signalStore).findTimedOutSignalJobs(start, 3, only);
    order.verify(signalStore).findTimedOutSignalJobs(start.plusSeconds(2), 3, null);
  }

  @Test
  void emptyProbeRestartsTheNextSignalScanAtTheFront() {
    var leases = mock(SingletonLeaseService.class);
    var locks = mock(LockStore.class);
    when(leases.tryAcquire(anyString(), any(Duration.class)))
        .thenAnswer(call -> Optional.of(new SingletonLease(locks, "signalTimeoutScan", "node-1")));
    var scanner = newLeasedHandler(leases, 2);
    var first = expiredWait(waitingJob(UUID.randomUUID(), 0));
    var second = expiredWait(waitingJob(UUID.randomUUID(), 0));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of(first), List.of(), List.of(first));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(2), isNull()))
        .thenReturn(List.of(first, second), List.of());

    scanner.scanSignalTimeouts();
    scanner.scanSignalTimeouts();
    scanner.scanSignalTimeouts();

    verify(signalStore, times(2)).findTimedOutSignalJobs(any(Instant.class), eq(2), isNull());
    verify(leases, times(2)).tryAcquire(anyString(), any(Duration.class));
  }

  @Test
  void scanSignalTimeoutsUsesConfiguredBatchLimit() {
    JobTimeoutHandler limitedHandler = newHandler(signalStore, metricsCollector, 17);
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(17), isNull()))
        .thenReturn(List.of());

    limitedHandler.scanSignalTimeouts();

    verify(signalStore).findTimedOutSignalJobs(any(Instant.class), eq(17), isNull());
  }

  @Test
  void emptySignalTimeoutProbeDoesNotAcquireLease() {
    SingletonLeaseService leaseService = Mockito.mock(SingletonLeaseService.class);
    JobTimeoutHandler leasedHandler =
        newLeasedHandler(leaseService, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of());

    leasedHandler.scanSignalTimeouts();

    verify(signalStore).findTimedOutSignalJobs(any(Instant.class), eq(1), isNull());
    Mockito.verifyNoInteractions(leaseService);
  }

  @Test
  void scanSignalTimeoutsSkippedWhenSingletonLeaseNotHeld() {
    SingletonLeaseService leaseService = Mockito.mock(SingletonLeaseService.class);
    when(leaseService.tryAcquire(anyString(), any(Duration.class))).thenReturn(Optional.empty());
    var expired = expiredWait(waitingJob(UUID.randomUUID(), 0));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of(expired));
    JobTimeoutHandler leasedHandler =
        newLeasedHandler(leaseService, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);

    leasedHandler.scanSignalTimeouts();

    verify(signalStore).findTimedOutSignalJobs(any(Instant.class), eq(1), isNull());
    verify(signalStore, never())
        .findTimedOutSignalJobs(
            any(Instant.class), eq(JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE), isNull());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void signalTimeoutProbeIsRecheckedUnderLeaseAndDoesNotCacheEmptyResults() {
    SingletonLeaseService leaseService = Mockito.mock(SingletonLeaseService.class);
    var lockStore = Mockito.mock(LockStore.class);
    SingletonLease lease = new SingletonLease(lockStore, "signalTimeoutScan", "node-1");
    when(leaseService.tryAcquire(anyString(), any(Duration.class))).thenReturn(Optional.of(lease));
    JobTimeoutHandler leasedHandler =
        newLeasedHandler(leaseService, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);
    var expired = expiredWait(waitingJob(UUID.randomUUID(), 0));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of(), List.of(expired));
    when(signalStore.findTimedOutSignalJobs(
            any(Instant.class), eq(JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE), isNull()))
        .thenReturn(List.of());

    leasedHandler.scanSignalTimeouts();
    Mockito.verifyNoInteractions(leaseService);
    leasedHandler.scanSignalTimeouts();

    var order = Mockito.inOrder(signalStore, leaseService, lockStore);
    order.verify(signalStore, times(2)).findTimedOutSignalJobs(any(Instant.class), eq(1), isNull());
    order.verify(leaseService).tryAcquire("signalTimeoutScan", Duration.ofSeconds(1));
    order
        .verify(signalStore)
        .findTimedOutSignalJobs(
            any(Instant.class), eq(JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE), isNull());
    order.verify(lockStore).unlock("signalTimeoutScan", "node-1");
    Mockito.verifyNoInteractions(jobCrudStore);
  }

  @Test
  void signalTimeoutScanFailureStillReleasesLease() {
    SingletonLeaseService leaseService = Mockito.mock(SingletonLeaseService.class);
    var lockStore = Mockito.mock(LockStore.class);
    SingletonLease lease = new SingletonLease(lockStore, "signalTimeoutScan", "node-1");
    when(leaseService.tryAcquire(anyString(), any(Duration.class))).thenReturn(Optional.of(lease));
    var expired = expiredWait(waitingJob(UUID.randomUUID(), 0));
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), eq(1), isNull()))
        .thenReturn(List.of(expired));
    when(signalStore.findTimedOutSignalJobs(
            any(Instant.class), eq(JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE), isNull()))
        .thenThrow(new IllegalStateException("store down"));

    assertThrows(
        IllegalStateException.class,
        () ->
            newLeasedHandler(leaseService, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE)
                .scanSignalTimeouts());

    verify(lockStore).unlock("signalTimeoutScan", "node-1");
  }

  @Test
  void scanSignalTimeoutsIsolatesPerJobFailuresAndProcessesRemainingJobs() {
    JobTimeoutHandler scanHandler =
        newHandler(
            signalStore, metricsCollector, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);
    UUID poisonedId = new UUID(0L, 1L);
    UUID survivorId = new UUID(0L, 2L);
    JobEntity poisoned = waitingJob(poisonedId, 0);
    JobEntity survivor = waitingJob(survivorId, 0);
    when(signalStore.findTimedOutSignalJobs(any(Instant.class), anyInt(), isNull()))
        .thenReturn(List.of(expiredWait(poisoned), expiredWait(survivor)));
    when(jobCrudStore.findById(poisonedId)).thenThrow(new IllegalStateException("store down"));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    scanHandler.scanSignalTimeouts();

    verify(lifecycleFacade)
        .completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any());
    verify(lifecycleFacade, times(2))
        .handleTimeoutTransition(any(SignalTimeoutException.class), eq(true), any(Supplier.class));
  }

  @Test
  void signalTimeoutPublishesTimedOutMetricWhenFailureIsApplied() {
    JobTimeoutHandler metricsHandler =
        newHandler(null, metricsCollector, JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);
    JobEntity job = waitingJobWithMaxRetries(0);
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    metricsHandler.processSignalTimeout(expiredWait(job), Instant.now());

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(metricsCollector).signalTimedOut(JOB_ID, job.getPublicJobType(), "approval");
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void terminalSignalTimeoutCarriesTimedOutThenFailedUsingScanTime(
      boolean localPublisher, boolean durableEnabled) {
    Instant createdAt = Instant.parse("2026-05-09T12:00:00Z");
    JobTimeoutHandler txHandler =
        newHandler(
            null,
            metricsCollector,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.fixed(createdAt.plusSeconds(31), ZoneOffset.UTC),
            localPublisher ? eventPublisher : null,
            txRegistry,
            durableEnabled);
    JobEntity job = waitingJobWithMaxRetries(0);
    // A null configured duration must be harmless when no timeout event will be published.
    job.setCreatedAt(localPublisher ? createdAt : null);
    job.setSignalTimeout(createdAt.plusSeconds(30));
    when(lifecycleFacade.completeTimeoutFailure(
            any(JobEntity.class), eq(JobStatus.WAITING), eq(true), any(), any()))
        .thenReturn(true);

    Instant scanTime = createdAt.plusSeconds(31);
    txHandler.processSignalTimeout(expiredWait(job), scanTime);

    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(eventPublisher, never()).publish(any());
    assertEquals(job, terminalTimeoutTransition.job());
    if (!localPublisher) {
      assertEquals(durableEnabled ? 1 : 0, terminalTimeoutTransition.eventsBeforeDlq().size());
      if (durableEnabled) {
        JobFailedEvent failed =
            assertInstanceOf(
                JobFailedEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(0));
        assertEquals(1, failed.getRetryAttempt());
      }
      return;
    }
    assertEquals(2, terminalTimeoutTransition.eventsBeforeDlq().size());
    JobSignalTimedOutEvent timedOutEvent =
        assertInstanceOf(
            JobSignalTimedOutEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(0));
    assertEquals(Duration.ofSeconds(30), timedOutEvent.getSignalTimeout());
    assertEquals(scanTime, timedOutEvent.getTimestamp());
    JobFailedEvent failedEvent =
        assertInstanceOf(JobFailedEvent.class, terminalTimeoutTransition.eventsBeforeDlq().get(1));
    assertEquals(scanTime, failedEvent.getTimestamp());
    assertEquals("Signal timeout exceeded for key: approval", failedEvent.getErrorMessage());
    assertEquals(1, failedEvent.getRetryAttempt());
  }

  @Test
  void signalTimeoutRacePathDoesNotEscalateToDlqWhenScheduleRetryLoses() {
    handler =
        newHandler(
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE,
            Clock.systemUTC(),
            eventPublisher);
    JobEntity job = waitingJobWithMaxRetries(3);
    Instant now = Instant.now();
    when(jobRetryStore.retryWaitingAfterSignalTimeout(
            eq(JOB_ID), anyString(), any(Instant.class), eq(0), eq(4)))
        .thenReturn(false);

    handler.processSignalTimeout(expiredWait(job), now);

    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(JobEntity.class), any(), eq(false), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"version", "different elapsed deadline", "future deadline"})
  void signalTimeoutSkipsAnObsoleteScanBeforeChargingOrCompleting(String change) {
    JobEntity scanned = waitingJobWithMaxRetries(1);
    JobEntity current = waitingJobWithMaxRetries(1);
    switch (change) {
      case "version" -> current.setVersion(5);
      case "different elapsed deadline" -> current.setSignalTimeout(Instant.EPOCH.plusSeconds(1));
      case "future deadline" -> {
        current.setSignalTimeout(Instant.now().plusSeconds(60));
        scanned.setSignalTimeout(current.getSignalTimeout());
      }
      default -> throw new AssertionError(change);
    }
    handler.processSignalTimeout(expiredWait(scanned), Instant.now());
    Mockito.verifyNoInteractions(jobRetryStore);
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"newer claim canceled", "orphan reset then pending cancel"})
  void handedBackTimeoutDoesNotReleaseAnotherCancelsHold(String scenario) throws Exception {
    JobEntity canceled = jobWithMaxRetries(3);
    canceled.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(canceled));
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(false);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    attempt.workerEnded();
    invokeHardTimeout(attempt, mock(Future.class));
    assertTrue(attempt.isSuperseded(), scenario);
    Mockito.verifyNoInteractions(record, release);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void handedBackTimeoutAttributesOnlyItsClaim(boolean exact) throws Exception {
    JobEntity canceled = jobWithMaxRetries(3);
    canceled.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(canceled));
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(exact);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    attempt.workerEnded();
    invokeHardTimeout(attempt, mock(Future.class));
    assertTrue(attempt.isSuperseded());
    verify(record, times(exact ? 1 : 0)).run();
    verify(release, times(exact ? 1 : 0)).run();
  }

  @Test
  void hardTimeoutThatFindsTheJobCanceledAfterTheWorkerEnded_finishesTheCancel() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    job.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(true);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    assertFalse(attempt.workerEnded());

    invokeHardTimeout(attempt, mock(Future.class));

    verify(record).run();
    verify(release).run();
    verify(jobCrudStore, never()).getJobStatus(any());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void hardTimeoutThatFindsTheJobCanceledWhileTheWorkerRuns_leavesTheCancelToTheWorker()
      throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    job.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(true);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();

    invokeHardTimeout(attempt, mock(Future.class));

    Mockito.verifyNoInteractions(record, release);
    assertTrue(attempt.workerEnded());
  }

  @Test
  void hardTimeoutBeforeTheWorkerStarted_releasesTheHoldOfACanceledJob() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    job.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(true);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);

    invokeHardTimeout(attempt, mock(Future.class));

    verify(release).run();
    Mockito.verifyNoInteractions(record);
  }

  @Test
  void hardTimeoutThatFindsAnotherEndState_leavesTheAttemptAlone() throws Exception {
    JobEntity job = jobWithMaxRetries(3);
    job.setStatus(JobStatus.PENDING);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);

    invokeHardTimeout(attempt, mock(Future.class));

    Mockito.verifyNoInteractions(record, release);
    verify(jobCrudStore, never()).getJobStatus(any());
  }

  @ParameterizedTest
  @CsvSource({"retry, true", "retry, false", "terminal, true", "terminal, false"})
  void hardTimeoutMissFinishesOnlyAnExactOwnedCancel(String write, boolean canceled)
      throws Exception {
    boolean terminal = write.equals("terminal");
    if (terminal) {
      missTerminalTimeoutWrite();
      when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L)).thenReturn(canceled);
    } else {
      missRetryTimeoutWrite(canceled);
    }
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    attempt.workerEnded();

    invokeHardTimeout(attempt, mock(Future.class));

    verify(record, times(canceled ? 1 : 0)).run();
    verify(release, times(canceled ? 1 : 0)).run();
    if (!terminal) verify(jobCrudStore, never()).wasCanceledUnderClaim(any(), anyLong());
  }

  @Test
  void hardTimeoutWriteThatMissesWhileTheWorkerRuns_leavesTheCancelToTheWorker() throws Exception {
    missRetryTimeoutWrite(true);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();

    invokeHardTimeout(attempt, mock(Future.class));

    Mockito.verifyNoInteractions(record, release);
    assertTrue(attempt.workerEnded());
  }

  @Test
  void cooperativeTimeoutThatLosesToACancel_leavesTheCheckToTheWorker() {
    // The worker checks for the cancel itself once the cooperative transition returns.
    JobEntity job = jobWithMaxRetries(3, 7L);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(() -> {}, release);
    attempt.requestCancellation();
    assertTrue(attempt.claimTimeoutForWorker());

    handler.processCooperativeTimeout(attempt);

    assertTrue(attempt.isSuperseded());
    verify(jobRetryStore).retryClaim(retryRequest(7L, 0));
    verify(jobCrudStore, never()).getJobStatus(any());
    Mockito.verifyNoInteractions(release);
  }

  @Test
  void interruptedWatchdog_finishesTheCancelWithTheInterruptClearedAndRestoresIt()
      throws Exception {
    missTerminalTimeoutWrite();
    List<Boolean> interruptedDuring = new ArrayList<>();
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L))
        .thenAnswer(
            invocation -> {
              interruptedDuring.add(Thread.currentThread().isInterrupted());
              return true;
            });
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    attempt.attachCancelFinish(
        () -> interruptedDuring.add(Thread.currentThread().isInterrupted()),
        () -> interruptedDuring.add(Thread.currentThread().isInterrupted()));
    attempt.workerStarted();
    attempt.workerEnded();

    Thread.currentThread().interrupt();
    try {
      invokeHardTimeout(attempt, mock(Future.class));
    } finally {
      assertTrue(Thread.interrupted(), "the watchdog's interrupt must be restored");
    }

    assertEquals(List.of(false, false, false), interruptedDuring);
  }

  @Test
  void failedReReadAfterAMissedWrite_isLoggedAndLeavesTheHoldToItsExpiry() throws Exception {
    missTerminalTimeoutWrite();
    when(jobCrudStore.wasCanceledUnderClaim(JOB_ID, 7L))
        .thenThrow(new IllegalStateException("store down"));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.now(), 0, 7L, "node-1");
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(() -> {}, release);
    attempt.workerStarted();
    attempt.workerEnded();

    assertDoesNotThrow(() -> invokeHardTimeout(attempt, mock(Future.class)));

    Mockito.verifyNoInteractions(release);
  }

  private void missRetryTimeoutWrite(boolean canceled) {
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(jobWithMaxRetries(3, 7L)));
    when(jobRetryStore.retryClaim(retryRequest(7L, 0)))
        .thenReturn(canceled ? ClaimRetryResult.CANCELED_UNDER_CLAIM : ClaimRetryResult.SUPERSEDED);
  }

  private void missTerminalTimeoutWrite() {
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(jobWithMaxRetries(0, 7L)));
    when(lifecycleFacade.completeTimeoutFailure(
            any(), eq(JobStatus.RUNNING), eq(false), any(), any()))
        .thenReturn(false);
  }

  private static ClaimRetry retryRequest(long claimSeq, int baseline) {
    return retryRequest(claimSeq, baseline, false);
  }

  private static ClaimRetry retryRequest(long claimSeq, int baseline, boolean alreadyCharged) {
    return argThat(
        retry ->
            retry.jobId().equals(JOB_ID)
                && retry.claimSeq() == claimSeq
                && retry.expectedAttempts() == baseline
                && retry.alreadyCharged() == alreadyCharged);
  }

  private JobEntity jobWithMaxRetries(int maxRetries) {
    return jobWithMaxRetries(maxRetries, 0L);
  }

  private JobEntity jobWithMaxRetries(int maxRetries, long claimSeq) {
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setClaimSeq(claimSeq);
    job.setMaxRetries(maxRetries);
    job.setStatus(JobStatus.RUNNING);
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    return job;
  }

  private static ExpiredSignalWait expiredWait(JobEntity job) {
    return new ExpiredSignalWait(
        job.getId(), job.getSignalKey(), job.getSignalTimeout(), job.getVersion());
  }

  private JobEntity waitingJobWithMaxRetries(int maxRetries) {
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setVersion(4);
    job.setMaxRetries(maxRetries);
    job.setStatus(JobStatus.WAITING);
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setSignalKey("approval");
    job.setSignalTimeout(Instant.EPOCH);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    lenient().when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    return job;
  }

  private JobEntity waitingJob(UUID id, int maxRetries) {
    JobEntity job = new JobEntity();
    job.setId(id);
    job.setVersion(4);
    job.setMaxRetries(maxRetries);
    job.setStatus(JobStatus.WAITING);
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setSignalKey("approval");
    job.setSignalTimeout(Instant.now().minusSeconds(1));
    job.setBackoffPolicy(BackoffPolicy.NONE);
    lenient().when(jobCrudStore.findById(id)).thenReturn(Optional.of(job));
    return job;
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore, MetricsCollector metricsCollector, int signalTimeoutBatchSize) {
    return newHandler(signalStore, metricsCollector, signalTimeoutBatchSize, Clock.systemUTC());
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      Clock clock) {
    return newHandler(signalStore, metricsCollector, signalTimeoutBatchSize, clock, null, null);
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      Clock clock,
      InternalEventPublisher eventPublisher) {
    return newHandler(
        signalStore, metricsCollector, signalTimeoutBatchSize, clock, eventPublisher, null);
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      Clock clock,
      InternalEventPublisher eventPublisher,
      TransactionSynchronizationRegistry txRegistry) {
    return newHandler(
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        clock,
        eventPublisher,
        txRegistry,
        null);
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      Clock clock,
      InternalEventPublisher eventPublisher,
      TransactionSynchronizationRegistry txRegistry,
      ErrorSanitizer errorSanitizer) {
    return new JobTimeoutHandler(
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        txRegistry,
        null,
        errorSanitizer);
  }

  private JobTimeoutHandler newHandler(
      SignalStore signalStore,
      MetricsCollector metricsCollector,
      int signalTimeoutBatchSize,
      Clock clock,
      InternalEventPublisher eventPublisher,
      TransactionSynchronizationRegistry txRegistry,
      boolean durableEventsEnabled) {
    return new JobTimeoutHandler(
        new JakartaAfterCommitRegistrar(txRegistry),
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        clock,
        eventPublisher,
        signalStore,
        metricsCollector,
        signalTimeoutBatchSize,
        0L,
        null,
        null,
        null,
        120,
        durableEventsEnabled);
  }

  private JobTimeoutHandler newLeasedHandler(
      SingletonLeaseService singletonLeaseService, int batchSize) {
    return new JobTimeoutHandler(
        new JakartaAfterCommitRegistrar(null),
        jobCrudStore,
        jobRetryStore,
        jobBatchStatusStore,
        lifecycleFacade,
        80,
        60L,
        Clock.systemUTC(),
        null,
        signalStore,
        metricsCollector,
        batchSize,
        0L,
        singletonLeaseService,
        null,
        null,
        1);
  }

  @Test
  void scheduledHardTimeoutUsesCapturedClaimInsteadOfFreshClaim() {
    JobEntity claimed = new JobEntity();
    claimed.setId(JOB_ID);
    claimed.setTimeoutSec(30);
    claimed.setClaimSeq(7L);
    claimed.setPickedBy("node-1");
    JobEntity readSnapshot = new JobEntity();
    readSnapshot.setId(JOB_ID);
    readSnapshot.setStatus(JobStatus.RUNNING);
    readSnapshot.setClaimSeq(7L);
    readSnapshot.setAttempts(0);
    readSnapshot.setMaxRetries(3);
    var scheduler = mock(ScheduledExecutorService.class);
    var future = mock(Future.class);
    var hard = ArgumentCaptor.forClass(Runnable.class);
    Instant start = Instant.now();
    Attempt attempt =
        handler.newAttempt(
            claimed.getId(),
            claimed.getTimeoutSec(),
            start,
            claimed.getAttempts(),
            claimed.getClaimSeq(),
            claimed.getPickedBy());
    handler.scheduleTimeoutMonitoring(attempt, future, scheduler, start);
    verify(scheduler, times(2)).schedule(hard.capture(), anyLong(), eq(TimeUnit.SECONDS));
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(readSnapshot));
    // A newer claim took over after the read. The write must still use the captured fence.
    when(jobRetryStore.retryClaim(retryRequest(7L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);

    hard.getAllValues().get(1).run();
    assertTrue(attempt.isSuperseded());
    verify(jobRetryStore).retryClaim(retryRequest(7L, 0));

    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void exhaustedHardTimeoutUsesCapturedFenceForCompletion() {
    JobEntity fresh = new JobEntity();
    fresh.setId(JOB_ID);
    fresh.setJobType(JobExecutionType.SINGLE);
    fresh.setStatus(JobStatus.RUNNING);
    fresh.setClaimSeq(7L);
    fresh.setMaxRetries(0);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(fresh));
    when(lifecycleFacade.completeTimeoutFailure(any(), any(), anyBoolean(), any(), any()))
        .thenReturn(false);
    handler.processHardTimeout(JOB_ID, TIMEOUT_SEC, 7L, "original-node");
    var completed = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .completeTimeoutFailure(
            completed.capture(), eq(JobStatus.RUNNING), eq(false), any(), any());
    assertEquals(7L, completed.getValue().getClaimSeq().longValue());
    assertEquals("original-node", completed.getValue().getPickedBy());
    verify(jobRetryStore, never()).retryClaim(any(ClaimRetry.class));
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void scheduledAttempt_receivesUserCancelUntilHandlesCancelled() {
    // Only registered attempts receive user cancellation, until their handles are cancelled.
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7, "node-1");
    var handles =
        handler.scheduleTimeoutMonitoring(attempt, mock(Future.class), scheduler, Instant.EPOCH);
    assertTrue(handler.requestUserCancel(JOB_ID));
    assertTrue(attempt.isUserCancelRequested());
    handles.cancel();
    Attempt unscheduled = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 8, "node-1");
    assertFalse(handler.requestUserCancel(JOB_ID));
    assertFalse(unscheduled.isUserCancelRequested());
  }

  @Test
  void requestUserCancel_reachesEveryLocalAttemptOfTheJob() {
    // Cancellation reaches overlapping attempts of one job without touching another job.
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    Attempt first = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7, "node-1");
    Attempt second = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 8, "node-1");
    Attempt other = handler.newAttempt(UUID.randomUUID(), 30, Instant.EPOCH, 0, 9, "node-1");
    for (Attempt attempt : List.of(first, second, other)) {
      handler.scheduleTimeoutMonitoring(attempt, mock(Future.class), scheduler, Instant.EPOCH);
    }
    assertTrue(handler.requestUserCancel(JOB_ID));
    assertTrue(first.isUserCancelRequested());
    assertTrue(second.isUserCancelRequested());
    assertFalse(other.isUserCancelRequested());
  }

  @Test
  void localAttemptsStartedBefore_returnsOlderAttemptsWithoutUserCancel() {
    // Only older attempts without a prior user stop appear in the polling snapshot.
    Instant cutoff = Instant.EPOCH.plusSeconds(10);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    Attempt old = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7, "node-1");
    Attempt canceled = handler.newAttempt(UUID.randomUUID(), 30, Instant.EPOCH, 0, 8, "node-1");
    Attempt recent =
        handler.newAttempt(UUID.randomUUID(), 30, cutoff.plusSeconds(1), 0, 9, "node-1");
    for (Attempt attempt : List.of(old, canceled, recent)) {
      handler.scheduleTimeoutMonitoring(
          attempt, mock(Future.class), scheduler, attempt.executionStartTime());
    }
    canceled.requestUserCancel();
    assertEquals(List.of(old), handler.localAttemptsStartedBefore(cutoff));
  }

  @Test
  void failedSchedule_leavesNoLocalAttempt() {
    // A failed hard-timeout schedule cannot leave an attempt registered locally.
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    ScheduledFuture<?> soft = mock(ScheduledFuture.class);
    doReturn(soft)
        .doThrow(new IllegalStateException("rejected"))
        .when(scheduler)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.SECONDS));
    Attempt attempt = handler.newAttempt(JOB_ID, 30, Instant.EPOCH, 0, 7, "node-1");
    assertThrows(
        IllegalStateException.class,
        () ->
            handler.scheduleTimeoutMonitoring(
                attempt, mock(Future.class), scheduler, Instant.EPOCH));
    assertTrue(handler.localAttemptsStartedBefore(Instant.MAX).isEmpty());
    assertFalse(handler.requestUserCancel(JOB_ID));
  }

  private static void beginTrackedHistory(
      Attempt attempt, AttemptHistory.Claim claim, ClaimExecutionAuditStore audit) {
    var services =
        new AttemptHistory.Services(
            mock(JobStore.class), mock(ExecutionObserver.class), null, audit);
    when(audit.beginClaimExecution(
            claim.id(),
            claim.jobId(),
            claim.claimSeq(),
            claim.nodeId(),
            claim.number(),
            claim.startedAt()))
        .thenReturn(true);
    assertTrue(
        attempt.history.beginTracked(
            services,
            claim,
            Supplier::get,
            ignored -> {
              throw new AssertionError("unexpected cancellation");
            }));
  }
}
