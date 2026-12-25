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

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static run.ratchet.ri.core.internal.StateFlusherMocks.mockStateFlusher;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logging.MDC;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;
import run.ratchet.api.CircuitBreakerProtected;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SerializableBiConsumer;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.api.SignalDecision;
import run.ratchet.api.event.JobCallbackFailedEvent;
import run.ratchet.api.event.JobCompletedEvent;
import run.ratchet.api.event.JobDlqEvent;
import run.ratchet.api.event.JobExecutionTimedOutEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobStartedEvent;
import run.ratchet.api.exception.AttemptSupersededException;
import run.ratchet.api.exception.CancellationRequestedException;
import run.ratchet.api.exception.CircuitBreakerOpenException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.api.exception.SignalOutcomeHydrationException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.cdi.DefaultRetryPolicy;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.DefaultResultPersistenceStrategy;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JBossLoggingJobLogger;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.RetryBufferManager;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobSecurityValidator;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.CircuitBreakerExceptionFilter;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.EncryptionContext;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.JobLogger;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.ResilienceStrategy;
import run.ratchet.spi.ResultPersistenceStrategy;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.BatchAssociationChanged;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.ClaimRetryResult;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.tck.api.ManualScheduler;

@ExtendWith(MockitoExtension.class)
class JobTaskTest {

  private final ScheduledExecutorService holdReleaseScheduler =
      mock(ScheduledExecutorService.class);
  private final ScheduledExecutorService permitReleaseScheduler =
      mock(ScheduledExecutorService.class);

  private final ScheduledExecutorService outcomeScheduler = mock(ScheduledExecutorService.class);
  private final AtomicLong outcomeClock = new AtomicLong();
  private AttemptWrites writes;
  private final List<Runnable> outcomePending = new ArrayList<>();
  private final List<Long> outcomeDelays = new ArrayList<>();

  private void recordOutcomeRetries() {
    doAnswer(
            invocation -> {
              outcomePending.add(invocation.getArgument(0));
              outcomeDelays.add(TimeUnit.NANOSECONDS.toMillis(invocation.getArgument(1)));
              return null;
            })
        .when(outcomeScheduler)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));
  }

  private void runOutcomeRetry() {
    outcomeClock.addAndGet(
        TimeUnit.MILLISECONDS.toNanos(outcomeDelays.get(outcomeDelays.size() - 1)));
    outcomePending.remove(0).run();
  }

  private void runOutcomeRetryOffWorker() throws Exception {
    runOffWorker(this::runOutcomeRetry);
  }

  private static void runOffWorker(Runnable action) throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(action).get(5, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }

  private static final String CONTINUATION_NS = "ratchet.continuation";
  private static final ThreadLocal<Runnable> CONTINUATION_PAYLOAD = new ThreadLocal<>();

  public static String continuationPayload() {
    CONTINUATION_PAYLOAD.get().run();
    return "ignored";
  }

  private record ContinuationScenario(
      JobEntity job,
      JobStateStore store,
      Attempt attempt,
      JobExecutionEntity execution,
      ResultPersistenceStrategy results) {}

  private ContinuationScenario continuationScenario(Runnable payload, int limit) throws Exception {
    return continuationScenario(payload, limit, TracingCollector.NoOpExecutionScope.INSTANCE);
  }

  @SuppressWarnings("unchecked")
  private ContinuationScenario continuationScenario(
      Runnable payload, int limit, TracingCollector.ExecutionScope scope) throws Exception {
    ResultPersistenceStrategy results = mock(ResultPersistenceStrategy.class);
    jobTask =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            new JobPayloadInvoker(beanResolver, classPolicy),
            new JobTransaction(),
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> noopLogger(),
            results,
            null,
            new JsonbTestPayloadSerializer(),
            checkpointRegistrar,
            jobStateFlusher,
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            FIXED_CLOCK,
            null,
            RatchetOptions.builder().execution(e -> e.maxContinuations(limit)).build());
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setStatus(JobStatus.RUNNING);
    job.setLastError("previous failure");
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "continuationPayload",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    // Lenient: a claim parked at the permit stops before execution recording.
    lenient().when(observabilityFacade.startExecutionScope(any(JobEntity.class))).thenReturn(scope);
    jobTask.attach(attempt);
    JobExecutionEntity execution = JobExecutionEntity.start(JOB_UUID, 1, "node-1");
    lenient()
        .when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
        .thenReturn(execution);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    lenient()
        .when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    JobStateStore store = mock(JobStateStore.class);
    lenient().when(jobStore.capability(JobStateStore.class)).thenReturn(Optional.of(store));
    CONTINUATION_PAYLOAD.set(payload);
    return new ContinuationScenario(job, store, attempt, execution, results);
  }

  private ContinuationScenario hydratedClaimScenario(Runnable body) throws Exception {
    return hydratedClaimScenario(body, null);
  }

  private ContinuationScenario hydratedClaimScenario(Runnable body, String businessKey)
      throws Exception {
    var scenario = continuationScenario(body, 2);
    scenario.job().setBusinessKey(businessKey);
    scenario.job().setAttempts(3);
    initJobTaskFromClaimWithDefaultStubs(attemptFenceClaim(businessKey), scenario.job());
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1");
    jobTask.attach(attempt);
    return new ContinuationScenario(
        scenario.job(), scenario.store(), attempt, scenario.execution(), scenario.results());
  }

  private static JobClaimDto attemptFenceClaim() {
    return attemptFenceClaim(null);
  }

  private static JobClaimDto attemptFenceClaim(String businessKey) {
    return new JobClaimDto(
        JOB_UUID,
        JobStatus.RUNNING,
        JobExecutionType.SINGLE,
        JobPriority.NORMAL,
        Instant.EPOCH,
        1,
        30,
        "node-1",
        Instant.EPOCH,
        businessKey,
        2,
        3,
        null,
        null,
        7L);
  }

  @Test
  void successUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    var scenario = hydratedClaimScenario(() -> {});
    when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
    when(lifecycleFacade.completeSuccess(
            eq(scenario.job()), any(), any(), any(), any(), anyLong(), anyLong(), eq(2)))
        .thenReturn(false);

    jobTask.call();

    verify(lifecycleFacade)
        .completeSuccess(
            eq(scenario.job()), any(), any(), any(), any(), anyLong(), anyLong(), eq(2));
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(3, scenario.job().getAttempts());
  }

  @Test
  void queueWaitStartsWhenTheJobWasDue() throws Exception {
    Assertions.assertEquals(
        3_600_000L,
        queueWaitOf(FIXED_NOW.minusSeconds(3600), null),
        "a job due an hour ago and claimed 5 ms ago");
  }

  @Test
  void queueWaitOfASignalJobStartsWhenTheSignalArrived() throws Exception {
    Assertions.assertEquals(
        2_000L, queueWaitOf(FIXED_NOW.minusSeconds(86_400), FIXED_NOW.minusSeconds(2)));
  }

  @Test
  void queueWaitOfARetriedSignalJobStartsWhenTheRetryWasDue() throws Exception {
    Assertions.assertEquals(
        2_000L, queueWaitOf(FIXED_NOW.minusSeconds(2), FIXED_NOW.minusSeconds(86_400)));
  }

  @Test
  void queueWaitIsNotNegativeWhenClocksDiffer() throws Exception {
    Assertions.assertEquals(0L, queueWaitOf(FIXED_NOW.plusSeconds(2), null));
  }

  @Test
  void queueWaitIsUnknownWithoutADueTime() throws Exception {
    Assertions.assertNull(queueWaitOf(null, null));
  }

  /** Runs a job that was claimed 5 ms ago and returns the queue wait it stores. */
  private Long queueWaitOf(Instant scheduledTime, Instant signalDeliveredAt) throws Exception {
    var scenario = hydratedClaimScenario(() -> {});
    scenario.job().setScheduledTime(scheduledTime);
    scenario.job().setSignalDeliveredAt(signalDeliveredAt);
    scenario.job().setPickedAt(FIXED_NOW.minusMillis(5));
    when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
    ArgumentCaptor<Long> queueWait = ArgumentCaptor.forClass(Long.class);
    when(lifecycleFacade.completeSuccess(
            eq(scenario.job()), any(), any(), any(), any(), anyLong(), queueWait.capture(), eq(2)))
        .thenReturn(true);

    jobTask.call();

    Assertions.assertEquals(
        queueWait.getValue(), scenario.job().getQueueWaitMs(), "the success callback sees it too");
    return queueWait.getValue();
  }

  @Test
  void minimalSuccessUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    var scenario = hydratedClaimScenario(() -> {});
    when(scenario.results().serialize(any(), any()))
        .thenReturn(new SerializedJobResult("\"text\"", "java.lang.String"));
    when(lifecycleFacade.completeSuccess(
            eq(scenario.job()), any(), any(), any(), any(), anyLong(), anyLong(), eq(2)))
        .thenThrow(new IllegalStateException(new SQLException("refused text", "22P05")));
    when(lifecycleFacade.completeSuccessMinimal(
            eq(scenario.job()), any(), any(), anyLong(), anyLong(), eq(2)))
        .thenReturn(false);

    jobTask.call();

    verify(lifecycleFacade)
        .completeSuccessMinimal(eq(scenario.job()), any(), any(), anyLong(), anyLong(), eq(2));
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
  }

  @Test
  void nonRetryableFailureUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void continuationLimitUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    var scenario = hydratedClaimScenario(() -> JobContext.current().requestContinuation());
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void dlqChargesTheFailureAgainstTheOriginalClaimAttempts() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    scenario.job().setAttempts(5);
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(false);
    AtomicInteger writtenAttempts = new AtomicInteger();
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenAnswer(
            invocation -> {
              writtenAttempts.set(invocation.getArgument(0, JobEntity.class).getAttempts());
              return true;
            });

    jobTask.call();

    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    Assertions.assertEquals(3, writtenAttempts.get());
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
  }

  @Test
  void watchdogClaimBeforeWorkerHoldDefersWithoutCharge() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    AtomicBoolean claimed = new AtomicBoolean();
    when(errorSanitizer.sanitize(failure))
        .thenAnswer(
            invocation -> {
              if (claimed.compareAndSet(false, true)) {
                Assertions.assertTrue(scenario.attempt().claimTimeoutForWatchdog());
              }
              return "safe body failure";
            });

    jobTask.call();

    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(3, scenario.job().getAttempts());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(failure.getClass().getName(), scenario.execution().getErrorClass());
    Assertions.assertEquals("safe body failure", scenario.execution().getErrorMessage());
  }

  @Test
  void workerHoldStopsWatchdogFromOverridingDlqDecision() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(retryPolicy.shouldRetry(3, failure))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              return false;
            });
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertFalse(scenario.attempt().handBackTimeoutToWatchdog());
    Assertions.assertTrue(scenario.attempt().holdTimeoutForWorker());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void nonRetryableFailureHoldsTimeoutBeforeItsWrite() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  private static final RuntimeException RETRY_BODY_FAILURE =
      new IllegalStateException("retry body");

  private ContinuationScenario failureTransitionScenario() throws Exception {
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw RETRY_BODY_FAILURE;
            },
            "held");
    scenario.job().setMaxRetries(4);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    scenario.job().setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    return scenario;
  }

  private ContinuationScenario retryTransitionScenario() throws Exception {
    var scenario = failureTransitionScenario();
    when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ofSeconds(10));
    return scenario;
  }

  private static ClaimRetry retryRequest(long claimSeq, int baseline) {
    return retryRequest(claimSeq, baseline, null);
  }

  private static ClaimRetry retryRequest(long claimSeq, int baseline, Instant scheduledTime) {
    return argThat(
        retry ->
            retry != null
                && retry.jobId().equals(JOB_UUID)
                && retry.claimSeq() == claimSeq
                && retry.expectedAttempts() == baseline
                && !retry.alreadyCharged()
                && (scheduledTime == null || scheduledTime.equals(retry.scheduledTime())));
  }

  private void deferReschedule() {
    recordOutcomeRetries();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("worker write"))
        .thenThrow(new RatchetTransientStoreException("inline retry"))
        .thenReturn(ClaimRetryResult.SCHEDULED);
  }

  private void assertNoForcedFailure() {
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class), anyBoolean());
    Assertions.assertNull(CallbackRecorder.failure);
    verify(validationFacade, never())
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
  }

  private void assertRetryLanded() {
    verify(observabilityFacade).publishEvent(any(JobRetryingEvent.class));
    verify(observabilityFacade)
        .recordJobFailure(
            argThat(
                snapshot ->
                    snapshot.getStatus() == JobStatus.PENDING && snapshot.getAttempts() == 3),
            eq(RETRY_BODY_FAILURE),
            eq(3));
  }

  @Test
  void transientRescheduleLandsWithKeptDecisionAndSnapshot() throws Exception {
    var scenario = retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    JobStatus workerStatus = scenario.job().getStatus();
    runOutcomeRetry();
    ArgumentCaptor<JobRetryingEvent> event = ArgumentCaptor.forClass(JobRetryingEvent.class);
    verify(observabilityFacade).publishEvent(event.capture());
    Assertions.assertEquals(FIXED_NOW.plusSeconds(10), event.getValue().getScheduledTime());
    Assertions.assertEquals(FIXED_NOW, event.getValue().getTimestamp());
    var retries = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobStore, times(3)).retryClaim(retries.capture());
    Assertions.assertEquals(
        List.of(FIXED_NOW.plusSeconds(10), FIXED_NOW.plusSeconds(10), FIXED_NOW.plusSeconds(10)),
        retries.getAllValues().stream().map(ClaimRetry::scheduledTime).toList());
    Assertions.assertEquals(1, retries.getAllValues().stream().distinct().count());
    Assertions.assertEquals(2, retries.getValue().expectedAttempts());
    Assertions.assertEquals(3, retries.getValue().attemptsToStore());
    verify(retryPolicy).getDelay(3);
    verify(observabilityFacade)
        .recordJobFailure(
            argThat(
                copy ->
                    copy != scenario.job()
                        && copy.getAttempts() == 3
                        && copy.getStatus() == JobStatus.PENDING),
            eq(RETRY_BODY_FAILURE),
            eq(3));
    Assertions.assertEquals(workerStatus, scenario.job().getStatus());
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void transientRescheduleExactCancelFinishesAndReleasesHold() throws Exception {
    var scenario = retryTransitionScenario();
    scenario.job().setBusinessKey("held");
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    deferReschedule();
    jobTask.call();
    race.cancel();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    runOutcomeRetry();
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    Assertions.assertFalse(race.held().get());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    assertNoForcedFailure();
  }

  @Test
  void transientRescheduleMissWithoutCancelIsSuperseded() throws Exception {
    var scenario = retryTransitionScenario();
    scenario.job().setBusinessKey("held");
    deferReschedule();
    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SUPERSEDED);
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    runOutcomeRetryOffWorker();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    assertNoForcedFailure();
  }

  @Test
  void transientAtomicRetryRepeatsTheSameDecisionAndLands() throws Exception {
    retryTransitionScenario();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("retry rolled back"))
        .thenReturn(ClaimRetryResult.SCHEDULED);
    jobTask.call();
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2));
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    assertRetryLanded();
    assertNoForcedFailure();
  }

  @Test
  void committedAtomicRetryWithLostResponseDoesNotChargeOrPublishAgain() throws Exception {
    var scenario = retryTransitionScenario();
    var storedAttempts = new AtomicInteger(2);
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenAnswer(
            call -> {
              storedAttempts.set(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              throw new RatchetTransientStoreException("retry committed, response lost");
            })
        .thenReturn(ClaimRetryResult.SUPERSEDED);

    jobTask.call();

    Assertions.assertEquals(3, storedAttempts.get());
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2));
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(jobStore, never()).findByIdLatest(JOB_UUID);
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    assertNoForcedFailure();
  }

  @Test
  void workerDelayFailureDefersAcceptedRetryWithoutAnotherCharge() throws Exception {
    retryTransitionScenario();
    when(retryPolicy.getDelay(3))
        .thenThrow(new RatchetTransientStoreException("worker delay"))
        .thenReturn(Duration.ofSeconds(10));
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    verify(retryPolicy, times(2)).getDelay(3);
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    assertRetryLanded();
    verifyNoInteractions(outcomeScheduler);
    assertNoForcedFailure();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nonTransientWorkerDelayFailureStillForcesFailed(boolean linkageError) throws Exception {
    retryTransitionScenario();
    Throwable delayFailure =
        linkageError
            ? new NoClassDefFoundError("worker delay policy")
            : new IllegalStateException("worker delay");
    when(retryPolicy.getDelay(3)).thenThrow(delayFailure);
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(
            argThat(job -> job.getClaimSeq() == 7L && job.getAttempts() == 3),
            eq(JobStatus.RUNNING),
            eq(false),
            eq(2));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class), anyBoolean());
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    verifyNoInteractions(outcomeScheduler);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void virtualMachineErrorFromRetryDelayDoesNotForceFailure(boolean deferred) throws Exception {
    var scenario = retryTransitionScenario();
    InternalError fatal = new InternalError("retry delay policy");
    if (deferred) {
      recordOutcomeRetries();
      when(retryPolicy.getDelay(3))
          .thenThrow(new RatchetTransientStoreException("worker delay lookup"))
          .thenThrow(new RatchetTransientStoreException("inline delay lookup"))
          .thenThrow(fatal);

      jobTask.call();
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertSame(
          fatal, Assertions.assertThrows(InternalError.class, this::runOutcomeRetry));
      verify(retryPolicy, times(3)).getDelay(3);
    } else {
      when(retryPolicy.getDelay(3)).thenThrow(fatal);

      Assertions.assertSame(fatal, Assertions.assertThrows(InternalError.class, jobTask::call));
      verify(retryPolicy).getDelay(3);
      verifyNoInteractions(outcomeScheduler);
    }

    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, never()).saveExecution(scenario.execution());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    Assertions.assertEquals(JobStatus.RUNNING, scenario.job().getStatus());
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  private AtomicReference<Instant> useMutableClock() throws ReflectiveOperationException {
    AtomicReference<Instant> now = new AtomicReference<>(FIXED_NOW);
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenAnswer(invocation -> now.get());
    Field field = JobTask.class.getDeclaredField("clock");
    field.setAccessible(true);
    field.set(jobTask, clock);
    return now;
  }

  @Test
  void deferredDelayRetainsTheAcceptedPolicyDecisionAndDeadline() throws Exception {
    failureTransitionScenario();
    var now = useMutableClock();
    recordOutcomeRetries();
    when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE)).thenReturn(true);
    when(retryPolicy.getDelay(3))
        .thenThrow(new RatchetTransientStoreException("worker delay lookup"))
        .thenThrow(new RatchetTransientStoreException("inline delay lookup"))
        .thenThrow(new RatchetTransientStoreException("deferred delay lookup"))
        .thenReturn(Duration.ofSeconds(10));
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    now.set(FIXED_NOW.plusSeconds(5));
    runOutcomeRetryOffWorker();
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();

    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    verify(retryPolicy, times(4)).getDelay(3);
    verify(jobStore).retryClaim(retryRequest(7L, 2, FIXED_NOW.plusSeconds(10)));
    verify(observabilityFacade).scheduleDelayedJobReadyCallback(5_000L);
    assertRetryLanded();
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void policyErrorForcesFailureAgainstOriginalClaim(boolean delayError) throws Exception {
    failureTransitionScenario();
    if (delayError) recordOutcomeRetries();
    if (delayError) {
      when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE)).thenReturn(true);
      when(retryPolicy.getDelay(3))
          .thenThrow(new RatchetTransientStoreException("worker delay lookup"))
          .thenThrow(new RatchetTransientStoreException("inline delay lookup"))
          .thenThrow(new NoClassDefFoundError("delay policy"));
    } else {
      when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE))
          .thenThrow(new NoClassDefFoundError("retry policy"));
    }
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenReturn(true);

    jobTask.call();
    if (delayError) runOutcomeRetryOffWorker();

    verify(lifecycleFacade)
        .completeFailure(
            argThat(job -> job.getClaimSeq() == 7L && job.getAttempts() == 3),
            eq(JobStatus.RUNNING),
            eq(false),
            eq(2));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    if (delayError)
      verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void retryBudgetExhaustedChargesTheTerminalWrite() throws Exception {
    var scenario = failureTransitionScenario();
    scenario.job().setMaxRetries(2);
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<JobEntity> snapshot = ArgumentCaptor.forClass(JobEntity.class);
    InOrder completion = inOrder(lifecycleFacade, observabilityFacade);
    completion
        .verify(lifecycleFacade)
        .completeFailure(snapshot.capture(), eq(JobStatus.RUNNING), eq(false), eq(2));
    completion
        .verify(observabilityFacade)
        .recordJobFailure(snapshot.getValue(), RETRY_BODY_FAILURE, 3);
    Assertions.assertSame(scenario.job(), snapshot.getValue());
    Assertions.assertEquals(3, snapshot.getValue().getAttempts());
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    verify(validationFacade)
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(retryPolicy, never()).shouldRetry(anyInt(), any());
  }

  @Test
  void transientAtomicParentCheckRetriesWithoutFailingJob() throws Exception {
    var scenario = retryTransitionScenario();
    when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE)).thenReturn(true, false);
    UUID parent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(parent);
    // PENDING admits the worker before the preliminary retry check has a transient failure.
    when(jobStore.getJobStatus(parent))
        .thenReturn(JobStatus.PENDING)
        .thenThrow(new RatchetTransientStoreException("batch read"))
        .thenReturn(JobStatus.PENDING);
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);
    jobTask.call();
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    assertRetryLanded();
    assertNoForcedFailure();
  }

  @Test
  void deferredRescheduleStopsWhenBatchParentCloses() throws Exception {
    var scenario = retryTransitionScenario();
    var now = useMutableClock();
    Runnable failureBody = CONTINUATION_PAYLOAD.get();
    CONTINUATION_PAYLOAD.set(
        () -> {
          now.set(FIXED_NOW.plusMillis(137));
          failureBody.run();
        });
    UUID parent = UUID.randomUUID();
    UUID closedParent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(parent);
    when(jobStore.getJobStatus(parent)).thenReturn(JobStatus.PENDING);
    deferReschedule();

    jobTask.call();
    Assertions.assertEquals(137L, scenario.job().getExecutionDurationMs());
    now.set(FIXED_NOW.plusSeconds(5));
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2));
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED));
    AtomicReference<UUID> parentAtFailureWrite = new AtomicReference<>();
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              Assertions.assertEquals(
                  137L, invocation.getArgument(0, JobEntity.class).getExecutionDurationMs());
              parentAtFailureWrite.set(invocation.getArgument(0, JobEntity.class).getDependsOn());
              return true;
            });
    runOutcomeRetryOffWorker();

    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    var completion = inOrder(lifecycleFacade, observabilityFacade);
    completion
        .verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    Assertions.assertEquals(closedParent, parentAtFailureWrite.get());
    completion.verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    verify(retryPolicy).getDelay(3);
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    verify(validationFacade)
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lastResortFailureKeepsClosedParentGuard(boolean reparented) throws Exception {
    var scenario = retryTransitionScenario();
    UUID closedParent = UUID.randomUUID();
    UUID openParent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(closedParent);
    when(jobStore.getJobStatus(closedParent)).thenReturn(JobStatus.PENDING);
    if (reparented) recordOutcomeRetries();

    AtomicReference<UUID> storedParent = new AtomicReference<>(closedParent);
    AtomicReference<JobStatus> storedStatus = new AtomicReference<>(JobStatus.RUNNING);
    Instant due = FIXED_NOW.plusSeconds(10);
    when(jobStore.retryClaim(retryRequest(7L, 2, due)))
        .thenAnswer(
            invocation -> {
              if (storedParent.get().equals(closedParent))
                return ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED);
              storedStatus.set(JobStatus.PENDING);
              return ClaimRetryResult.SCHEDULED;
            });
    List<UUID> guardedParents = new ArrayList<>();
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              JobEntity child = invocation.getArgument(0);
              guardedParents.add(child.getDependsOn());
              if (guardedParents.size() == 1) {
                if (reparented) storedParent.set(openParent);
                throw new IllegalStateException("guarded completion failed");
              }
              if (!storedParent.get().equals(child.getDependsOn()))
                throw new BatchAssociationChanged(child.getId(), storedParent.get());
              storedStatus.set(JobStatus.FAILED);
              return true;
            });
    // A write without the guard would still match the same claim and attempt count.
    lenient()
        .when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenAnswer(
            invocation -> {
              storedStatus.set(JobStatus.FAILED);
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(reparented ? JobStatus.RUNNING : JobStatus.FAILED, storedStatus.get());
    Assertions.assertEquals(List.of(closedParent, closedParent), guardedParents);
    if (reparented) {
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertNull(CallbackRecorder.failure);
      runOutcomeRetryOffWorker();

      Assertions.assertEquals(JobStatus.PENDING, storedStatus.get());
      Assertions.assertEquals(openParent, storedParent.get());
      verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2, due));
      assertRetryLanded();
      Assertions.assertNull(CallbackRecorder.failure);
    } else {
      verify(jobStore).retryClaim(retryRequest(7L, 2, due));
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    }
    verify(lifecycleFacade, times(2))
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    verifyNoUnguardedCompletion();
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void inlineRetryPropagatesFatalClosedParentWriteAndHandsOffRecovery(boolean reparented)
      throws Exception {
    var scenario = retryTransitionScenario();
    UUID originalParent = UUID.randomUUID();
    UUID closedParent = UUID.randomUUID();
    UUID openParent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(originalParent);
    when(jobStore.getJobStatus(originalParent)).thenReturn(JobStatus.PENDING);
    recordOutcomeRetries();
    AtomicReference<UUID> storedParent = new AtomicReference<>(closedParent);
    AtomicReference<JobStatus> storedStatus = new AtomicReference<>(JobStatus.RUNNING);
    Instant due = FIXED_NOW.plusSeconds(10);
    when(jobStore.retryClaim(retryRequest(7L, 2, due)))
        .thenThrow(new RatchetTransientStoreException("initial retry write failed"))
        .thenReturn(ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED))
        .thenAnswer(
            invocation -> {
              storedStatus.set(JobStatus.PENDING);
              return ClaimRetryResult.SCHEDULED;
            });

    AssertionError fatal = new AssertionError("guarded terminal write failed");
    List<UUID> guardedParents = new ArrayList<>();
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              JobEntity child = invocation.getArgument(0);
              UUID parent = child.getDependsOn();
              guardedParents.add(parent);
              if (guardedParents.size() == 1) throw fatal;
              if (!storedParent.get().equals(parent))
                throw new BatchAssociationChanged(child.getId(), storedParent.get());
              storedStatus.set(JobStatus.FAILED);
              return true;
            });
    lenient()
        .when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenAnswer(
            invocation -> {
              storedStatus.set(JobStatus.FAILED);
              return true;
            });

    Assertions.assertSame(fatal, Assertions.assertThrows(AssertionError.class, jobTask::call));

    Assertions.assertEquals(List.of(closedParent), guardedParents);
    Assertions.assertEquals(JobStatus.RUNNING, storedStatus.get());
    Assertions.assertNull(CallbackRecorder.failure);
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2, due));
    verifyNoUnguardedCompletion();
    Assertions.assertEquals(1, outcomePending.size());
    Assertions.assertEquals(List.of(AttemptWrites.FIRST_RETRY_DELAY.toMillis()), outcomeDelays);
    if (reparented) storedParent.set(openParent);
    runOutcomeRetryOffWorker();

    Assertions.assertEquals(List.of(closedParent, closedParent), guardedParents);
    if (reparented) {
      Assertions.assertEquals(JobStatus.RUNNING, storedStatus.get());
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertNull(CallbackRecorder.failure);
      runOutcomeRetryOffWorker();

      Assertions.assertEquals(JobStatus.PENDING, storedStatus.get());
      Assertions.assertEquals(openParent, storedParent.get());
      verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2, due));
      assertRetryLanded();
      Assertions.assertNull(CallbackRecorder.failure);
    } else {
      Assertions.assertEquals(JobStatus.FAILED, storedStatus.get());
      verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2, due));
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    }
    verify(lifecycleFacade, times(2))
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    verifyNoUnguardedCompletion();
    verify(retryPolicy).getDelay(3);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void guardedUnknownCommitChecksItsOriginalTokenBeforeAnotherWrite(boolean ownCommit)
      throws Exception {
    retryTransitionScenario();
    UUID parent = UUID.randomUUID();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("worker retry unavailable"))
        .thenThrow(new RatchetTransientStoreException("inline retry unavailable"))
        .thenReturn(ClaimRetryResult.parentClosed(parent, JobStatus.FAILED));
    recordOutcomeRetries();
    var deadLetters = mock(DeadLetterService.class);
    if (ownCommit)
      when(deadLetters.prepareDlqEvent(any(JobEntity.class), isNull()))
          .thenReturn(mock(JobDlqEvent.class));
    var completions =
        new PostExecutionHandler(null, mock(WorkflowScheduler.class), deadLetters, null, jobStore);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(delegatesTo(completions));

    List<JobCompletionPlan> plans = new ArrayList<>();
    AtomicReference<UUID> winningToken = new AtomicReference<>();
    when(jobStore.commitCompletion(any(JobCompletionPlan.class)))
        .thenAnswer(
            call -> {
              JobCompletionPlan plan = call.getArgument(0);
              plans.add(plan);
              if (plans.size() == 1) {
                winningToken.set(ownCommit ? plan.commitToken() : UUID.randomUUID());
                throw new RatchetTransientStoreException("terminal acknowledgement unavailable");
              }
              return JobCompletionResult.notCommitted();
            });
    List<UUID> proofReads = new ArrayList<>();
    when(jobStore.wasCompletionCommitted(
            eq(JOB_UUID), eq(JobStatus.FAILED), eq(7L), any(UUID.class)))
        .thenAnswer(
            call -> {
              UUID token = call.getArgument(3);
              proofReads.add(token);
              if (proofReads.size() <= 3)
                throw new RatchetTransientStoreException("proof read unavailable");
              return winningToken.get().equals(token);
            });

    jobTask.call();
    runOutcomeRetryOffWorker();
    Assertions.assertEquals(1, plans.size());
    UUID token = plans.get(0).commitToken();
    Assertions.assertNotNull(token);
    Assertions.assertEquals(Collections.nCopies(3, token), proofReads);
    Assertions.assertEquals(1, outcomePending.size());
    Assertions.assertNull(CallbackRecorder.failure);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());

    runOutcomeRetryOffWorker();
    Assertions.assertEquals(Collections.nCopies(4, token), proofReads);
    Assertions.assertEquals(ownCommit ? 1 : 2, plans.size());
    InOrder completionOrder = inOrder(jobStore);
    completionOrder.verify(jobStore).commitCompletion(same(plans.get(0)));
    completionOrder
        .verify(jobStore, times(4))
        .wasCompletionCommitted(JOB_UUID, JobStatus.FAILED, 7L, token);
    if (!ownCommit) completionOrder.verify(jobStore).commitCompletion(same(plans.get(1)));
    for (var plan : plans) {
      Assertions.assertEquals(parent, plan.batchId());
      Assertions.assertTrue(plan.guardBatchAssociation());
      Assertions.assertEquals(7L, plan.expectedClaimSeq());
    }
    if (ownCommit) {
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(observabilityFacade)
          .recordJobFailure(
              argThat(job -> job.getStatus() == JobStatus.FAILED), eq(RETRY_BODY_FAILURE), eq(3));
      verify(deadLetters).recordPreparedDlqTransitionAfterCommit(any(), any());
    } else {
      Assertions.assertNull(CallbackRecorder.failure);
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
      verifyNoInteractions(deadLetters);
    }
    verifyNoUnguardedCompletion();
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @ParameterizedTest(
      name = "ownCommit={0}, revoked={1}, firstReadUnavailable={2}, offWorkerWrite={3}")
  @CsvSource({
    "true, false, false, false",
    "false, false, false, false",
    "true, true, false, false",
    "false, true, false, false",
    "true, false, true, false",
    "true, false, true, true"
  })
  void guardedFatalWriteRecoversOnlyItsOwnCommit(
      boolean ownCommit, boolean revoked, boolean firstReadUnavailable, boolean offWorkerWrite)
      throws Exception {
    var scenario = retryTransitionScenario();
    UUID closedParent = UUID.randomUUID();
    var closed = ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED);
    var retry = when(jobStore.retryClaim(retryRequest(7L, 2)));
    if (offWorkerWrite) {
      retry
          .thenThrow(new RatchetTransientStoreException("worker retry write unavailable"))
          .thenThrow(new RatchetTransientStoreException("inline retry write unavailable"))
          .thenReturn(closed);
    } else {
      retry.thenReturn(closed);
    }
    recordOutcomeRetries();
    var workflow = mock(WorkflowScheduler.class);
    var deadLetters = mock(DeadLetterService.class);
    if (ownCommit) {
      when(deadLetters.prepareDlqEvent(any(JobEntity.class), isNull()))
          .thenReturn(mock(JobDlqEvent.class));
    }
    var completions = new PostExecutionHandler(null, workflow, deadLetters, null, jobStore);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(delegatesTo(completions));

    AssertionError fatal = new AssertionError("guarded write lost its commit response");
    List<JobCompletionPlan> plans = new ArrayList<>();
    AtomicReference<JobStatus> storedStatus = new AtomicReference<>(JobStatus.RUNNING);
    AtomicReference<UUID> committedToken = new AtomicReference<>();
    when(jobStore.commitCompletion(any(JobCompletionPlan.class)))
        .thenAnswer(
            invocation -> {
              JobCompletionPlan plan = invocation.getArgument(0);
              plans.add(plan);
              if (storedStatus.compareAndSet(JobStatus.RUNNING, JobStatus.FAILED)) {
                committedToken.set(ownCommit ? plan.commitToken() : UUID.randomUUID());
                throw fatal;
              }
              return JobCompletionResult.notCommitted();
            });
    List<UUID> proofReads = new ArrayList<>();
    when(jobStore.wasCompletionCommitted(
            eq(JOB_UUID), eq(JobStatus.FAILED), eq(7L), any(UUID.class)))
        .thenAnswer(
            invocation -> {
              UUID token = invocation.getArgument(3);
              proofReads.add(token);
              if (firstReadUnavailable && proofReads.size() == 1)
                throw new RatchetTransientStoreException("completion proof read unavailable");
              return committedToken.get().equals(token);
            });

    long firstDelay = AttemptWrites.FIRST_RETRY_DELAY.toMillis();
    if (offWorkerWrite) {
      jobTask.call();
      Assertions.assertTrue(plans.isEmpty());
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertEquals(List.of(firstDelay), outcomeDelays);

      runOutcomeRetryOffWorker();

      Assertions.assertEquals(List.of(firstDelay, 2 * firstDelay), outcomeDelays);
    } else {
      Assertions.assertSame(fatal, Assertions.assertThrows(AssertionError.class, jobTask::call));
    }

    Assertions.assertEquals(1, plans.size());
    Assertions.assertTrue(proofReads.isEmpty());
    JobCompletionPlan initial = plans.get(0);
    Assertions.assertNotNull(initial.commitToken());
    Assertions.assertEquals(JobStatus.FAILED, storedStatus.get());
    Assertions.assertNull(CallbackRecorder.failure);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertEquals(1, outcomePending.size());
    if (revoked) scenario.attempt().revoke();

    runOutcomeRetryOffWorker();

    if (firstReadUnavailable) {
      Assertions.assertEquals(List.of(initial.commitToken()), proofReads);
      Assertions.assertEquals(1, plans.size());
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertNull(CallbackRecorder.failure);
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
      verifyNoInteractions(deadLetters);
      if (offWorkerWrite)
        Assertions.assertEquals(List.of(firstDelay, 2 * firstDelay, 4 * firstDelay), outcomeDelays);

      runOutcomeRetryOffWorker();
    }
    int proofReadCount = firstReadUnavailable ? 2 : 1;
    Assertions.assertEquals(Collections.nCopies(proofReadCount, initial.commitToken()), proofReads);
    verify(jobStore, times(proofReadCount))
        .wasCompletionCommitted(JOB_UUID, JobStatus.FAILED, 7L, initial.commitToken());
    for (JobCompletionPlan plan : plans) {
      Assertions.assertEquals(closedParent, plan.batchId());
      Assertions.assertEquals(JobStatus.RUNNING, plan.expectedStatus());
      Assertions.assertEquals(JobStatus.FAILED, plan.terminalStatus());
      Assertions.assertEquals(7L, plan.expectedClaimSeq());
      Assertions.assertEquals(2, plan.expectedAttempts());
      Assertions.assertEquals(3, plan.attempts());
      Assertions.assertTrue(plan.guardBatchAssociation());
    }
    Assertions.assertEquals(ownCommit || revoked ? 1 : 2, plans.size());
    if (ownCommit) {
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(validationFacade)
          .validateSecurity(
              argThat(
                  payload ->
                      payload != null
                          && payload.target().equals(CallbackRecorder.class.getName())));
      verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
      verify(deadLetters).recordPreparedDlqTransitionAfterCommit(any(), any());
    } else {
      Assertions.assertNull(CallbackRecorder.failure);
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
      verifyNoInteractions(deadLetters);
    }
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    verify(jobStore, times(offWorkerWrite ? 3 : 1)).retryClaim(retryRequest(7L, 2));
    verifyNoUnguardedCompletion();
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @ParameterizedTest(name = "stopping={0}")
  @ValueSource(booleans = {false, true})
  void refusedFatalGuardedWriteUsesLiveRecoveryOnly(boolean stopping) throws Exception {
    retryTransitionScenario();
    UUID closedParent = UUID.randomUUID();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED));
    when(outcomeScheduler.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenThrow(new RejectedExecutionException("release executor refused recovery"));
    when(outcomeScheduler.isShutdown()).thenReturn(stopping);
    List<String> recoveryOrder = new ArrayList<>();
    List<Long> sleeps = new ArrayList<>();
    jobTask.setRetrySleeper(
        millis -> {
          sleeps.add(millis);
          recoveryOrder.add("delay");
        });
    AssertionError fatal = new AssertionError("guarded write failed");
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              JobEntity child = invocation.getArgument(0);
              Assertions.assertEquals(closedParent, child.getDependsOn());
              Assertions.assertEquals(7L, child.getClaimSeq());
              Assertions.assertEquals(3, child.getAttempts());
              recoveryOrder.add("write");
              if (recoveryOrder.size() == 1) throw fatal;
              return true;
            });

    Assertions.assertSame(fatal, Assertions.assertThrows(AssertionError.class, jobTask::call));

    verify(outcomeScheduler)
        .schedule(
            any(Runnable.class),
            eq(AttemptWrites.FIRST_RETRY_DELAY.toNanos()),
            eq(TimeUnit.NANOSECONDS));
    verifyNoUnguardedCompletion();
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    if (stopping) {
      Assertions.assertEquals(List.of("write"), recoveryOrder);
      Assertions.assertTrue(sleeps.isEmpty());
      Assertions.assertNull(CallbackRecorder.failure);
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    } else {
      Assertions.assertEquals(List.of("write", "delay", "write"), recoveryOrder);
      Assertions.assertEquals(List.of(AttemptWrites.FIRST_RETRY_DELAY.toMillis()), sleeps);
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    }
  }

  @ParameterizedTest(name = "runtime={0}, executor stopped={1}, recovery stopped={2}")
  @CsvSource({
    "true,false,false",
    "false,false,false",
    "true,true,false",
    "false,true,false",
    "true,false,true"
  })
  void initiallyRefusedGuardedFailureKeepsOneRecoveryOwner(
      boolean runtime, boolean executorStopped, boolean recoveryStopped) throws Exception {
    boolean stopping = executorStopped || recoveryStopped;
    retryTransitionScenario();
    UUID parent = UUID.randomUUID();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.parentClosed(parent, JobStatus.FAILED));
    when(outcomeScheduler.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenThrow(new RejectedExecutionException("initial timer refused"));
    when(outcomeScheduler.isShutdown()).thenReturn(executorStopped);
    var writesAttempted = new AtomicInteger();
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            call -> {
              JobEntity child = call.getArgument(0);
              Assertions.assertEquals(parent, child.getDependsOn());
              Assertions.assertEquals(7L, child.getClaimSeq());
              if (writesAttempted.incrementAndGet() <= 2)
                throw new RatchetTransientStoreException("guarded terminal unavailable");
              return true;
            });
    List<Long> sleeps = new ArrayList<>();
    jobTask.setRetrySleeper(sleeps::add);
    if (runtime) writes.startGuardedRecovery(this);
    if (recoveryStopped) writes.stopGuardedRecovery(this);
    try {
      jobTask.call();
      Assertions.assertEquals(runtime || stopping ? 2 : 3, writesAttempted.get());
      Assertions.assertEquals(
          runtime || stopping ? List.of() : List.of(AttemptWrites.FIRST_RETRY_DELAY.toMillis()),
          sleeps);
      outcomeClock.set(AttemptWrites.FIRST_RETRY_DELAY.toNanos() - 1);
      runOffWorker(writes::recoverGuardedOutcome);
      Assertions.assertEquals(runtime || stopping ? 2 : 3, writesAttempted.get());
      outcomeClock.incrementAndGet();
      runOffWorker(writes::recoverGuardedOutcome);
      runOffWorker(writes::recoverGuardedOutcome);
      Assertions.assertEquals(stopping ? 2 : 3, writesAttempted.get());
      if (stopping) {
        Assertions.assertNull(CallbackRecorder.failure);
        verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
      } else {
        Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
        verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
      }
      verify(jobStore).retryClaim(retryRequest(7L, 2));
      verifyNoUnguardedCompletion();
    } finally {
      if (runtime) writes.stopGuardedRecovery(this);
    }
  }

  @Test
  void acceptedGuardedFailureSurvivesLateSchedulerRefusal() throws Exception {
    var timer = mock(ScheduledExecutorService.class);
    var periodic = ArgumentCaptor.forClass(Runnable.class);
    doReturn(mock(ScheduledFuture.class))
        .when(timer)
        .scheduleAtFixedRate(any(Runnable.class), anyLong(), anyLong(), eq(TimeUnit.MILLISECONDS));
    writes = new AttemptWrites(2, jobStore, () -> outcomeScheduler, () -> timer, outcomeClock::get);
    var pools = mock(PoolRegistry.class);
    when(pools.availableCapacitiesByPool(any(JobExecutionType.class))).thenReturn(Map.of());
    var drainer =
        new RetryBufferDrainer(
            mock(RetryBufferManager.class),
            mock(JobSubmissionService.class),
            pools,
            mock(DrainController.class),
            RatchetOptions.defaults(),
            null);
    writes.startGuardedRecovery(this);
    drainer.startWithGuardedOutcomeRecovery(timer, writes::recoverGuardedOutcome);
    try {
      verify(timer)
          .scheduleAtFixedRate(periodic.capture(), anyLong(), anyLong(), eq(TimeUnit.MILLISECONDS));
      retryTransitionScenario();
      UUID closedParent = UUID.randomUUID();
      when(jobStore.retryClaim(retryRequest(7L, 2)))
          .thenThrow(new RatchetTransientStoreException("worker retry write unavailable"))
          .thenThrow(new RatchetTransientStoreException("inline retry write unavailable"))
          .thenReturn(ClaimRetryResult.parentClosed(closedParent, JobStatus.FAILED));
      recordOutcomeRetries();
      var deadLetters = mock(DeadLetterService.class);
      when(deadLetters.prepareDlqEvent(any(JobEntity.class), isNull()))
          .thenReturn(mock(JobDlqEvent.class));
      var completions =
          new PostExecutionHandler(
              null, mock(WorkflowScheduler.class), deadLetters, null, jobStore);
      when(lifecycleFacade.completeFailure(
              any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
          .thenAnswer(delegatesTo(completions));
      AtomicReference<JobCompletionPlan> committed = new AtomicReference<>();
      when(jobStore.commitCompletion(any(JobCompletionPlan.class)))
          .thenAnswer(
              call -> {
                committed.set(call.getArgument(0));
                throw new AssertionError("guarded write lost its commit response");
              });
      when(jobStore.wasCompletionCommitted(
              eq(JOB_UUID), eq(JobStatus.FAILED), eq(7L), any(UUID.class)))
          .thenAnswer(call -> committed.get().commitToken().equals(call.getArgument(3)));

      jobTask.call();

      Assertions.assertNull(committed.get());
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertEquals(List.of(AttemptWrites.FIRST_RETRY_DELAY.toMillis()), outcomeDelays);
      for (ScheduledExecutorService refusing : List.of(outcomeScheduler, timer)) {
        doThrow(new RejectedExecutionException("late scheduler refusal"))
            .when(refusing)
            .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));
      }
      runOutcomeRetryOffWorker();

      JobCompletionPlan initial = committed.get();
      Assertions.assertNotNull(initial);
      Assertions.assertNotNull(initial.commitToken());
      Assertions.assertEquals(closedParent, initial.batchId());
      Assertions.assertEquals(JobStatus.RUNNING, initial.expectedStatus());
      Assertions.assertEquals(JobStatus.FAILED, initial.terminalStatus());
      Assertions.assertTrue(initial.guardBatchAssociation());
      Assertions.assertEquals(7L, initial.expectedClaimSeq());
      Assertions.assertEquals(2, initial.expectedAttempts());
      Assertions.assertEquals(3, initial.attempts());
      Assertions.assertTrue(outcomePending.isEmpty());
      long firstDelay = AttemptWrites.FIRST_RETRY_DELAY.toNanos();
      verify(outcomeScheduler)
          .schedule(any(Runnable.class), eq(2 * firstDelay), eq(TimeUnit.NANOSECONDS));
      verify(timer).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));

      long proofDue = 3 * firstDelay;
      outcomeClock.set(proofDue - 1);
      runOffWorker(periodic.getValue());
      verify(jobStore, never()).wasCompletionCommitted(any(), any(), anyLong(), any());
      Assertions.assertNull(CallbackRecorder.failure);
      verifyNoInteractions(deadLetters);
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());

      outcomeClock.set(proofDue);
      runOffWorker(periodic.getValue());
      outcomeClock.set(proofDue + firstDelay);
      runOffWorker(periodic.getValue());

      verify(jobStore)
          .wasCompletionCommitted(JOB_UUID, JobStatus.FAILED, 7L, initial.commitToken());
      verify(jobStore).commitCompletion(any(JobCompletionPlan.class));
      verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
      verify(deadLetters).recordPreparedDlqTransitionAfterCommit(any(), any());
      verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
      verify(validationFacade)
          .validateSecurity(
              argThat(
                  payload ->
                      payload != null
                          && payload.target().equals(CallbackRecorder.class.getName())));
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verifyNoUnguardedCompletion();
    } finally {
      drainer.shutdown();
      writes.stopGuardedRecovery(this);
    }
  }

  @ParameterizedTest(name = "movedAgain={0}, linkageError={1}")
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  void permanentDelayFailureAfterReparentUsesTheNewParentGuard(
      boolean movedAgain, boolean linkageError) throws Exception {
    var scenario = retryTransitionScenario();
    UUID closedParent = UUID.randomUUID();
    UUID openParent = UUID.randomUUID();
    UUID laterParent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(closedParent);
    when(jobStore.getJobStatus(closedParent)).thenReturn(JobStatus.PENDING, JobStatus.FAILED);
    when(jobStore.getJobStatus(openParent)).thenReturn(JobStatus.PENDING);
    Throwable delayFailure =
        linkageError
            ? new NoClassDefFoundError("delay policy")
            : new IllegalStateException("delay policy failed");
    when(retryPolicy.getDelay(3)).thenThrow(delayFailure).thenReturn(Duration.ofSeconds(10));

    AtomicReference<UUID> storedParent = new AtomicReference<>(closedParent);
    AtomicReference<JobStatus> storedStatus = new AtomicReference<>(JobStatus.RUNNING);
    List<UUID> guardedParents = new ArrayList<>();
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              JobEntity child = invocation.getArgument(0);
              UUID parent = child.getDependsOn();
              guardedParents.add(parent);
              if (storedParent.get().equals(closedParent)) storedParent.set(openParent);
              else if (movedAgain) storedParent.set(laterParent);
              if (!storedParent.get().equals(parent))
                throw new BatchAssociationChanged(child.getId(), storedParent.get());
              storedStatus.set(JobStatus.FAILED);
              return true;
            });
    Instant due = FIXED_NOW.plusSeconds(10);
    if (movedAgain) {
      recordOutcomeRetries();
      when(jobStore.getJobStatus(laterParent)).thenReturn(JobStatus.PENDING);
      when(jobStore.retryClaim(retryRequest(7L, 2, due)))
          .thenAnswer(
              invocation -> {
                storedStatus.set(JobStatus.PENDING);
                return ClaimRetryResult.SCHEDULED;
              });
    }

    jobTask.call();

    Assertions.assertEquals(List.of(closedParent, openParent), guardedParents);
    verify(retryPolicy).getDelay(3);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    if (movedAgain) {
      Assertions.assertEquals(JobStatus.RUNNING, storedStatus.get());
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertNull(CallbackRecorder.failure);
      runOutcomeRetryOffWorker();

      Assertions.assertEquals(JobStatus.PENDING, storedStatus.get());
      Assertions.assertEquals(laterParent, storedParent.get());
      verify(retryPolicy, times(2)).getDelay(3);
      verify(jobStore).retryClaim(retryRequest(7L, 2, due));
      assertRetryLanded();
      Assertions.assertNull(CallbackRecorder.failure);
    } else {
      Assertions.assertEquals(JobStatus.FAILED, storedStatus.get());
      Assertions.assertEquals(openParent, storedParent.get());
      Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
      verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    }
    verify(lifecycleFacade, times(2))
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    verifyNoUnguardedCompletion();
    verify(retryPolicy).shouldRetry(3, RETRY_BODY_FAILURE);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  private void verifyNoUnguardedCompletion() {
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class), eq(false));
  }

  @Test
  void wrappedSqlTransientRescheduleFailureDefersAndLands() throws Exception {
    retryTransitionScenario();
    recordOutcomeRetries();
    RuntimeException connectionFailure =
        new RuntimeException(
            "transaction interceptor", new SQLTransientConnectionException("connection lost"));
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(connectionFailure)
        .thenThrow(connectionFailure)
        .thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    runOutcomeRetryOffWorker();

    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    assertRetryLanded();
    assertNoForcedFailure();
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void deferredRescheduleOutlastsAnyStoreFailure() throws Exception {
    retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RuntimeException("read-only store"))
        .thenThrow(new NoClassDefFoundError("driver/Message"))
        .thenReturn(ClaimRetryResult.SCHEDULED);

    runOutcomeRetry();
    runOutcomeRetry();
    runOutcomeRetry();

    // The request never changes: the same attempt count, time and claim.
    verify(jobStore, times(5)).retryClaim(retryRequest(7L, 2));
    assertNoForcedFailure();
    verify(observabilityFacade).publishEvent(any(JobRetryingEvent.class));
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void deferredRescheduleWithARefusedValueIsForcedToFail() throws Exception {
    retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenThrow(refusedValue());
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenReturn(true);

    runOutcomeRetryOffWorker();

    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    verify(lifecycleFacade).completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class), anyBoolean());
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    verify(validationFacade)
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void retryExecutionSaveFailureDoesNotPreventReschedule() throws Exception {
    var scenario = retryTransitionScenario();
    when(observabilityFacade.saveExecution(scenario.execution()))
        .thenThrow(new IllegalStateException("execution save"));
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);
    jobTask.call();
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verifyNoInteractions(outcomeScheduler);
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    assertNoForcedFailure();
  }

  @Test
  void transientExecutionSaveUsesOutcomeRetriesWithoutRepeatingReschedule() throws Exception {
    var scenario = retryTransitionScenario();
    recordOutcomeRetries();
    when(observabilityFacade.saveExecution(scenario.execution()))
        .thenThrow(new RatchetTransientStoreException("execution save"))
        .thenThrow(new RatchetTransientStoreException("execution save retry"))
        .thenReturn(scenario.execution());
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(observabilityFacade, times(2)).saveExecution(scenario.execution());
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();
    verify(observabilityFacade, times(3)).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertTrue(outcomePending.isEmpty());
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    assertNoForcedFailure();
  }

  @Test
  void executionHistoryRetryStopsAfterPermanentSaveFailure() throws Exception {
    var scenario = retryTransitionScenario();
    recordOutcomeRetries();
    when(observabilityFacade.saveExecution(scenario.execution()))
        .thenThrow(new RatchetTransientStoreException("execution save"))
        .thenThrow(new RatchetTransientStoreException("inline save"))
        .thenThrow(new IllegalStateException("permanent save"));
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();

    verify(observabilityFacade, times(3)).saveExecution(scenario.execution());
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void transientCancellationSaveAfterRetryDoesNotWriteFailedHistory() throws Exception {
    var scenario = retryTransitionScenario();
    CancelRace race = cancelRace();
    recordOutcomeRetries();
    List<ExecutionStatus> attempted = new ArrayList<>();
    List<ExecutionStatus> saved = new ArrayList<>();
    when(observabilityFacade.saveExecution(scenario.execution()))
        .thenAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              attempted.add(execution.getStatus());
              // The two direct saves and the history retry's inline attempt all fail.
              if (attempted.size() <= 3)
                throw new RatchetTransientStoreException("canceled history save");
              saved.add(execution.getStatus());
              return execution;
            });
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("retry outcome unavailable"))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return ClaimRetryResult.CANCELED_UNDER_CLAIM;
            });

    jobTask.call();

    Assertions.assertEquals(Collections.nCopies(3, ExecutionStatus.CANCELED), attempted);
    Assertions.assertTrue(saved.isEmpty());
    Assertions.assertEquals(1, outcomePending.size());
    scenario.attempt().revoke();
    runOutcomeRetryOffWorker();

    Assertions.assertEquals(Collections.nCopies(4, ExecutionStatus.CANCELED), attempted);
    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), saved);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade, times(4)).saveExecution(any(JobExecutionEntity.class));
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2));
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void transientExecutionSaveWithoutOutcomeRetriesDoesNotRetry() throws Exception {
    var scenario = retryTransitionScenario();
    Field field = JobTask.class.getDeclaredField("writes");
    field.setAccessible(true);
    field.set(jobTask, null);
    when(observabilityFacade.saveExecution(scenario.execution()))
        .thenThrow(new RatchetTransientStoreException("execution save"));
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(jobStore).retryClaim(retryRequest(7L, 2));
    verifyNoInteractions(outcomeScheduler);
    assertNoForcedFailure();
  }

  @Test
  void atomicRetryThatCannotCheckCancelRetriesAndFinishesItOnce() throws Exception {
    var scenario = retryTransitionScenario();
    scenario.job().setBusinessKey("held");
    CancelRace race = cancelRace();
    deferReschedule();
    jobTask.call();
    race.cancel();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("cancel read inside retry"))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    runOutcomeRetry();
    Assertions.assertEquals(1, outcomePending.size());
    Assertions.assertTrue(race.held().get());
    runOutcomeRetry();
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertFalse(race.held().get());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(jobStore, times(4)).retryClaim(retryRequest(7L, 2));
    assertNoForcedFailure();
  }

  @ParameterizedTest
  @ValueSource(longs = {9, 11})
  void lateRetryUsesRemainingDelayAndKeptTime(long elapsedSeconds) throws Exception {
    retryTransitionScenario();
    var now = useMutableClock();
    deferReschedule();
    jobTask.call();
    now.set(FIXED_NOW.plusSeconds(elapsedSeconds));
    runOutcomeRetry();
    if (elapsedSeconds < 10) verify(observabilityFacade).scheduleDelayedJobReadyCallback(1_000L);
    else verify(observabilityFacade).scheduleDelayedJobReadyCallback(0L);
    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2, FIXED_NOW.plusSeconds(10)));
    assertNoForcedFailure();
  }

  @Test
  void revokedFailureTransitionDropsNextTry() throws Exception {
    var scenario = retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    scenario.attempt().revoke();
    runOutcomeRetry();
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 2));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void publishingErrorAfterRetryLandsDoesNotRepeatWrite() throws Exception {
    retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    doThrow(new NoClassDefFoundError("event bus"))
        .when(observabilityFacade)
        .publishEvent(any(JobRetryingEvent.class));
    runOutcomeRetry();
    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    verify(observabilityFacade).publishEvent(any(JobRetryingEvent.class));
    verify(observabilityFacade).scheduleDelayedJobReadyCallback(10_000L);
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void rescheduleWithARefusedValueStillForcesFailure() throws Exception {
    var scenario = retryTransitionScenario();
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenThrow(refusedValue());
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
  }

  @Test
  void dlqTransientWriteStillUsesForcedFailureRetry() throws Exception {
    var scenario = failureTransitionScenario();
    recordOutcomeRetries();
    when(retryPolicy.shouldRetry(3, RETRY_BODY_FAILURE)).thenReturn(false);
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenThrow(new RatchetTransientStoreException("dlq"))
        .thenThrow(new RatchetTransientStoreException("forced"))
        .thenThrow(new RatchetTransientStoreException("inline forced"))
        .thenReturn(true);
    jobTask.call();
    runOutcomeRetry();
    verify(lifecycleFacade, times(4))
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2));
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
  }

  @Test
  void absentOutcomeRetriesStillForcesFailedReschedule() throws Exception {
    var scenario = retryTransitionScenario();
    Field field = JobTask.class.getDeclaredField("writes");
    field.setAccessible(true);
    field.set(jobTask, null);
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("write"));
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertSame(RETRY_BODY_FAILURE, CallbackRecorder.failure);
  }

  @Test
  void pendingFailureTransitionKeepsTimeoutFromWatchdog() throws Exception {
    var scenario = retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    Assertions.assertFalse(scenario.attempt().claimTimeoutForWatchdog());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    assertNoForcedFailure();
  }

  @Test
  void inlineFailureRetryCancelIsFinishedWhenWorkerEnds() throws Exception {
    var scenario = retryTransitionScenario();
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(scenario.job())).thenReturn(scope);
    scenario.job().setBusinessKey("held");
    CancelRace race = cancelRace();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("worker write"))
        .thenAnswer(
            invocation -> {
              race.cancel();
              verify(observabilityFacade, never()).recordJobCancellation(any());
              return ClaimRetryResult.CANCELED_UNDER_CLAIM;
            });
    jobTask.call();
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    Assertions.assertFalse(race.held().get());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    verify(scope, never()).failure(anyString(), nullable(String.class), anyInt());
    verify(scope).close();
    assertNoForcedFailure();
  }

  @Test
  void unmonitoredDeferredRetrySavesOnlyTheConfirmedCancel() throws Exception {
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    retryAfterAnOrdinaryFailure();
    recordOutcomeRetries();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenThrow(new RatchetTransientStoreException("worker retry write"))
        .thenThrow(new RatchetTransientStoreException("inline retry write"))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);

    jobTask.call();

    Assertions.assertEquals(JobStatus.RUNNING, race.status().get());
    Assertions.assertEquals(1, outcomePending.size());
    Assertions.assertTrue(race.saved().isEmpty());
    race.cancel();
    Assertions.assertTrue(race.held().get());
    runOutcomeRetryOffWorker();

    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), race.saved());
    Assertions.assertFalse(race.held().get());
    verify(observabilityFacade).saveExecution(any(JobExecutionEntity.class));
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 0));
    verify(jobStore, never()).wasCanceledUnderClaim(JOB_UUID, 7L);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void wakeUpFailureAfterDeferredRetryStillRecordsFailureAndEvent() throws Exception {
    retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    doThrow(new IllegalStateException("wake-up failed"))
        .when(observabilityFacade)
        .scheduleDelayedJobReadyCallback(10_000L);

    runOutcomeRetryOffWorker();

    assertRetryLanded();
    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void forcedFailureMissRetriesTransientCancelLookupWithoutAnotherWrite() throws Exception {
    var scenario = retryTransitionScenario();
    UUID parent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(parent);
    when(jobStore.getJobStatus(parent)).thenReturn(JobStatus.PENDING);
    CancelRace race = cancelRace();
    deferReschedule();
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return false;
            });
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenThrow(new RatchetTransientStoreException("cancel lookup"))
        .thenReturn(true);

    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.parentClosed(parent, JobStatus.CANCELED));
    runOutcomeRetryOffWorker();
    Assertions.assertEquals(1, outcomePending.size());
    verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    verify(jobStore, times(2)).wasCanceledUnderClaim(JOB_UUID, 7L);
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    Assertions.assertFalse(race.held().get());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertNull(CallbackRecorder.failure);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void forcedFailureMissRetriesNonTransientCancelLookupWithoutAnotherWrite() throws Exception {
    var scenario = retryTransitionScenario();
    UUID parent = UUID.randomUUID();
    scenario.job().setJobType(JobExecutionType.BATCH_CHILD);
    scenario.job().setDependsOn(parent);
    when(jobStore.getJobStatus(parent)).thenReturn(JobStatus.PENDING);
    CancelRace race = cancelRace();
    deferReschedule();
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return false;
            });
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenThrow(new IllegalStateException("cancel lookup"))
        .thenReturn(true);

    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenReturn(ClaimRetryResult.parentClosed(parent, JobStatus.CANCELED));
    runOutcomeRetryOffWorker();
    Assertions.assertEquals(1, outcomePending.size());
    verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2), eq(true));
    verify(jobStore, times(2)).wasCanceledUnderClaim(JOB_UUID, 7L);
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    Assertions.assertFalse(race.held().get());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertNull(CallbackRecorder.failure);
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void atomicRetryMissDoesNotRepeatWriteOrReadCancellation() throws Exception {
    var scenario = retryTransitionScenario();
    deferReschedule();
    jobTask.call();
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SUPERSEDED);
    verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);

    runOutcomeRetryOffWorker();

    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 2));
    verify(jobStore, never()).wasCanceledUnderClaim(JOB_UUID, 7L);
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(observabilityFacade).recordJobFailure(any(), eq(RETRY_BODY_FAILURE), eq(3));
    Assertions.assertTrue(outcomePending.isEmpty());
    assertNoForcedFailure();
  }

  @Test
  void inlineLandedDeferralTracesFailureWithChargedAttempt() throws Exception {
    var scenario = retryTransitionScenario();
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(scenario.job())).thenReturn(scope);
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenThrow(new RatchetTransientStoreException("worker write"))
        .thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(scope).failure(eq(RETRY_BODY_FAILURE.getClass().getName()), anyString(), eq(3));
    verify(scope).close();
    assertRetryLanded();
    assertNoForcedFailure();
  }

  @Test
  void pendingDeferralClosesScopeWithoutTracingALaterFailure() throws Exception {
    var scenario = retryTransitionScenario();
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(scenario.job())).thenReturn(scope);
    deferReschedule();

    jobTask.call();
    verify(scope, never()).failure(anyString(), nullable(String.class), anyInt());
    verify(scope).close();
    runOutcomeRetryOffWorker();

    verify(scope, never()).failure(anyString(), nullable(String.class), anyInt());
    verify(scope).close();
    assertRetryLanded();
    assertNoForcedFailure();
  }

  private ContinuationScenario trackedForcedFailureScenario(RuntimeException failure)
      throws Exception {
    var scenario =
        continuationScenario(
            () -> {
              throw failure;
            },
            2);
    scenario.job().setBusinessKey("held");
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(validationFacade.shouldNotRetry(failure)).thenThrow(new IllegalStateException("policy"));
    return scenario;
  }

  private record ForcedCallbackObservation(JobStatus status, boolean acknowledged) {}

  private AtomicReference<ForcedCallbackObservation> observeForcedFailureCallback(
      ContinuationScenario scenario, Supplier<JobEntity> callbackJob) {
    var observed = new AtomicReference<ForcedCallbackObservation>();
    lenient()
        .doAnswer(
            invocation -> {
              observed.set(
                  new ForcedCallbackObservation(
                      callbackJob.get().getStatus(),
                      scenario.attempt().outcome().outcomeWritten()));
              return null;
            })
        .when(validationFacade)
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
    return observed;
  }

  @Test
  void deferredTrackedForcedFailureReleasesAConfirmedCancelHold() throws Exception {
    var failure = new IllegalArgumentException("body");
    var scenario = trackedForcedFailureScenario(failure);
    var race = cancelRace();
    var audit = jobStore.capability(ClaimExecutionAuditStore.class).orElseThrow();
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), any())).thenReturn(true);
    var unavailable = new RatchetTransientStoreException("forced write unavailable");
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenThrow(new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> false))
        .thenReturn(false);
    recordOutcomeRetries();

    jobTask.call();

    verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertEquals(1, outcomePending.size());
    race.cancel();
    Assertions.assertTrue(race.held().get());
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(audit).finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), any());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertFalse(race.held().get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void trackedForcedFailureProofAppliesTheOutcomeBeforeTheCallback(boolean useFinisher)
      throws Exception {
    var failure = new IllegalArgumentException("body");
    var scenario = trackedForcedFailureScenario(failure);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    scenario.job().setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    var acceptedJob = new AtomicReference<JobEntity>();
    var callbackOutcome = observeForcedFailureCallback(scenario, acceptedJob::get);
    var unavailable = new RatchetTransientStoreException("forced write unavailable");
    var writesAttempted = new AtomicInteger();
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(0)))
        .thenAnswer(
            call -> {
              if (writesAttempted.incrementAndGet() == 1 && useFinisher)
                throw new IllegalStateException("initial forced write failed");
              acceptedJob.set(call.getArgument(0));
              throw new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> true);
            });
    recordOutcomeRetries();

    jobTask.call();

    Assertions.assertEquals(JobStatus.RUNNING, scenario.job().getStatus());
    Assertions.assertFalse(scenario.attempt().outcome().outcomeWritten());
    Assertions.assertNull(callbackOutcome.get());
    runOutcomeRetryOffWorker();

    Assertions.assertEquals(useFinisher ? 2 : 1, writesAttempted.get());
    Assertions.assertEquals(
        new ForcedCallbackObservation(JobStatus.FAILED, true), callbackOutcome.get());
    Assertions.assertEquals(
        useFinisher ? JobStatus.RUNNING : JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertSame(failure, CallbackRecorder.failure);
    verify(observabilityFacade)
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.FAILED));
  }

  @Test
  void forcedFailureRetriesUntilItLandsWithoutTouchingWorkerState() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    recordOutcomeRetries();
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    scenario.job().setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    when(validationFacade.shouldNotRetry(failure)).thenThrow(new IllegalStateException("policy"));
    AtomicInteger writes = new AtomicInteger();
    var acceptedJob = new AtomicReference<JobEntity>();
    var callbackOutcome = observeForcedFailureCallback(scenario, acceptedJob::get);
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              if (writes.incrementAndGet() <= 3) throw new IllegalStateException("write failed");
              acceptedJob.set(invocation.getArgument(0));
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    Assertions.assertEquals(2, writes.get());
    JobStatus status = scenario.job().getStatus();
    String error = scenario.job().getLastError();
    runOutcomeRetry();
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetry();

    Assertions.assertEquals(List.of(5_000L, 10_000L), outcomeDelays);
    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertEquals(4, writes.get());
    Assertions.assertEquals(status, scenario.job().getStatus());
    Assertions.assertEquals(error, scenario.job().getLastError());
    Assertions.assertSame(failure, CallbackRecorder.failure);
    Assertions.assertEquals(
        new ForcedCallbackObservation(JobStatus.FAILED, true), callbackOutcome.get());
    verify(validationFacade, times(1))
        .validateSecurity(
            argThat(
                payload ->
                    payload != null && payload.target().equals(CallbackRecorder.class.getName())));
    verify(observabilityFacade, times(1)).saveExecution(scenario.execution());
    ArgumentCaptor<JobEntity> copies = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade, times(4))
        .completeFailure(copies.capture(), eq(JobStatus.RUNNING), eq(false), eq(2));
    Assertions.assertNotSame(scenario.job(), copies.getValue());
  }

  @Test
  void forcedFinisherMissSkipsCancelAfterUnknownOutcomeWrite() throws Exception {
    assertForcedFinisherCancel(true);
  }

  @Test
  void forcedWriteThatThrowsThenCancelRecordsTheCancel() throws Exception {
    assertForcedFinisherCancel(false);
  }

  private void assertForcedFinisherCancel(boolean liveWriteUnknown) throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    recordOutcomeRetries();
    CancelRace race = cancelRace();
    if (liveWriteUnknown) {
      when(retryPolicy.shouldRetry(3, failure)).thenReturn(true);
      when(retryPolicy.getDelay(3)).thenReturn(Duration.ofSeconds(1));
      when(jobStore.retryClaim(retryRequest(7L, 2)))
          .thenAnswer(
              invocation -> {
                race.status().set(JobStatus.PENDING);
                throw refusedValue();
              });
    } else {
      when(validationFacade.shouldNotRetry(failure)).thenThrow(new IllegalStateException("policy"));
    }
    when(lifecycleFacade.completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(2)))
        .thenThrow(new IllegalStateException("worker write"))
        .thenThrow(new IllegalStateException("inline retry"))
        .thenReturn(false);

    jobTask.call();

    Assertions.assertEquals(
        liveWriteUnknown ? JobStatus.PENDING : JobStatus.RUNNING, race.status().get());
    Assertions.assertEquals(1, outcomePending.size());
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    scenario.attempt().attachCancelFinish(record, release);
    race.cancel();
    runOutcomeRetry();

    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(record, times(liveWriteUnknown ? 0 : 1)).run();
    verify(release, times(liveWriteUnknown ? 0 : 1)).run();
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void transientPermitAcquireThenAcquiredKeepsCancelDetection() throws Exception {
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    var scenario = hydratedClaimScenario(() -> status.set(JobStatus.CANCELED));
    scenario.job().setResourceName("gpu");
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenThrow(new RatchetTransientStoreException("acquire deadlock"))
        .thenReturn(AcquireResult.ACQUIRED);

    jobTask.call();

    verify(resourcePermitService, times(2)).tryAcquire("gpu", JOB_UUID, 7L, "node-1");
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade, times(1)).recordJobCancellation(scenario.job());
    verify(resourcePermitService).release("gpu", JOB_UUID, 7L);
  }

  @Test
  void transientPermitAcquireThatParkedDoesNotAttributeLaterPendingCancel() throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = hydratedClaimScenario(() -> bodyRan.set(true));
    scenario.job().setResourceName("gpu");
    CancelRace race = cancelRace();
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenAnswer(
            invocation -> {
              race.status().set(JobStatus.PENDING);
              throw new RatchetTransientStoreException("park committed then threw");
            })
        .thenReturn(AcquireResult.SUPERSEDED);
    when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L))).thenReturn(false);

    jobTask.call();

    Assertions.assertEquals(JobStatus.PENDING, race.status().get());
    race.cancel();
    runWatchdog(realTimeoutHandler(), scenario.attempt(), new FutureTask<>(() -> null));
    Assertions.assertFalse(bodyRan.get());
    verify(resourcePermitService, times(2)).tryAcquire("gpu", JOB_UUID, 7L, "node-1");
    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L));
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @Test
  void supersededRetryWithoutWatchdogKeepsRejectedWritePath() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ZERO);
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenReturn(ClaimRetryResult.SUPERSEDED);
    when(errorSanitizer.sanitize(failure)).thenReturn("safe body failure");

    jobTask.call();

    verify(jobStore).retryClaim(retryRequest(7L, 2));
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(3, scenario.job().getAttempts());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(failure.getClass().getName(), scenario.execution().getErrorClass());
    Assertions.assertEquals("safe body failure", scenario.execution().getErrorMessage());
  }

  @Test
  void forcedFailureMissSavesDiscardedExecutionWithClaimAttempts() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(validationFacade.shouldNotRetry(failure)).thenThrow(new IllegalStateException("policy"));
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(false);

    jobTask.call();

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
  }

  @Test
  void forcedFailureThrowDefersWhenWatchdogOwnsTimeout() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    scenario.attempt().requestUserCancel();
    when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(JobStatus.RUNNING)
        .thenThrow(new LinkageError("cancel check"))
        .thenReturn(JobStatus.RUNNING);
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(errorSanitizer.sanitize(failure))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              return "safe body failure";
            })
        .thenReturn("safe body failure");

    jobTask.call();

    Assertions.assertEquals(Boolean.TRUE, watchdogClaimed.get());

    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(failure.getClass().getName(), scenario.execution().getErrorClass());
  }

  /** A value that the column cannot hold. No later try changes that. */
  private static RuntimeException refusedValue() {
    return new IllegalStateException(new SQLException("timestamp out of range", "22008"));
  }

  @Test
  void failedAtomicRetryKeepsTheOriginalTerminalFence() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ZERO);
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenThrow(refusedValue());
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertEquals(3, scenario.job().getAttempts());
    verify(jobStore, never()).findByIdLatest(any());
  }

  @Test
  void workerHoldAfterSupersedeCheckPreventsWatchdogForcedFailure() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ZERO);
    when(jobStore.retryClaim(retryRequest(7L, 2))).thenThrow(refusedValue());
    AtomicInteger calls = new AtomicInteger();
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(errorSanitizer.sanitize(failure))
        .thenAnswer(
            invocation -> {
              if (calls.incrementAndGet() == 2) {
                watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              }
              return "safe body failure";
            });
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenReturn(true);

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());

    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    verify(jobStore, never()).findByIdLatest(JOB_UUID);
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(failure.getClass().getName(), scenario.execution().getErrorClass());
    Assertions.assertEquals("safe body failure", scenario.execution().getErrorMessage());
  }

  @Test
  void forcedFailureWithKnownAttemptsHoldsTimeout() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    when(validationFacade.shouldNotRetry(failure)).thenThrow(new IllegalStateException("policy"));
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(scenario.attempt().claimTimeoutForWatchdog());
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    verify(jobStore, never()).findByIdLatest(any());
  }

  @Test
  void unboundCallbackUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    var scenario = hydratedClaimScenario(() -> {});
    var original = scenario.job().getPayload();
    scenario
        .job()
        .setPayload(
            new JobPayload(
                original.target(),
                original.method(),
                original.methodDescriptor(),
                original.isStatic(),
                Arrays.asList((Object) null),
                List.of(0)));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(2)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(2));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void batchClosedCancelUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    JobEntity job = createTestJob();
    job.setAttempts(3);
    job.setStatus(JobStatus.RUNNING);
    initJobTaskFromClaimWithDefaultStubs(attemptFenceClaim(), job);
    UUID parent = UUID.randomUUID();
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parent);
    when(jobStore.getJobStatus(parent)).thenReturn(JobStatus.CANCELED);
    when(jobStore.commitCompletion(any())).thenReturn(JobCompletionResult.notCommitted());

    jobTask.call();

    ArgumentCaptor<JobCompletionPlan> plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(jobStore).commitCompletion(plan.capture());
    Assertions.assertEquals(2, plan.getValue().expectedAttempts());
    Assertions.assertEquals(7L, plan.getValue().expectedClaimSeq());
    Assertions.assertEquals(JobStatus.CANCELED, plan.getValue().terminalStatus());
    verify(observabilityFacade, never()).startExecution(any(), anyInt(), any());
  }

  @Test
  void continuationReleaseWrappedTransientIsHandedOffWithoutCharge() throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenThrow(new RuntimeException(new SQLTransientConnectionException("connection lost")));
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    jobTask.call();
    verify(jobStore, times(JobTask.TRANSIENT_STORE_TRIES))
        .releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID), eq(7L), any(), eq(FIXED_NOW), eq(0), any(), any(), any(), any());
    verify(resilienceStrategy).execute(anyString(), any(), any(Callable.class));
    assertContinuationUncharged(scenario);
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void continuationReleaseRevokedAfterFirstFailureIsDiscarded() throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              throw new RatchetTransientStoreException("busy");
            });

    jobTask.call();

    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    verify(writes, never())
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    assertContinuationDiscarded(scenario);
    Assertions.assertEquals(JobStatus.RUNNING, scenario.job().getStatus());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void continuationReleaseQuickRetryDoesNotChargeAttempt() throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenThrow(new RatchetTransientStoreException("unavailable"))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(scenario.store())
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    verify(jobStore, times(2)).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationReleaseRejectedAfterTransientFailureIsDiscarded() throws Exception {
    // The first try committed and the PENDING job was then canceled. That cancel records no
    // claim, so the worker discards the execution.
    var scenario = rejectedAfterTransientFailure(false);
    assertContinuationDiscarded(scenario);
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  @Test
  void continuationReleaseRejectedByThisClaimsCancelRecordsItOnce() throws Exception {
    // The first try rolled back and a cancel then ended this claim, so the attempt ends CANCELED.
    var scenario = rejectedAfterTransientFailure(true);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    assertContinuationUncharged(scenario);
  }

  private ContinuationScenario rejectedAfterTransientFailure(boolean canceledUnderClaim)
      throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            inv -> {
              when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(canceledUnderClaim);
              throw new RatchetTransientStoreException("unavailable");
            })
        .thenReturn(false);

    jobTask.call();

    verify(jobStore, times(2)).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    verify(writes, never())
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    return scenario;
  }

  @Test
  void transientCounterUpdateWithCommittedStampDoesNotWriteTwice() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)),
            Optional.of(new JobStateStore.VersionedState("{\"count\":5,\"claimSeq\":7}", 10)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenThrow(new RatchetTransientStoreException("commit result lost"));
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(1))
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
  }

  @Test
  void transientCounterUpdateWithoutCommitRetriesSameIncrement() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenThrow(new RatchetTransientStoreException("rolled back"))
        .thenReturn(StateWriteResult.UPDATED);
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(2))
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L);
    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
  }

  @Test
  void transientCounterFailureDoesNotSpendVersionConflictBudget() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenReturn(StateWriteResult.VERSION_CONFLICT)
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(StateWriteResult.VERSION_CONFLICT, StateWriteResult.UPDATED);
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(4)).getState(JOB_UUID, CONTINUATION_NS);
  }

  @Test
  void transientCounterInitWithCommittedStampDoesNotInitTwice() throws Exception {
    var scenario = preparedContinuation();
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.empty(),
            Optional.of(new JobStateStore.VersionedState("{\"count\":1,\"claimSeq\":7}", 0)));
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenThrow(new RatchetTransientStoreException("commit result lost"));
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(1)).initState(any(), anyString(), anyString(), anyLong());
    verify(scenario.store(), never())
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
  }

  @Test
  void transientCounterReadRetriesWithoutCharging() throws Exception {
    var scenario = preparedContinuation();
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(Optional.empty());
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
  }

  @Test
  void wrappedTransientCounterFailureRetriesWithoutCharging() throws Exception {
    var scenario = preparedContinuation();
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenThrow(
            new RuntimeException(
                "transaction failed", new SQLException("connection lost", "08006")))
        .thenReturn(StateWriteResult.UPDATED);
    assertCounterRetryLands(scenario);
    verify(scenario.store(), times(2))
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
  }

  @Test
  void anotherClaimsCounterIsIncrementedAndRestamped() throws Exception {
    assertStoredContinuationCounter("{\"count\":4,\"claimSeq\":6}", 5);
  }

  @Test
  void thisClaimsCounterAtLimitIsAlreadyWritten() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.of(new JobStateStore.VersionedState("{\"count\":1000,\"claimSeq\":7}", 9)));
    assertCounterRetryLands(scenario);
    verify(scenario.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verify(scenario.store(), never())
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
  }

  @Test
  void thisClaimsStampAboveLongCacheIsAlreadyWritten() throws Exception {
    // Long values above 127 are separate objects, so the stamp must be compared by value.
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    scenario.job().setClaimSeq(1000L);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.of(new JobStateStore.VersionedState("{\"count\":5,\"claimSeq\":1000}", 9)));
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 1000L)).thenReturn(true);

    jobTask.call();

    verify(scenario.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verify(scenario.store(), never())
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 1000L);
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    assertContinuationUncharged(scenario);
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"7\"", "null", "true", "{}", "7.5", "9223372036854775808"})
  void malformedContinuationStampIsReplaced(String stamp) throws Exception {
    assertStoredContinuationCounter("{\"count\":4,\"claimSeq\":" + stamp + "}", 5);
  }

  @Test
  void transientCounterTerminalRetriesLandAndWarnOnce() throws Exception {
    var scenario = preparedContinuation();
    jobTask.setTerminalRetryDelays(1, 2);
    AtomicInteger writes = new AtomicInteger();
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenAnswer(
            inv -> {
              if (writes.incrementAndGet() <= JobTask.TRANSIENT_STORE_TRIES + 1) {
                throw new RatchetTransientStoreException("busy");
              }
              return StateWriteResult.UPDATED;
            });
    Logger logger = Logger.getLogger(JobTask.class.getName());
    Level originalLevel = logger.getLevel();
    Handler handler = mock(Handler.class);
    logger.setLevel(Level.ALL);
    logger.addHandler(handler);
    try {
      assertCounterRetryLands(scenario);
      ArgumentCaptor<LogRecord> records = ArgumentCaptor.forClass(LogRecord.class);
      verify(handler, atLeastOnce()).publish(records.capture());
      Assertions.assertEquals(
          1L,
          records.getAllValues().stream()
              .filter(
                  record ->
                      record.getLevel().intValue() >= Level.WARNING.intValue()
                          && record
                              .getMessage()
                              .contains("continuation counter write keeps failing")
                          && record.getMessage().contains(JOB_UUID.toString()))
              .count());
      Assertions.assertEquals(JobTask.TRANSIENT_STORE_TRIES + 2, writes.get());
    } finally {
      logger.removeHandler(handler);
      logger.setLevel(originalLevel);
    }
  }

  @Test
  void continuationCounterRevokedDuringTerminalWaitIsDiscarded() throws Exception {
    var scenario = preparedContinuation();
    jobTask.setTerminalRetryDelays(200, 200);
    CountDownLatch terminalWait = new CountDownLatch(1);
    AtomicInteger writes = new AtomicInteger();
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenAnswer(
            inv -> {
              writes.incrementAndGet();
              throw new RatchetTransientStoreException("busy");
            });
    CountDownLatch revoked = new CountDownLatch(1);
    jobTask.setTerminalRetrySleeper(
        ms -> {
          terminalWait.countDown();
          Assertions.assertTrue(revoked.await(5, TimeUnit.SECONDS));
        });
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              CONTINUATION_PAYLOAD.set(() -> JobContext.current().requestContinuation());
              try {
                jobTask.call();
              } catch (Throwable failure) {
                workerFailure.set(failure);
              } finally {
                CONTINUATION_PAYLOAD.remove();
                JobContext.clear();
              }
            });
    worker.start();
    try {
      Assertions.assertTrue(terminalWait.await(5, TimeUnit.SECONDS));
      Assertions.assertEquals(JobTask.TRANSIENT_STORE_TRIES, writes.get());
      scenario.attempt().revoke();
      revoked.countDown();
      worker.join(5000);
    } finally {
      scenario.attempt().revoke();
      revoked.countDown();
      worker.join(5000);
    }
    Assertions.assertFalse(worker.isAlive());
    Assertions.assertNull(workerFailure.get());
    Assertions.assertEquals(JobTask.TRANSIENT_STORE_TRIES, writes.get());
    assertContinuationDiscarded(scenario);
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void counterRevokedDuringRetriedReadIsDiscarded() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              return Optional.of(new JobStateStore.VersionedState("{\"count\":0}", 0));
            });
    jobTask.call();
    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verify(scenario.store(), never())
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
    assertRevokedCounter(scenario);
  }

  @Test
  void counterPermanentFailureAfterRevokedRetriedReadIsDiscarded() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              throw new IllegalStateException("permanent read failure");
            });

    jobTask.call();

    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store(), never()).initState(any(), anyString(), anyString(), anyLong());
    verify(scenario.store(), never())
        .updateState(any(), anyString(), anyString(), anyInt(), anyLong());
    assertRevokedCounter(scenario);
  }

  @Test
  void counterRevokedDuringRetriedCasIsDiscarded() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":0}", 0)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 0, 7L))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              return StateWriteResult.UPDATED;
            });
    jobTask.call();
    verify(scenario.store(), times(2))
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 0, 7L);
    assertRevokedCounter(scenario);
  }

  private void assertRevokedCounter(ContinuationScenario scenario) {
    assertContinuationDiscarded(scenario);
    assertContinuationUncharged(scenario);
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void counterRevokedOnFirstTransientFailureIsDiscarded() throws Exception {
    var scenario = preparedContinuation();
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              throw new RatchetTransientStoreException("busy");
            });

    jobTask.call();

    verify(scenario.store(), times(1))
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    assertContinuationDiscarded(scenario);
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void interruptedQuickCounterRetryContinuesInTerminalPhase() throws Exception {
    var scenario = preparedContinuation();
    jobTask.setTerminalRetryDelays(1, 2);
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("busy");
            })
        .thenThrow(new RatchetTransientStoreException("still busy"))
        .thenReturn(StateWriteResult.UPDATED);
    try {
      assertCounterRetryLands(scenario);
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verify(scenario.store(), times(3)).getState(JOB_UUID, CONTINUATION_NS);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void counterQuickRetryInterruptedDuringWaitIsRecorded() throws Exception {
    var scenario = preparedContinuation();
    jobTask.setTerminalRetryDelays(1, 2);
    jobTask.setCounterRetrySleeper(
        ms -> {
          throw new InterruptedException("quick retry interrupted");
        });
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(StateWriteResult.UPDATED);

    try {
      assertCounterRetryLands(scenario);
      Assertions.assertTrue(Thread.interrupted());
      verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
      verify(scenario.store(), times(2))
          .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void counterRevokedDuringQuickRetryWaitIsDiscarded() throws Exception {
    var scenario = preparedContinuation();
    jobTask.setCounterRetrySleeper(ms -> scenario.attempt().revoke());
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenThrow(new RatchetTransientStoreException("busy"));

    jobTask.call();

    verify(scenario.store(), times(1)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store(), times(1))
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    assertContinuationDiscarded(scenario);
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  private void assertCounterRetryLands(ContinuationScenario scenario) throws Exception {
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    assertContinuationUncharged(scenario);
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(resilienceStrategy, times(1)).execute(anyString(), any(), any(Callable.class));
  }

  private ContinuationScenario preparedContinuation() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    return scenario;
  }

  private ContinuationScenario handedOffContinuation() throws Exception {
    var scenario = preparedContinuation();
    scenario.job().setBusinessKey("continuation-key");
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenThrow(new RatchetTransientStoreException("unavailable"));
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(ExecutionStatus.RUNNING, scenario.execution().getStatus());
    verify(observabilityFacade, never()).saveExecution(scenario.execution());
    assertContinuationUncharged(scenario);
    return scenario;
  }

  private Runnable continuationCallback(int index) {
    ArgumentCaptor<Runnable> accepted = ArgumentCaptor.forClass(Runnable.class);
    ArgumentCaptor<Runnable> rejected = ArgumentCaptor.forClass(Runnable.class);
    ArgumentCaptor<Runnable> dropped = ArgumentCaptor.forClass(Runnable.class);
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID),
            eq(7L),
            isNull(),
            eq(FIXED_NOW),
            eq(0),
            any(),
            accepted.capture(),
            rejected.capture(),
            dropped.capture());
    return switch (index) {
      case 0 -> accepted.getValue();
      case 1 -> rejected.getValue();
      default -> dropped.getValue();
    };
  }

  private void assertContinuationUncharged(ContinuationScenario scenario) {
    Assertions.assertEquals(0, scenario.job().getAttempts());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  private void assertContinuationDiscarded(ContinuationScenario scenario) {
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(observabilityFacade).saveExecution(scenario.execution());
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationHandedOffThenAccepted() throws Exception {
    var scenario = handedOffContinuation();
    continuationCallback(0).run();
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    verify(observabilityFacade).saveExecution(scenario.execution());
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationHandedOffThenRejectedReleasesHold() throws Exception {
    var scenario = handedOffContinuation();
    continuationCallback(1).run();
    assertContinuationDiscarded(scenario);
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void continuationHandedOffThenRejectedCanceledRowIsDiscarded() throws Exception {
    var scenario = handedOffContinuation();
    // A thrown try committed and the PENDING job was then canceled. That cancel records no claim.
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);
    continuationCallback(1).run();
    assertContinuationDiscarded(scenario);
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  @Test
  void continuationHandedOffThenRejectedByThisClaimsCancelRecordsItOnce() throws Exception {
    var scenario = handedOffContinuation();
    // The thrown tries rolled back and a cancel then ended this claim.
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    continuationCallback(1).run();
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationInlineRejectionRecordsCancellationOnce() throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            inv -> {
              when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
              return false;
            });
    jobTask.call();
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationHandedOffThenDroppedIsDiscarded() throws Exception {
    var scenario = handedOffContinuation();
    continuationCallback(2).run();
    assertContinuationDiscarded(scenario);
  }

  @Test
  void continuationDroppedAfterWatchdogCancelKeepsTheCancel() throws Exception {
    var scenario = handedOffContinuation();
    scenario.attempt().revoke();
    scenario.attempt().finishCancelFoundByTimeout();
    continuationCallback(2).run();

    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationWatchdogCancelAfterDropUpgradesTheDiscard() throws Exception {
    var scenario = handedOffContinuation();
    List<ExecutionStatus> statuses = new ArrayList<>();
    doAnswer(
            inv -> {
              JobExecutionEntity execution = inv.getArgument(0);
              statuses.add(execution.getStatus());
              return null;
            })
        .when(observabilityFacade)
        .saveExecution(scenario.execution());

    continuationCallback(2).run();
    scenario.attempt().revoke();
    scenario.attempt().finishCancelFoundByTimeout();

    Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), statuses);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationWatchdogAfterLandingRecordsNoCancel() throws Exception {
    var scenario = handedOffContinuation();
    continuationCallback(0).run();
    scenario.attempt().revoke();
    scenario.attempt().finishCancelFoundByTimeout();

    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade, never()).recordJobCancellation(any());
    assertContinuationUncharged(scenario);
  }

  @Test
  void continuationDropAndWatchdogCancelDoNotInterleave() throws Exception {
    var scenario = handedOffContinuation();
    Runnable drop = continuationCallback(2);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch watchdogStarted = new CountDownLatch(1);
    List<ExecutionStatus> statuses = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger saves = new AtomicInteger();
    doAnswer(
            inv -> {
              JobExecutionEntity execution = inv.getArgument(0);
              statuses.add(execution.getStatus());
              if (saves.incrementAndGet() == 1) {
                entered.countDown();
                Assertions.assertTrue(release.await(5, TimeUnit.SECONDS));
              }
              return null;
            })
        .when(observabilityFacade)
        .saveExecution(scenario.execution());

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> dropped = executor.submit(drop);
      Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
      Future<?> canceled =
          executor.submit(
              () -> {
                scenario.attempt().revoke();
                watchdogStarted.countDown();
                scenario.attempt().finishCancelFoundByTimeout();
              });
      Assertions.assertTrue(watchdogStarted.await(5, TimeUnit.SECONDS));
      verify(observabilityFacade, after(200).times(1)).saveExecution(any());
      Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
      release.countDown();
      dropped.get(5, TimeUnit.SECONDS);
      canceled.get(5, TimeUnit.SECONDS);

      Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), statuses);
      Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
      verify(observabilityFacade).recordJobCancellation(scenario.job());
      verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
      assertContinuationUncharged(scenario);
    } finally {
      release.countDown();
      executor.shutdownNow();
      Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void continuationRevokedDuringQuickRetriesIsDiscarded() throws Exception {
    var scenario = preparedContinuation();
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            inv -> {
              scenario.attempt().revoke();
              throw new RatchetTransientStoreException("unavailable");
            });
    jobTask.call();
    verify(writes, never())
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    assertContinuationDiscarded(scenario);
  }

  @Test
  void continuationPreservesAttemptsClearsErrorAndSkipsSuccessProcessing() throws Exception {
    var scenario =
        continuationScenario(
            () -> JobContext.current().requestContinuation(Duration.ofSeconds(2)), 1000);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW.plusSeconds(2), 0, 7L)).thenReturn(true);
    scenario
        .job()
        .setOnSuccessPayload(
            JobPayloadFactory.fromLambda(
                (SerializableConsumer<JobContext>) CallbackRecorder::success));
    jobTask.call();
    Assertions.assertNull(CallbackRecorder.context);
    Assertions.assertNull(scenario.job().getJobResult());
    InOrder order = inOrder(scenario.store(), observabilityFacade, jobStore);
    order.verify(scenario.store()).getState(JOB_UUID, CONTINUATION_NS);
    order
        .verify(scenario.store())
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    order.verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW.plusSeconds(2), 0, 7L);
    order.verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertNull(scenario.job().getLastError());
    Assertions.assertEquals(0, scenario.job().getAttempts());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(scenario.results(), never()).serialize(any(), any());
    verify(lifecycleFacade, never())
        .completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void existingCounterAdvancesAcrossRetriesWithoutChangingAttempts() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    scenario.job().setAttempts(2);
    jobTask.init(scenario.job());
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L)).thenReturn(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(scenario.job())).thenReturn(scope);
    jobTask.call();
    verify(scenario.store())
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L);
    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L);
    Assertions.assertEquals(2, scenario.job().getAttempts());
    verify(scope).success(0L);
    verify(scope).close();
  }

  @Test
  void continuationUsesClaimAttemptsAfterHydrationCharge() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    scenario.job().setAttempts(3);
    JobClaimDto claim =
        new JobClaimDto(
            JOB_UUID,
            JobStatus.RUNNING,
            JobExecutionType.SINGLE,
            JobPriority.NORMAL,
            Instant.EPOCH,
            1,
            30,
            "node-1",
            Instant.EPOCH,
            null,
            2,
            3,
            null,
            null,
            7L);
    initJobTaskFromClaimWithDefaultStubs(claim, scenario.job());
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    // The watchdog charged before hydration, so the stored count is 3 and a release fenced on the
    // claim's count of 2 misses.
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L)).thenReturn(false);
    jobTask.call();
    verify(jobStore).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void continuationReleaseMissAfterTimeoutChargeDiscardsExecution() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(false);
    jobTask.call();
    verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    verify(observabilityFacade).saveExecution(scenario.execution());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(observabilityFacade, never())
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.SUCCEEDED));
    Assertions.assertEquals(JobStatus.RUNNING, scenario.job().getStatus());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void requestThenThrowUsesFailureHandling() throws Exception {
    var scenario =
        continuationScenario(
            () -> {
              JobContext.current().requestContinuation();
              throw new IllegalStateException("payload failed");
            },
            1000);
    jobTask.call();
    verify(lifecycleFacade)
        .completeFailure(
            argThat(job -> job.getAttempts() == 1), eq(JobStatus.RUNNING), eq(false), eq(0));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(scenario.store(), never()).getState(JOB_UUID, CONTINUATION_NS);
  }

  @Test
  @SuppressWarnings("unchecked")
  void failedResilienceInvocationCannotRequestContinuationForSuccessfulRerun() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    var scenario =
        continuationScenario(
            () -> {
              if (calls.getAndIncrement() == 0) {
                JobContext.current().requestContinuation();
                throw new IllegalStateException("transient");
              }
            },
            1000);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            inv -> {
              Callable<?> payload = inv.getArgument(2);
              Assertions.assertThrows(IllegalStateException.class, payload::call);
              return payload.call();
            });
    when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(2, calls.get());
    verify(scenario.store(), never()).getState(JOB_UUID, CONTINUATION_NS);
    verify(observabilityFacade).recordJobSuccess(any(), anyLong());
  }

  @Test
  void storeWithoutJobStateRejectsContinuation() throws Exception {
    AtomicReference<Throwable> rejected = new AtomicReference<>();
    var scenario =
        continuationScenario(
            () -> {
              try {
                JobContext.current().requestContinuation();
              } catch (UnsupportedOperationException expected) {
                rejected.set(expected);
              }
            },
            1000);
    when(jobStore.capability(JobStateStore.class)).thenReturn(Optional.empty());
    when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertInstanceOf(UnsupportedOperationException.class, rejected.get());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(observabilityFacade).recordJobSuccess(any(), anyLong());
  }

  @Test
  void cancellationWinsOverContinuation() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    lenient().when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    jobTask.call();
    verify(scenario.store(), never()).getState(JOB_UUID, CONTINUATION_NS);
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
  }

  @Test
  void cancelThatWinsTheContinuationWrite_endsCanceled() throws Exception {
    // A cancel that commits after the post-body check but before the reschedule ends canceled.
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });
    jobTask.call();
    verify(jobStore).releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L));
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
  }

  @Test
  void cancelThatSupersedesTheContinuationCounter_endsCanceled() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return StateWriteResult.SUPERSEDED;
            });
    jobTask.call();
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(scenario.store()).initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void supersededPrecheckSkipsCounter() throws Exception {
    AtomicReference<Attempt> attempt = new AtomicReference<>();
    var scenario =
        continuationScenario(
            () -> {
              JobContext.current().requestContinuation();
              attempt.get().markSuperseded();
            },
            1000);
    attempt.set(scenario.attempt());
    jobTask.call();
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(scenario.store(), never()).getState(JOB_UUID, CONTINUATION_NS);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void supersededCounterWriteDiscardsExecution() throws Exception {
    assertRejectedContinuationCounter(StateWriteResult.SUPERSEDED);
  }

  @Test
  void conflictingCounterWriteRetriesWithFreshCounter() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)),
            Optional.of(new JobStateStore.VersionedState("{\"count\":0}", 10)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenReturn(StateWriteResult.VERSION_CONFLICT);
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 10, 7L))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(true);
    jobTask.call();
    InOrder order = inOrder(scenario.store(), jobStore);
    order.verify(scenario.store()).getState(JOB_UUID, CONTINUATION_NS);
    order
        .verify(scenario.store())
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L);
    order.verify(scenario.store()).getState(JOB_UUID, CONTINUATION_NS);
    order
        .verify(scenario.store())
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 10, 7L);
    order.verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    Assertions.assertFalse(scenario.attempt().isSuperseded());
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void conflictingCounterInitializationRetriesWithPersistedCounter() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.empty(), Optional.of(new JobStateStore.VersionedState("{\"count\":1}", 0)));
    when(scenario.store().initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L))
        .thenReturn(StateWriteResult.VERSION_CONFLICT);
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":2,\"claimSeq\":7}", 0, 7L))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(true);
    jobTask.call();
    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store())
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":2,\"claimSeq\":7}", 0, 7L);
    Assertions.assertFalse(scenario.attempt().isSuperseded());
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void conflictingCounterWriteRechecksLimit() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(
            Optional.of(new JobStateStore.VersionedState("{\"count\":1}", 9)),
            Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 10)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":2,\"claimSeq\":7}", 9, 7L))
        .thenReturn(StateWriteResult.VERSION_CONFLICT);
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    verify(scenario.store(), times(2)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store()).updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":0}", 10);
    Assertions.assertFalse(scenario.attempt().isSuperseded());
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void exhaustedCounterWriteConflictsUseFailureHandling() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":4}", 9)));
    when(scenario
            .store()
            .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L))
        .thenReturn(StateWriteResult.VERSION_CONFLICT);
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    verify(scenario.store(), times(3)).getState(JOB_UUID, CONTINUATION_NS);
    verify(scenario.store(), times(3))
        .updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":5,\"claimSeq\":7}", 9, 7L);
    verify(lifecycleFacade)
        .completeFailure(
            argThat(job -> job.getAttempts() == 1), eq(JobStatus.RUNNING), eq(false), eq(0));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    Assertions.assertFalse(scenario.attempt().isSuperseded());
    Assertions.assertEquals(1, scenario.job().getAttempts());
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        IllegalStateException.class.getName(), scenario.execution().getErrorClass());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  private void assertRejectedContinuationCounter(StateWriteResult result) throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(result);
    jobTask.call();
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void pausedTransitionKeepsSpentCounterAndDoesNotFail() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(scenario.job())).thenReturn(scope);
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            inv -> {
              scenario.job().setStatus(JobStatus.PAUSED);
              return false;
            });
    doAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              Assertions.assertEquals(ExecutionStatus.FAILED, execution.getStatus());
              return null;
            })
        .when(observabilityFacade)
        .saveExecution(scenario.execution());
    Assertions.assertDoesNotThrow(() -> jobTask.call());
    verify(scenario.store())
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(observabilityFacade, never())
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.SUCCEEDED));
    Assertions.assertEquals(JobStatus.PAUSED, scenario.job().getStatus());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(scope, never()).success(anyLong());
    verify(scope).close();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"count\":-0.5}",
        "{\"count\":2.7}",
        "{\"count\":\"x\"}",
        "{}",
        "not json",
        "[]",
        "{\"count\":9223372036854775808}",
        "{\"count\":\"x\",\"claimSeq\":7}"
      })
  void malformedContinuationCounterIsRepaired(String json) throws Exception {
    assertStoredContinuationCounter(json, 1);
  }

  @Test
  void integralDecimalContinuationCounterIsAccepted() throws Exception {
    assertStoredContinuationCounter("{\"count\":3.0}", 4);
  }

  private void assertStoredContinuationCounter(String json, long nextCount) throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 1000);
    String repaired = "{\"count\":" + nextCount + ",\"claimSeq\":7}";
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState(json, 9)));
    when(scenario.store().updateState(JOB_UUID, CONTINUATION_NS, repaired, 9, 7L))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(true);
    Assertions.assertDoesNotThrow(() -> jobTask.call());
    verify(scenario.store()).updateState(JOB_UUID, CONTINUATION_NS, repaired, 9, 7L);
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  /** The body is done. An unknown store failure cannot turn it into a failed body. */
  @Test
  @Timeout(5)
  void counterExceptionIsRetriedBecauseTheBodyAlreadySucceeded() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    var scenario =
        continuationScenario(
            () -> {
              bodies.incrementAndGet();
              JobContext.current().requestContinuation();
            },
            1000);
    jobTask.setTerminalRetryDelays(1, 2);
    var refused = new IllegalStateException("read-only store");
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenThrow(refused, refused, refused, refused, refused, refused)
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L)).thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(1, bodies.get());
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  @Timeout(10)
  void continuationReleaseThatThrowsIsRetriedBecauseTheBodyAlreadySucceeded() throws Exception {
    var scenario = preparedContinuation();
    useBackgroundRetries();
    var failure = new IllegalStateException("transition unavailable");
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenThrow(failure, failure, failure, failure)
        .thenReturn(true);
    jobTask.call();
    Assertions.assertEquals(JobStatus.RUNNING, scenario.job().getStatus());
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();
    Assertions.assertTrue(outcomePending.isEmpty());
    verify(scenario.store())
        .initState(JOB_UUID, CONTINUATION_NS, "{\"count\":1,\"claimSeq\":7}", 7L);
    verify(jobStore, times(5)).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
    verify(resilienceStrategy).execute(anyString(), any(), any(Callable.class));
    Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    assertContinuationUncharged(scenario);
    verifyNoChargedOutcome();
  }

  @Test
  void limitFailureResetsOnlyAfterTerminalTransition() throws Exception {
    assertContinuationLimit(true);
  }

  @Test
  void rejectedLimitFailureDoesNotResetCounter() throws Exception {
    assertContinuationLimit(false);
  }

  @Test
  void continuationLimitRecordsOneFailureAfterTheFailureWrite() throws Exception {
    // A continuation-limit failure counts one failure and fails the tracing scope after the job
    // moves to FAILED.
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2, scope);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    InOrder order = inOrder(lifecycleFacade, observabilityFacade, scope);
    order
        .verify(lifecycleFacade)
        .completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    order
        .verify(observabilityFacade)
        .recordJobFailure(eq(scenario.job()), any(IllegalStateException.class), eq(1));
    order.verify(scope).failure(eq(IllegalStateException.class.getName()), any(), eq(1));
    verify(observabilityFacade, times(1)).recordJobFailure(any(), any(), anyInt());
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
  }

  @Test
  void continuationLimitThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel that commits after the post-body check wins the continuation-limit failure write.
    // The attempt ends canceled, with no failure metric and no failed tracing scope.
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2, scope);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });
    jobTask.call();
    verify(lifecycleFacade)
        .completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
  }

  @Test
  void resetFailureDoesNotUndoAcceptedTerminalFailure() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(scenario.store().updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":0}", 5))
        .thenThrow(new IllegalStateException("reset unavailable"));
    jobTask.call();
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  private void assertContinuationLimit(boolean accepted) throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    when(lifecycleFacade.completeFailure(
            eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(accepted);
    when(errorSanitizer.sanitize(any()))
        .thenAnswer(inv -> ((Throwable) inv.getArgument(0)).getMessage());
    jobTask.call();
    Assertions.assertTrue(scenario.job().getLastError().contains("limit 2"));
    Assertions.assertTrue(
        scenario.job().getLastError().contains("ratchet.execution.max-continuations"));
    if (accepted) {
      InOrder order = inOrder(lifecycleFacade, scenario.store());
      order
          .verify(lifecycleFacade)
          .completeFailure(
              eq(scenario.job()), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
      order.verify(scenario.store()).updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":0}", 5);
    } else {
      verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
    }
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  private static final UUID JOB_UUID = new UUID(0L, 42L);
  private static final Instant FIXED_NOW = Instant.parse("2026-05-05T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
  private static final ThreadLocal<SignalDecision> OBSERVED_SIGNAL_DECISION = new ThreadLocal<>();
  private static final ThreadLocal<String> OBSERVED_SIGNAL_STRING = new ThreadLocal<>();
  private static final ThreadLocal<CustomArgument> OBSERVED_CUSTOM_ARGUMENT = new ThreadLocal<>();

  private static final ThreadLocal<Supplier<RuntimeException>> COOPERATIVE_FAILURE =
      new ThreadLocal<>();
  private static final ThreadLocal<JobContext> COOPERATIVE_CONTEXT = new ThreadLocal<>();

  public static String cooperativePayload() {
    COOPERATIVE_CONTEXT.set(JobContext.current());
    Supplier<RuntimeException> failure = COOPERATIVE_FAILURE.get();
    if (failure != null) {
      throw failure.get();
    }
    return "done";
  }

  @Test
  @SuppressWarnings("unchecked")
  void checkpointsFlushBeforeSuccessAndCloseOnExit() throws Exception {
    assertFinalFlush(false, FlushFailure.NONE);
  }

  @Test
  @SuppressWarnings("unchecked")
  void throwingFinalFlushDoesNotChangeSuccess() throws Exception {
    assertFinalFlush(false, FlushFailure.PERMANENT);
  }

  @Test
  @SuppressWarnings("unchecked")
  void checkpointsFlushBeforeFailureHandling() throws Exception {
    assertFinalFlush(true, FlushFailure.NONE);
  }

  @Test
  @SuppressWarnings("unchecked")
  void checkpointsFlushBeforeFailureHandlingEvenWhenFlushThrows() throws Exception {
    assertFinalFlush(true, FlushFailure.PERMANENT);
  }

  @Test
  @SuppressWarnings("unchecked")
  void interruptedWorkerTriesFinalFlushOnce() throws Exception {
    assertFinalFlush(false, FlushFailure.INTERRUPTED);
  }

  @Test
  void finalFlushSkipsCheckpointWriterInUnitMode() throws Exception {
    assertUnitTask(false);
  }

  @Test
  void supersededUnitByCancelEndsAttemptAsCanceled() throws Exception {
    assertUnitTask(true);
  }

  @Test
  void unitUsesStoreCapabilityAndCarrier() throws Exception {
    assertUnitTask(false);
    verify(jobStore).capability(TransactionalCompletionStore.class);
    verify(unitTransactions).run(any());
  }

  private JobTransaction unitTransactions;

  private void assertUnitTask(boolean superseded) throws Exception {
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore state = pendingCheckpointStore();
    // The carrier has no container here: report no open transaction, and run the unit's
    // commit proof after the work, as a real commit would.
    List<Runnable> commits = new ArrayList<>();
    when(checkpointRegistrar.registerAfterCommit(any()))
        .thenAnswer(
            call -> {
              commits.add(call.getArgument(0));
              return AfterCommitRegistrar.Result.REGISTERED;
            });
    doReturn(false).when(unitTransactions).hasActiveTransaction();
    doAnswer(
            call -> {
              Object result = call.callRealMethod();
              commits.forEach(Runnable::run);
              return result;
            })
        .when(unitTransactions)
        .run(any());
    TransactionalCompletionStore transactions = mock(TransactionalCompletionStore.class);
    when(jobStore.capability(TransactionalCompletionStore.class))
        .thenReturn(Optional.of(transactions));
    when(transactions.writeClaimState(
            JOB_UUID, JobCheckpointWriter.NAMESPACE, "{\"value\":\"page-1\"}", 7L, null))
        .thenAnswer(
            call -> {
              if (superseded) {
                when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
              }
              return superseded ? StateWriteResult.SUPERSEDED : StateWriteResult.UPDATED;
            });
    AtomicBoolean ran = new AtomicBoolean();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current()
                  .runInTransaction(
                      after -> {
                        Assertions.assertTrue(JobTransaction.active());
                        ran.set(true);
                        return "page-1";
                      });
              return "done";
            });
    if (!superseded) {
      when(lifecycleFacade.completeSuccess(
              any(JobEntity.class),
              any(),
              any(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              nullable(Integer.class)))
          .thenReturn(true);
    }
    jobTask.call();
    Assertions.assertTrue(ran.get());
    verify(transactions)
        .writeClaimState(
            JOB_UUID, JobCheckpointWriter.NAMESPACE, "{\"value\":\"page-1\"}", 7L, null);
    verify(jobStateFlusher, never()).markDirty(any(JobCheckpointWriter.class));
    verify(state, never())
        .initState(any(), eq(JobCheckpointWriter.NAMESPACE), anyString(), anyLong());
    verify(state, never())
        .updateState(any(), eq(JobCheckpointWriter.NAMESPACE), anyString(), anyInt(), anyLong());
    if (superseded) {
      verify(observabilityFacade).recordJobCancellation(job);
      verify(lifecycleFacade, never())
          .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
      verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    } else {
      verify(lifecycleFacade)
          .completeSuccess(
              eq(job), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    }
  }

  @Test
  void retriesBothFinalWritesBeforeSuccess() throws Exception {
    assertFinalFlush(false, FlushFailure.ONCE);
  }

  @Test
  void retriesBothFinalWritesBeforeFailure() throws Exception {
    assertFinalFlush(true, FlushFailure.ONCE);
  }

  @Test
  void exhaustedFinalWritesWarnAndCountEachLoss() throws Exception {
    assertFinalFlush(false, FlushFailure.ALWAYS);
  }

  @Test
  void interruptDuringFinalRetryStopsBothRetryLoops() throws Exception {
    assertFinalFlush(false, FlushFailure.INTERRUPT);
  }

  @Test
  void supersedeDuringFinalRetryStopsBothRetryLoops() throws Exception {
    assertFinalFlush(false, FlushFailure.SUPERSEDE);
  }

  @Test
  void attachedFlushTriesBothOnceWithoutWaiting() throws Exception {
    assertFinalFlush(false, FlushFailure.ATTACHED);
  }

  @Test
  void closingFinalizationDuringWaitStopsRetries() throws Exception {
    assertFinalFlush(false, FlushFailure.CLOSE);
  }

  @Test
  void rejectedCheckpointStopsFinalWritesWithoutLoss() throws Exception {
    assertFinalFlush(false, FlushFailure.REJECTED);
  }

  @Test
  void shutdownSavesBeforeResetWhileWorkerStartsFinalFlush() throws Exception {
    var scenario = pendingContinuationCheckpoint();
    var attempt = scenario.attempt();
    var reset = new AtomicBoolean();
    var saved = new AtomicBoolean();
    when(scenario
            .store()
            .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              if (reset.get()) return StateWriteResult.SUPERSEDED;
              saved.set(true);
              return StateWriteResult.UPDATED;
            });
    beforeWorkerFlush(
        writer -> {
          Assertions.assertTrue(attempt.beginFinalStateFlush());
          runDuringWorkerPause(writer::flushForShutdown);
          reset.set(true);
          writer.flushFinal();
        });

    jobTask.call();

    Assertions.assertTrue(reset.get());
    Assertions.assertTrue(saved.get(), "Shutdown must save before the claim reset");
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
  }

  @Test
  void watchdogSavesDuringContinuationRetryWait() throws Exception {
    var scenario = pendingContinuationCheckpoint();
    var attempt = scenario.attempt();
    when(scenario.store().initState(eq(JOB_UUID), anyString(), anyString(), eq(7L)))
        .thenThrow(new RatchetTransientStoreException("store failed"))
        .thenReturn(StateWriteResult.UPDATED);
    jobTask.setRetrySleeper(
        ms -> {
          Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
          runDuringWorkerPause(attempt::flushStateQuietly);
        });

    jobTask.call();

    verify(scenario.store(), times(2))
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), contains("pending"), eq(7L));
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
  }

  @Test
  void shutdownSavesWhileWatchdogTaskIsQueued() throws Exception {
    var scenario = pendingContinuationCheckpoint();
    var attempt = scenario.attempt();
    var admission = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(admission);
    beforeWorkerFlush(
        writer -> {
          Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
          admission.close();
          runDuringWorkerPause(writer::flushForShutdown);
        });

    jobTask.call();

    verify(scenario.store())
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), contains("pending"), eq(7L));
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
  }

  private void beforeWorkerFlush(Consumer<JobCheckpointWriter> action) {
    // The second status read checks for cancellation after the body returns.
    when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(JobStatus.RUNNING)
        .thenAnswer(
            call -> {
              var writer = ArgumentCaptor.forClass(JobCheckpointWriter.class);
              verify(jobStateFlusher).markDirty(writer.capture());
              action.accept(writer.getValue());
              return JobStatus.RUNNING;
            });
  }

  private static void runDuringWorkerPause(Runnable action) {
    var task = new FutureTask<Void>(action, null);
    new Thread(task).start();
    try {
      Assertions.assertDoesNotThrow(() -> task.get(5, TimeUnit.SECONDS));
    } finally {
      task.cancel(true);
    }
  }

  private ContinuationScenario pendingContinuationCheckpoint() throws Exception {
    var scenario =
        continuationScenario(
            () -> {
              JobContext.current().checkpoint("pending");
              checkpointCommit.run();
              JobContext.current().requestContinuation();
            },
            2);
    when(checkpointRegistrar.registerAfterCommit(any()))
        .thenAnswer(
            call -> {
              checkpointCommit = call.getArgument(0);
              return AfterCommitRegistrar.Result.REGISTERED;
            });
    lenient()
        .when(scenario.store().initState(eq(JOB_UUID), anyString(), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    return scenario;
  }

  @Test
  void shutdownAndWorkerCountTheSameCheckpointLossOnce() throws Exception {
    JobStateStore state =
        runWithShutdownDrain(
            store -> {
              when(store.initState(
                      eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L)))
                  .thenThrow(new IllegalStateException("store failed"));
              when(store.initState(
                      eq(JOB_UUID), eq(JobProgressWriter.NAMESPACE), anyString(), eq(7L)))
                  .thenReturn(StateWriteResult.UPDATED);
            });

    verify(state, times(2))
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
    verify(observabilityFacade).recordFinalStateWriteLost("checkpoint");
  }

  @Test
  void workerSavesItsLastStateAfterAShutdownDrain() throws Exception {
    JobStateStore state =
        runWithShutdownDrain(
            store -> {
              when(store.initState(eq(JOB_UUID), anyString(), anyString(), eq(7L)))
                  .thenReturn(StateWriteResult.UPDATED);
              when(store.updateState(eq(JOB_UUID), anyString(), anyString(), eq(0), eq(7L)))
                  .thenReturn(StateWriteResult.UPDATED);
            });

    verify(state)
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), contains("drained"), eq(7L));
    verify(state)
        .updateState(
            eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), contains("last"), eq(0), eq(7L));
    verify(state).initState(eq(JOB_UUID), eq(JobProgressWriter.NAMESPACE), anyString(), eq(7L));
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
  }

  @Test
  void shutdownDrainTriesTheCheckpointOnceAndCountsTheLoss() throws Exception {
    JobStateStore state =
        runWithShutdownDrain(
            store ->
                when(store.initState(eq(JOB_UUID), anyString(), anyString(), eq(7L)))
                    .thenThrow(new RatchetTransientStoreException("store failed"))
                    .thenReturn(StateWriteResult.UPDATED));

    verify(state, times(2))
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
    verify(observabilityFacade).recordFinalStateWriteLost("checkpoint");
    verify(observabilityFacade, never()).recordFinalStateWriteLost("progress");
  }

  /** Drains during the body, as shutdown does, then lets the worker report and finish. */
  @SuppressWarnings("unchecked")
  private JobStateStore runWithShutdownDrain(Consumer<JobStateStore> writes) throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1"));
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore state = pendingCheckpointStore();
    lenient().when(state.getState(eq(JOB_UUID), anyString())).thenReturn(Optional.empty());
    writes.accept(state);
    jobTask.setRetrySleeper(ms -> Assertions.fail("No save may wait for a retry"));
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("drained");
              checkpointCommit.run();
              JobContext.current().progress(1, 2);
              ArgumentCaptor<FlushableState> queued = ArgumentCaptor.forClass(FlushableState.class);
              verify(jobStateFlusher, times(2)).markDirty(queued.capture());
              var drain = new JobStateFlusher(RatchetOptions.defaults());
              queued.getAllValues().forEach(drain::markDirty);
              drain.flushAll();
              verify(state, never())
                  .initState(eq(JOB_UUID), eq(JobProgressWriter.NAMESPACE), anyString(), eq(7L));
              JobContext.current().checkpoint("last");
              checkpointCommit.run();
              return "done";
            });
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);
    Assertions.assertDoesNotThrow(jobTask::call);
    return state;
  }

  @Test
  @SuppressWarnings("unchecked")
  void cancellationFoundAfterBodyReturnsSkipsBothFinalWrites() throws Exception {
    JobEntity job = cancelScenario(false);
    jobTask.attach(cancelAttempt());
    JobStateStore state = pendingCheckpointStore();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("pending");
              checkpointCommit.run();
              JobContext.current().progress(1, 2);
              return "done";
            });

    jobTask.call();

    verifyCanceledExecution(job);
    verifyNoInteractions(state);
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
  }

  @Test
  void canceledWorkerSkipsBothFinalWrites() throws Exception {
    assertFinalFlush(false, FlushFailure.CANCELED);
  }

  @Test
  void supersededWorkerSkipsBothFinalWrites() throws Exception {
    assertFinalFlush(false, FlushFailure.STALE);
  }

  private enum FlushFailure {
    CANCELED,
    STALE,
    REJECTED,
    ATTACHED,
    CLOSE,
    NONE,
    PERMANENT,
    ONCE,
    ALWAYS,
    INTERRUPTED,
    INTERRUPT,
    SUPERSEDE
  }

  @SuppressWarnings("unchecked")
  private void assertFinalFlush(boolean failure, FlushFailure mode) throws Exception {
    boolean interrupted = mode == FlushFailure.INTERRUPTED;
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore stateStore = pendingCheckpointStore();
    lenient()
        .when(stateStore.getState(JOB_UUID, JobProgressWriter.NAMESPACE))
        .thenReturn(Optional.empty());
    lenient()
        .when(
            stateStore.initState(
                eq(JOB_UUID), eq(JobProgressWriter.NAMESPACE), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    FinalizationAdmission admission = new FinalizationAdmission();
    if (mode == FlushFailure.CLOSE) attempt.bindFinalizationAdmission(admission);
    List<Long> sleeps = new ArrayList<>();
    jobTask.setRetrySleeper(
        ms -> {
          if (mode == FlushFailure.CLOSE) admission.close();
          if (mode == FlushFailure.ALWAYS) {
            // A timer may already have taken these writers out of the dirty queue.
            ArgumentCaptor<FlushableState> queued = ArgumentCaptor.forClass(FlushableState.class);
            verify(jobStateFlusher, times(2)).markDirty(queued.capture());
            queued.getAllValues().forEach(FlushableState::flush);
          }
          sleeps.add(ms);
          if (mode == FlushFailure.INTERRUPT) throw new InterruptedException();
          if (mode == FlushFailure.SUPERSEDE) attempt.markSuperseded();
        });
    boolean skip = mode == FlushFailure.CANCELED || mode == FlushFailure.STALE;
    boolean checkpointOnly = mode == FlushFailure.REJECTED || mode == FlushFailure.SUPERSEDE;
    if (!skip && mode != FlushFailure.NONE) {
      for (String namespace : List.of(JobCheckpointWriter.NAMESPACE, JobProgressWriter.NAMESPACE)) {
        if (checkpointOnly && namespace.equals(JobProgressWriter.NAMESPACE)) continue;
        var write = when(stateStore.initState(eq(JOB_UUID), eq(namespace), anyString(), eq(7L)));
        if (mode == FlushFailure.REJECTED) write.thenReturn(StateWriteResult.SUPERSEDED);
        else if (mode == FlushFailure.PERMANENT)
          write.thenThrow(new IllegalStateException("store failed"));
        else {
          var failed = write.thenThrow(new RatchetTransientStoreException("store failed"));
          if (mode == FlushFailure.ONCE) failed.thenReturn(StateWriteResult.UPDATED);
        }
      }
    }
    RuntimeException error = new IllegalStateException("payload failed");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("pending");
              checkpointCommit.run();
              JobContext.current().progress(5, 5);
              if (mode == FlushFailure.CANCELED) attempt.requestUserCancel();
              if (mode == FlushFailure.STALE) attempt.markSuperseded();
              if (mode == FlushFailure.ATTACHED) {
                Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
                attempt.flushStateQuietly();
              }
              if (interrupted) Thread.currentThread().interrupt();
              if (failure) throw error;
              return "done";
            });
    if (failure) {
      when(validationFacade.shouldNotRetry(error)).thenReturn(true);
      when(lifecycleFacade.completeFailure(
              eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
          .thenReturn(true);
    } else {
      when(lifecycleFacade.completeSuccess(
              any(JobEntity.class),
              any(),
              any(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              nullable(Integer.class)))
          .thenReturn(true);
    }
    Logger logger = Logger.getLogger(JobTask.class.getName());
    Handler handler = mock(Handler.class);
    logger.addHandler(handler);
    try {
      Assertions.assertDoesNotThrow(jobTask::call);
      ArgumentCaptor<JobCheckpointWriter> writer =
          ArgumentCaptor.forClass(JobCheckpointWriter.class);
      verify(jobStateFlusher).markDirty(writer.capture());
      ArgumentCaptor<JobProgressWriter> progress = ArgumentCaptor.forClass(JobProgressWriter.class);
      verify(jobStateFlusher).markDirty(progress.capture());
      InOrder order = inOrder(stateStore, lifecycleFacade, jobStateFlusher);
      int tries = mode == FlushFailure.ALWAYS ? 3 : mode == FlushFailure.ONCE ? 2 : 1;
      Assertions.assertEquals(
          switch (mode) {
            case ALWAYS -> 4;
            case ONCE -> 2;
            case INTERRUPT, SUPERSEDE, CLOSE -> 1;
            default -> 0;
          },
          sleeps.size());
      Assertions.assertTrue(sleeps.stream().mapToLong(Long::longValue).sum() < 2000);
      if (interrupted || mode == FlushFailure.INTERRUPT)
        Assertions.assertTrue(Thread.currentThread().isInterrupted());
      if (skip) verifyNoInteractions(stateStore);
      for (String kind : List.of("checkpoint", "progress")) {
        boolean skipped = skip || (checkpointOnly && kind.equals("progress"));
        if (skipped) {
          verify(stateStore, never()).getState(JOB_UUID, "ratchet." + kind);
          verify(stateStore, never())
              .initState(eq(JOB_UUID), eq("ratchet." + kind), anyString(), eq(7L));
        } else {
          ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
          order
              .verify(stateStore, times(tries))
              .initState(eq(JOB_UUID), eq("ratchet." + kind), json.capture(), eq(7L));
          Assertions.assertEquals(1, json.getAllValues().stream().distinct().count());
        }
        boolean lost =
            !skipped
                && switch (mode) {
                  case REJECTED, SUPERSEDE, NONE, ONCE -> false;
                  default -> true;
                };
        verify(observabilityFacade, times(lost ? 1 : 0)).recordFinalStateWriteLost(kind);
        verify(handler, times(lost ? 1 : 0))
            .publish(
                argThat(
                    r ->
                        r.getLevel().intValue() >= Level.WARNING.intValue()
                            && r.getMessage()
                                .contains("Final " + kind + " flush failed for job " + JOB_UUID)
                            && (!lost || r.getThrown() != null)));
      }
      if (failure)
        order
            .verify(lifecycleFacade)
            .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
      else
        order
            .verify(lifecycleFacade)
            .completeSuccess(
                any(JobEntity.class),
                any(),
                any(),
                any(),
                any(),
                anyLong(),
                anyLong(),
                nullable(Integer.class));
      if (mode == FlushFailure.REJECTED) verify(jobStateFlusher).remove(writer.getValue());
      else order.verify(jobStateFlusher).remove(writer.getValue());
      Assertions.assertFalse(writer.getValue().hasUnflushed());
      verify(jobStateFlusher).remove(progress.getValue());
    } finally {
      logger.removeHandler(handler);
      Thread.interrupted();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void tokenlessAttemptCreatesNoCheckpointWriter() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1"));
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    AtomicReference<JobContext> context = new AtomicReference<>();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              context.set(JobContext.current());
              return "done";
            });
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    Assertions.assertNotNull(context.get());
    context.get().progress(5, 5);
    Assertions.assertThrows(IllegalStateException.class, () -> context.get().checkpoint("unbound"));
    verify(jobStore, never()).capability(JobStateStore.class);
    verify(jobStateFlusher, never()).remove(any());
    verify(jobStateFlusher, never()).markDirty(any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void missingStateCapabilityCreatesNoProgressWriter() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1"));
    when(jobStore.capability(JobStateStore.class)).thenReturn(Optional.empty());
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().progress(5, 5);
              return "done";
            });
    jobTask.call();
    verify(jobStateFlusher, never()).markDirty(any(JobProgressWriter.class));
    verify(jobStateFlusher, never()).remove(any(JobProgressWriter.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void cooperativeCheckpointFlushOwnsTimeoutBeforeTransition() throws Exception {
    JobTimeoutHandler timeout = mock(JobTimeoutHandler.class);
    JobTask task = newJobTaskWithTimeoutHandler(timeout);
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(task, job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    task.attach(attempt);
    attempt.requestCancellation();
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore stateStore = pendingCheckpointStore();
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(stateStore.initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L)))
        .thenAnswer(
            call -> {
              watchdogClaimed.set(attempt.claimTimeoutForWatchdog());
              return StateWriteResult.UPDATED;
            });
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("pending");
              checkpointCommit.run();
              throw new CancellationRequestedException("stop");
            });
    task.call();
    ArgumentCaptor<JobCheckpointWriter> writer = ArgumentCaptor.forClass(JobCheckpointWriter.class);
    verify(jobStateFlusher).markDirty(writer.capture());
    InOrder order = inOrder(stateStore, timeout, jobStateFlusher);
    order
        .verify(stateStore)
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
    order.verify(timeout).processCooperativeTimeout(attempt);
    order.verify(jobStateFlusher).remove(writer.getValue());
    Assertions.assertEquals(
        Boolean.FALSE, watchdogClaimed.get(), "worker must already own timeout");
    verify(stateStore, times(1))
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
  }

  private JobStateStore pendingCheckpointStore() {
    JobStateStore stateStore = mock(JobStateStore.class);
    when(jobStore.capability(JobStateStore.class)).thenReturn(Optional.of(stateStore));
    lenient()
        .when(stateStore.getState(JOB_UUID, JobCheckpointWriter.NAMESPACE))
        .thenReturn(Optional.empty());
    lenient()
        .when(
            stateStore.initState(
                eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    when(checkpointRegistrar.registerAfterCommit(any()))
        .thenAnswer(
            call -> {
              checkpointCommit = call.getArgument(0);
              return AfterCommitRegistrar.Result.REGISTERED;
            });
    return stateStore;
  }

  @Test
  void requestedCancellationUsesTimeoutTransition() throws Exception {
    runCooperativeScenario(true, false, attempt -> new CancellationRequestedException("stop"));
  }

  @Test
  void watchdogClaimedCancellationDefersTransition() throws Exception {
    runCooperativeScenario(true, true, attempt -> new CancellationRequestedException("stop"));
  }

  @Test
  void unrequestedCancellationIsOrdinaryFailure() throws Exception {
    runCooperativeScenario(false, false, attempt -> new CancellationRequestedException("stop"));
  }

  @Test
  void cancellationCreatedBeforeRequestIsOrdinaryFailure() throws Exception {
    runCooperativeScenario(
        false,
        false,
        attempt -> {
          CancellationRequestedException early = new CancellationRequestedException("stop");
          // The watchdog requests cancellation while the exception unwinds.
          attempt.requestCancellation();
          return early;
        });
  }

  @Test
  void wrappedCancellationCreatedBeforeRequestIsOrdinaryFailure() throws Exception {
    runCooperativeScenario(
        false,
        false,
        attempt -> {
          CancellationRequestedException early = new CancellationRequestedException("stop");
          attempt.requestCancellation();
          return new RuntimeException("wrapped after the request", early);
        });
  }

  @Test
  void normalReturnAfterRequestStillSucceedsAndContextExposesAttempt() throws Exception {
    runCooperativeScenario(true, false, null);
  }

  @Test
  void wrappedCancellationUsesTimeoutTransition() throws Exception {
    runCooperativeScenario(
        true, false, attempt -> new RuntimeException(new CancellationRequestedException("stop")));
  }

  @Test
  void cooperativeTransitionFailureHandsTimeoutBack() throws Exception {
    runCooperativeFailureScenario(false, false, false);
  }

  @Test
  void cooperativeExecutionSaveFailureHandsTimeoutBack() throws Exception {
    runCooperativeFailureScenario(true, false, false);
  }

  @Test
  void cooperativeExecutionSaveFailureRetriesSaveWhenWatchdogAlreadyPassed() throws Exception {
    runCooperativeFailureScenario(true, true, false);
  }

  @Test
  void repeatedCooperativeExecutionSaveFailureAfterWatchdogPassedDoesNotEscape() throws Exception {
    runCooperativeFailureScenario(true, true, true);
  }

  @Test
  void staleCancellationFromEarlierAttemptIsOrdinaryFailure() throws Exception {
    CancellationRequestedException stale = cancellationFromPreviousAttempt();
    runCooperativeScenario(true, false, attempt -> stale, false, false, false, false, false);
  }

  @Test
  void wrappedStaleCancellationFromEarlierAttemptIsOrdinaryFailure() throws Exception {
    CancellationRequestedException stale = cancellationFromPreviousAttempt();
    runCooperativeScenario(
        true,
        false,
        attempt -> new RuntimeException("wrapped", stale),
        false,
        false,
        false,
        false,
        false);
  }

  @Test
  @SuppressWarnings("unchecked")
  void executingContextExposesTokenAndReadsCurrentClaim() throws Exception {
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "cooperativePayload",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(jobStore.currentClaim(JOB_UUID))
        .thenReturn(Optional.of(new ClaimState(JobStatus.RUNNING, 7, job.getAttempts())));
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              JobContext context = JobContext.current();
              Assertions.assertEquals(attempt.token(), context.attemptToken());
              Assertions.assertTrue(context.isCurrentAttempt());
              return invocation.<Callable<?>>getArgument(2).call();
            });
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    verify(jobStore).currentClaim(JOB_UUID);
  }

  private CancellationRequestedException cancellationFromPreviousAttempt() {
    Attempt previous =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1");
    previous.requestCancellation();
    JobContext.bind(
        JOB_UUID,
        null,
        Map.of(),
        null,
        null,
        previous.deadline(),
        previous::isCancellationRequested,
        previous.cancellationIdentity());
    try {
      CancellationRequestedException stale = new CancellationRequestedException("stop");
      Assertions.assertTrue(stale.isCancellationRequested());
      return stale;
    } finally {
      JobContext.clear();
    }
  }

  @Test
  void cooperativeFailureRetriesWhenWatchdogAlreadyPassed() throws Exception {
    runCooperativeFailureScenario(false, true, false);
  }

  @Test
  void repeatedCooperativeFailureAfterWatchdogPassedDoesNotEscape() throws Exception {
    runCooperativeFailureScenario(false, true, true);
  }

  @SuppressWarnings("unchecked")
  private void runCooperativeScenario(
      boolean requested, boolean claimed, Function<Attempt, RuntimeException> failure)
      throws Exception {
    runCooperativeScenario(requested, claimed, failure, false, false, false, false, requested);
  }

  private void runCooperativeFailureScenario(
      boolean saveFails, boolean watchdogPassed, boolean retryFails) throws Exception {
    runCooperativeScenario(
        true,
        false,
        attempt -> new CancellationRequestedException("stop"),
        true,
        saveFails,
        watchdogPassed,
        retryFails,
        true);
  }

  @SuppressWarnings("unchecked")
  private void runCooperativeScenario(
      boolean requested,
      boolean claimed,
      Function<Attempt, RuntimeException> failure,
      boolean handlingFails,
      boolean saveFails,
      boolean watchdogPassed,
      boolean retryFails,
      boolean expectCooperative)
      throws Exception {
    JobTimeoutHandler timeoutHandler = mock(JobTimeoutHandler.class);
    Attempt attempt =
        new Attempt(
            JOB_UUID,
            FIXED_NOW.plusSeconds(30),
            30,
            FIXED_NOW,
            expectCooperative ? 2 : 0,
            0L,
            "node-1");
    if (requested) {
      attempt.requestCancellation();
    }
    if (claimed) {
      Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
    }
    JobTask task = newJobTaskWithTimeoutHandler(timeoutHandler);
    JobEntity job = createTestJob();
    if (expectCooperative) {
      job.setAttempts(2);
    }
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "cooperativePayload",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    initJobTaskWithDefaultStubs(task, job);
    task.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(invocation -> invocation.<Callable<?>>getArgument(2).call());
    if (failure == null) {
      when(lifecycleFacade.completeSuccess(
              any(JobEntity.class),
              any(),
              any(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              nullable(Integer.class)))
          .thenReturn(true);
    }
    if (handlingFails) {
      if (retryFails) recordOutcomeRetries();
      if (saveFails) {
        AtomicInteger saves = new AtomicInteger();
        doAnswer(
                invocation -> {
                  Assertions.assertEquals(
                      ExecutionStatus.FAILED,
                      invocation.<JobExecutionEntity>getArgument(0).getStatus());
                  if (saves.incrementAndGet() == 1) {
                    if (watchdogPassed) {
                      Assertions.assertFalse(attempt.claimTimeoutForWatchdog());
                    }
                    throw new IllegalStateException("execution store down");
                  }
                  if (!watchdogPassed || (retryFails && saves.get() == 2)) {
                    throw new IllegalStateException("execution store still down");
                  }
                  return null;
                })
            .when(observabilityFacade)
            .saveExecution(any(JobExecutionEntity.class));
      } else {
        AtomicInteger calls = new AtomicInteger();
        doAnswer(
                invocation -> {
                  Assertions.assertSame(attempt, invocation.getArgument(0));
                  Assertions.assertEquals(2, invocation.<Attempt>getArgument(0).baselineAttempts());
                  if (calls.incrementAndGet() == 1) {
                    if (watchdogPassed) {
                      Assertions.assertFalse(attempt.claimTimeoutForWatchdog());
                    }
                    throw new IllegalStateException("timeout store down");
                  }
                  if (retryFails && calls.get() == 2) {
                    throw new IllegalStateException("timeout store still down");
                  }
                  return null;
                })
            .when(timeoutHandler)
            .processCooperativeTimeout(attempt);
      }
    }
    COOPERATIVE_FAILURE.set(failure == null ? null : () -> failure.apply(attempt));
    try {
      Assertions.assertDoesNotThrow(task::call);
      JobContext observed = COOPERATIVE_CONTEXT.get();
      Assertions.assertNotNull(observed);
      Assertions.assertEquals(Optional.of(attempt.deadline()), observed.deadline());
      Assertions.assertEquals(
          attempt.isCancellationRequested(), observed.isCancellationRequested());
      if (failure != null && expectCooperative && claimed) {
        ArgumentCaptor<JobExecutionEntity> execution =
            ArgumentCaptor.forClass(JobExecutionEntity.class);
        verify(observabilityFacade).saveExecution(execution.capture());
        Assertions.assertEquals(ExecutionStatus.FAILED, execution.getValue().getStatus());
        Assertions.assertEquals(
            CancellationRequestedException.class.getName(), execution.getValue().getErrorClass());
        Assertions.assertEquals(
            CancellationRequestedException.class.getName(), execution.getValue().getErrorMessage());
      }
      if (failure != null && expectCooperative && !claimed) {
        verify(
                timeoutHandler,
                times(saveFails ? (watchdogPassed && !retryFails ? 1 : 0) : watchdogPassed ? 2 : 1))
            .processCooperativeTimeout(attempt);
        Assertions.assertEquals(2, attempt.baselineAttempts());
        Assertions.assertEquals(handlingFails && !watchdogPassed, attempt.isTimeoutHandedBack());
        ArgumentCaptor<JobExecutionEntity> execution =
            ArgumentCaptor.forClass(JobExecutionEntity.class);
        verify(observabilityFacade, times(saveFails && watchdogPassed ? 2 : 1))
            .saveExecution(execution.capture());
        if (retryFails) {
          Assertions.assertEquals(1, outcomePending.size());
          runOutcomeRetryOffWorker();
          verify(timeoutHandler, times(saveFails ? 1 : 3)).processCooperativeTimeout(attempt);
          Assertions.assertTrue(outcomePending.isEmpty());
        }
        for (JobExecutionEntity saved : execution.getAllValues()) {
          Assertions.assertEquals(ExecutionStatus.FAILED, saved.getStatus());
          // The mock sanitizer returns null, so history falls back to the class, never raw text.
          Assertions.assertEquals(saved.getErrorClass(), saved.getErrorMessage());
        }
      } else {
        verify(timeoutHandler, never()).processCooperativeTimeout(any());
      }
      if (failure != null && !expectCooperative) {
        verify(lifecycleFacade)
            .completeFailure(
                argThat(failed -> failed.getAttempts() == 1),
                eq(JobStatus.RUNNING),
                eq(false),
                eq(0));
      } else {
        verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
      }
      if (expectCooperative) {
        verify(lifecycleFacade, never())
            .completeFailure(any(JobEntity.class), any(), anyBoolean(), nullable(Integer.class));
        verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
      }
      if (failure == null) {
        verify(lifecycleFacade)
            .completeSuccess(
                eq(job), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
      }
      attempt.requestCancellation();
      Assertions.assertTrue(observed.isCancellationRequested());
      Assertions.assertNull(JobContext.currentOrNull());
    } finally {
      COOPERATIVE_FAILURE.remove();
      COOPERATIVE_CONTEXT.remove();
    }
  }

  private final ClassPolicy classPolicy = className -> true;
  private Runnable checkpointCommit;

  @Mock private AfterCommitRegistrar checkpointRegistrar;
  private final JobStateFlusher jobStateFlusher = mockStateFlusher();
  @Mock private JobStore jobStore;
  @Mock private ResourcePermitService resourcePermitService;
  @Mock private PostExecutionHandler lifecycleFacade;
  @Mock private NodeIdentityProvider nodeIdProvider;
  @Mock private ExecutionObserver observabilityFacade;
  @Mock private PreExecutionValidator validationFacade;
  private RatchetOptions options = RatchetOptions.defaults();
  @Mock private BeanResolver beanResolver;
  @Mock private RetryPolicy retryPolicy;
  @Mock private ResilienceStrategy resilienceStrategy;
  @Mock private ErrorSanitizer errorSanitizer;

  private JobTask jobTask;

  private static final AtomicReference<CountDownLatch> BODY_ENTERED = new AtomicReference<>();

  /** A body that runs until the watchdog interrupts it. */
  public static String waitForTheWatchdog() throws InterruptedException {
    BODY_ENTERED.get().countDown();
    Thread.sleep(30_000);
    throw new AssertionError("the watchdog did not interrupt the body");
  }

  public static String testJobMethod() {
    return "done";
  }

  public static String captureSignalDecision() {
    OBSERVED_SIGNAL_DECISION.set(JobContext.current().signalPayload(SignalDecision.class));
    return "done";
  }

  public static String captureSignalString() {
    OBSERVED_SIGNAL_STRING.set(JobContext.current().signalPayload(String.class));
    return "done";
  }

  public static void failingCallback() {
    throw new IllegalStateException("callback boom");
  }

  public static void captureCustomArgument(CustomArgument argument) {
    OBSERVED_CUSTOM_ARGUMENT.set(argument);
  }

  @Test
  void lostSuccessReplyStillCompletesHistoryAndInvokesCallback() throws Exception {
    JobEntity job = createTestJob();
    SerializableConsumer<JobContext> callback = CallbackRecorder::success;
    job.setOnSuccessPayload(JobPayloadFactory.fromLambda(callback));
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1"));
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    succeedBody();
    WorkflowScheduler workflow = mock(WorkflowScheduler.class);
    when(workflow.planCompletion(any(), eq(false))).thenReturn(WorkflowCompletionPlan.empty());
    PostExecutionHandler completions =
        new PostExecutionHandler(null, workflow, null, null, jobStore);
    when(lifecycleFacade.completeSuccess(
            eq(job), any(), any(), any(), any(), anyLong(), anyLong(), any()))
        .thenAnswer(delegatesTo(completions));
    AtomicReference<UUID> token = new AtomicReference<>();
    when(jobStore.commitCompletion(any()))
        .thenAnswer(
            call -> {
              if (token.compareAndSet(null, call.<JobCompletionPlan>getArgument(0).commitToken())) {
                throw new RatchetTransientStoreException("lost commit acknowledgement");
              }
              return JobCompletionResult.notCommitted();
            });
    AtomicInteger reads = new AtomicInteger();
    when(jobStore.wasCompletionCommitted(eq(JOB_UUID), eq(JobStatus.SUCCEEDED), eq(0L), any()))
        .thenAnswer(
            call -> {
              Assertions.assertEquals(token.get(), call.getArgument(3));
              if (reads.incrementAndGet() <= 3)
                throw new RatchetTransientStoreException("store unavailable");
              return true;
            });

    jobTask.call();

    verify(jobStore).commitCompletion(any());
    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, execution.getValue().getStatus());
    Assertions.assertEquals(JobStatus.SUCCEEDED, job.getStatus());
    Assertions.assertEquals(JOB_UUID, CallbackRecorder.context.jobId());
    verify(observabilityFacade).recordJobSuccess(eq(job), anyLong());
  }

  @Test
  @SuppressWarnings("unchecked")
  void successCallbacksReceiveTheCurrentContextForInlineAndMethodReference() throws Exception {
    for (SerializableConsumer<JobContext> callback :
        List.<SerializableConsumer<JobContext>>of(
            ctx -> CallbackRecorder.success(ctx), CallbackRecorder::success)) {
      CallbackRecorder.reset();
      JobEntity job = createTestJob();
      job.setOnSuccessPayload(JobPayloadFactory.fromLambda(callback));
      initJobTaskWithDefaultStubs(job);
      when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
      when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
      when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
          .thenAnswer(invocation -> ((Callable<?>) invocation.getArgument(2)).call());
      when(lifecycleFacade.completeSuccess(
              any(JobEntity.class),
              any(),
              any(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              nullable(Integer.class)))
          .thenReturn(true);

      jobTask.call();

      Assertions.assertNotNull(CallbackRecorder.context);
      Assertions.assertEquals(JOB_UUID, CallbackRecorder.context.jobId());
      Assertions.assertSame(CallbackRecorder.currentContext, CallbackRecorder.context);
      Assertions.assertNull(JobContext.currentOrNull());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void terminalFailureCallbacksReceiveTheOriginalExceptionForBothForms() throws Exception {
    for (SerializableBiConsumer<JobContext, Throwable> callback :
        List.<SerializableBiConsumer<JobContext, Throwable>>of(
            (ctx, err) -> CallbackRecorder.failure(ctx, err), CallbackRecorder::failure)) {
      CallbackRecorder.reset();
      JobEntity job = createTestJob();
      job.setMaxRetries(0);
      job.setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
      initJobTaskWithDefaultStubs(job);
      when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
      when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
      RuntimeException failure = new IllegalStateException("final attempt failed");
      doThrow(failure).when(resilienceStrategy).execute(anyString(), any(), any(Callable.class));
      when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
      when(lifecycleFacade.completeFailure(
              eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
          .thenReturn(true);

      jobTask.call();

      Assertions.assertNotNull(CallbackRecorder.context);
      Assertions.assertEquals(JOB_UUID, CallbackRecorder.context.jobId());
      Assertions.assertSame(CallbackRecorder.currentContext, CallbackRecorder.context);
      Assertions.assertSame(failure, CallbackRecorder.failure);
      Assertions.assertNull(JobContext.currentOrNull());
    }
  }

  @Test
  void constructorRejectsNullClock() {
    Assertions.assertThrows(
        NullPointerException.class,
        () ->
            new JobTask(
                jobStore,
                resourcePermitService,
                lifecycleFacade,
                nodeIdProvider,
                observabilityFacade,
                validationFacade,
                new JobPayloadInvoker(beanResolver, classPolicy),
                new JobTransaction(),
                new AttemptCompletions(lifecycleFacade, observabilityFacade),
                retryPolicy,
                resilienceStrategy,
                errorSanitizer,
                context -> null,
                null,
                null,
                null,
                mock(AfterCommitRegistrar.class),
                mock(JobStateFlusher.class),
                null,
                new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
                new PermitReleases(
                    2,
                    resourcePermitService,
                    () -> permitReleaseScheduler,
                    null,
                    outcomeClock::get),
                writes,
                null,
                null,
                RatchetOptions.builder().build()));
  }

  private static JobLogger noopLogger() {
    return new JobLogger() {
      @Override
      public void info(String message) {}

      @Override
      public void debug(String message) {}

      @Override
      public void warn(String message) {}

      @Override
      public void error(String message) {}

      @Override
      public void trace(String message) {}
    };
  }

  @BeforeEach
  void setUp() {
    writes = spy(new AttemptWrites(2, jobStore, () -> outcomeScheduler, null, outcomeClock::get));
    lenient()
        .doReturn(false)
        .when(writes)
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    lenient()
        .when(lifecycleFacade.retryClaim(eq(jobStore), any(ClaimRetry.class)))
        .thenAnswer(call -> jobStore.retryClaim(call.getArgument(1)));
    lenient()
        .when(lifecycleFacade.retryClaimInCurrentTransaction(eq(jobStore), any(ClaimRetry.class)))
        .thenAnswer(call -> jobStore.retryClaim(call.getArgument(1)));
    CallbackRecorder.reset();
    OBSERVED_SIGNAL_DECISION.remove();
    OBSERVED_CUSTOM_ARGUMENT.remove();
    JsonbTestPayloadSerializer serializer = new JsonbTestPayloadSerializer();
    unitTransactions = spy(new JobTransaction());
    jobTask =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            new JobPayloadInvoker(beanResolver, classPolicy),
            unitTransactions,
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> new JBossLoggingJobLogger(context.jobId(), null),
            new DefaultResultPersistenceStrategy(RatchetOptions.defaults(), serializer, null),
            null,
            serializer,
            checkpointRegistrar,
            jobStateFlusher,
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            Clock.systemUTC(),
            null,
            RatchetOptions.defaults());
  }

  @AfterEach
  void tearDown() {
    CONTINUATION_PAYLOAD.remove();
    CallbackRecorder.reset();
    OBSERVED_SIGNAL_DECISION.remove();
    OBSERVED_SIGNAL_STRING.remove();
    OBSERVED_CUSTOM_ARGUMENT.remove();
    EncryptionHolder.disable();
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_restoresCustomArgumentTypeAfterPersistenceRoundTrip() throws Exception {
    CustomArgument argument = new CustomArgument("invoice-42", 3);
    JobPayload scheduled =
        JobPayloadFactory.fromLambda(
            (SerializableCheckedRunnable) () -> captureCustomArgument(argument));
    JobPayloadConverter converter = new JobPayloadConverter();
    JobPayload reloaded =
        converter.convertToEntityAttribute(converter.convertToDatabaseColumn(scheduled));
    Assertions.assertInstanceOf(Map.class, reloaded.args().get(0));

    JobEntity job = createTestJob();
    job.setPayload(reloaded);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(invocation -> ((Callable<?>) invocation.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    Assertions.assertEquals(argument, OBSERVED_CUSTOM_ARGUMENT.get());
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_invokesResilienceStrategyExecute() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(resilienceStrategy)
        .execute(
            eq(JobTaskTest.class.getSimpleName() + ".testJobMethod"), any(), any(Callable.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_failsJobWhenExecutionHistoryStartWriteFails() throws Exception {
    // The execution-history write (startExecution) is durable state, not a metric. When it fails
    // before the payload runs, the job must fail through normal handling — not escape to the
    // worker thread and strand the claimed job in RUNNING until orphan recovery.
    JobMdcContext.clear();
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    RuntimeException auditError = new RuntimeException("audit store down");
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
        .thenThrow(auditError);
    when(validationFacade.shouldNotRetry(auditError)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, auditError)).thenReturn(false);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    // The payload never ran, and the job was failed cleanly through the terminal DLQ path.
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    // No JobStartedEvent is published when the job fails before it begins executing.
    verify(observabilityFacade, never()).publishEvent(any(JobStartedEvent.class));
    Assertions.assertNull(
        MDC.get(JobMdcContext.MDC_JOB_ID),
        "MDC job id must be cleared after an execution-history write failure");
    Assertions.assertThrows(
        IllegalStateException.class,
        JobContext::current,
        "JobContext must be unbound after an execution-history write failure");
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_passesMethodScopedServiceName() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<String> serviceNameCaptor = ArgumentCaptor.forClass(String.class);
    verify(resilienceStrategy).execute(serviceNameCaptor.capture(), any(), any(Callable.class));
    Assertions.assertEquals(
        JobTaskTest.class.getSimpleName() + ".testJobMethod", serviceNameCaptor.getValue());
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_usesAnnotatedServiceNameWhenPresent() throws Exception {
    JobEntity job = createTestJob();
    job.setPayload(
        new JobPayload(
            AnnotatedJobTarget.class.getName(),
            "annotatedJobMethod",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<CircuitBreakerExceptionFilter> filterCaptor =
        ArgumentCaptor.forClass(CircuitBreakerExceptionFilter.class);
    verify(resilienceStrategy)
        .execute(eq("external-api"), filterCaptor.capture(), any(Callable.class));
    Assertions.assertEquals(
        List.of(IllegalStateException.class), filterCaptor.getValue().recordExceptions());
    Assertions.assertEquals(
        List.of(IllegalArgumentException.class), filterCaptor.getValue().ignoreExceptions());
  }

  @Test
  void call_checksServiceAvailableBeforeExecution() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(
            JobTaskTest.class.getSimpleName() + ".testJobMethod"))
        .thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(resilienceStrategy)
        .isServiceAvailable(JobTaskTest.class.getSimpleName() + ".testJobMethod");
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_serviceUnavailable_skipsExecution() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(
            JobTaskTest.class.getSimpleName() + ".testJobMethod"))
        .thenReturn(false);

    jobTask.call();

    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L));
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_executeOpenCircuitException_reschedulesWithoutCountingTaskFailure() throws Exception {
    JobEntity job = createTestJob();
    job.setAttempts(2);
    initJobTaskWithDefaultStubs(job);
    String serviceName = JobTaskTest.class.getSimpleName() + ".testJobMethod";
    CircuitBreakerOpenException rejection =
        new CircuitBreakerOpenException("Circuit breaker OPEN for service: " + serviceName);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(serviceName)).thenReturn(true);
    when(resilienceStrategy.execute(eq(serviceName), any(), any(Callable.class)))
        .thenThrow(rejection);
    when(resilienceStrategy.getRetryDelay(serviceName)).thenReturn(Duration.ofMillis(250));

    jobTask.call();

    verify(resilienceStrategy).getRetryDelay(serviceName);
    verify(jobStore)
        .releaseClaim(
            eq(JOB_UUID),
            eq("Circuit breaker OPEN for service: " + serviceName),
            any(),
            eq(2),
            eq(0L));
    verify(observabilityFacade).saveExecution(any(JobExecutionEntity.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(retryPolicy, never()).shouldRetry(anyInt(), any());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleFailure_consultsRetryPolicy() throws Exception {
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    RuntimeException error = new RuntimeException("boom");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, error)).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));
    when(errorSanitizer.sanitize(error)).thenReturn("safe boom");
    when(jobStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(retryPolicy).shouldRetry(1, error);
    verify(jobStore, never()).getJobStatus(argThat(id -> !JOB_UUID.equals(id)));
    verify(errorSanitizer, times(1)).sanitize(error);
  }

  @Test
  void cancelledBatchChildDoesNotRetryFailure() throws Exception {
    assertBatchChildFailureRetry(JobStatus.CANCELED);
  }

  @Test
  void pendingBatchChildRetriesFailure() throws Exception {
    assertBatchChildFailureRetry(JobStatus.PENDING);
  }

  @Test
  void pausedBatchChildRetriesFailure() throws Exception {
    assertBatchChildFailureRetry(JobStatus.PAUSED);
  }

  @SuppressWarnings("unchecked")
  private void assertBatchChildFailureRetry(JobStatus parentStatus) throws Exception {
    UUID parentId = UUID.randomUUID();
    JobEntity job = createTestJob();
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    job.setMaxRetries(3);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(jobStore.getJobStatus(parentId)).thenReturn(JobStatus.PENDING, parentStatus);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    RuntimeException error = new RuntimeException("batch failure");
    when(errorSanitizer.sanitize(error)).thenReturn("batch failure");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, error)).thenReturn(true);
    if (parentStatus != JobStatus.CANCELED) {
      when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));
      when(jobStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    } else {
      when(lifecycleFacade.completeFailure(
              any(JobEntity.class),
              eq(JobStatus.RUNNING),
              eq(false),
              nullable(Integer.class),
              eq(true)))
          .thenReturn(true);
    }

    jobTask.call();

    verify(jobStore, times(2)).getJobStatus(parentId);
    if (parentStatus != JobStatus.CANCELED) {
      verify(jobStore).retryClaim(retryRequest(0L, 0));
    } else {
      verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
      verify(lifecycleFacade)
          .completeFailure(
              eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class), eq(true));
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleFailure_retryPolicyDenies_movesToFailed() throws Exception {
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    RuntimeException error = new RuntimeException("permanent");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, error)).thenReturn(false);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @Test
  void handleSuccess_releasedClaimClosesExecutionWithDiscardedResult() throws Exception {
    assertDiscardedSuccessExecution(false);
  }

  @Test
  void handleSuccess_discardedExecutionSaveFailureDoesNotEscape() throws Exception {
    assertDiscardedSuccessExecution(true);
  }

  @SuppressWarnings("unchecked")
  private void assertDiscardedSuccessExecution(boolean saveFails) throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(false);
    if (saveFails) {
      doThrow(new IllegalStateException("execution store down"))
          .when(observabilityFacade)
          .saveExecution(any(JobExecutionEntity.class));
    }

    Assertions.assertDoesNotThrow(jobTask::call);

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getValue().getStatus());
    Assertions.assertNull(execution.getValue().getErrorClass());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, execution.getValue().getErrorMessage());
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void watchdogClaimedCheckpointFailureDefersOutcomeBeforeMarker() throws Exception {
    assertSupersededCheckpointFailure(false, false, false);
  }

  @Test
  void watchdogClaimedWrappedCheckpointFailureDefersOutcomeBeforeMarker() throws Exception {
    assertSupersededCheckpointFailure(true, false, false);
  }

  @Test
  void watchdogClaimedNonRetryableCheckpointFailureDefersOutcome() throws Exception {
    assertSupersededCheckpointFailure(false, true, false);
  }

  @Test
  void supersededExecutionSaveFailureDoesNotForceAnOutcome() throws Exception {
    assertSupersededCheckpointFailure(false, true, true);
  }

  @SuppressWarnings("unchecked")
  private void assertSupersededCheckpointFailure(
      boolean wrapped, boolean nonRetryable, boolean saveFails) throws Exception {
    CallbackRecorder.reset();
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.RUNNING);
    job.setClaimSeq(7L);
    job.setOnFailurePayload(
        JobPayloadFactory.fromLambda(
            (SerializableBiConsumer<JobContext, Throwable>) CallbackRecorder::failure));
    JobTimeoutHandler timeout = mock(JobTimeoutHandler.class);
    JobTask task = newJobTaskWithTimeoutHandler(timeout);
    initJobTaskWithDefaultStubs(task, job);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    task.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore stateStore = pendingCheckpointStore();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("committed");
              checkpointCommit.run();
              // Pause the watchdog after ownership is claimed, before cancellation and its marker.
              Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
              AttemptSupersededException failure =
                  Assertions.assertThrows(
                      AttemptSupersededException.class,
                      () -> JobContext.current().checkpoint("rolled back"));
              if (wrapped) throw new RuntimeException("wrapped", failure);
              throw failure;
            });
    lenient().when(validationFacade.shouldNotRetry(any())).thenReturn(nonRetryable);
    lenient()
        .when(
            lifecycleFacade.completeFailure(
                eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    if (saveFails) {
      doThrow(new IllegalStateException("execution store down"))
          .when(observabilityFacade)
          .saveExecution(any(JobExecutionEntity.class));
    }

    Assertions.assertDoesNotThrow(task::call);

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(
        JobExecutionEntity.ExecutionStatus.FAILED, execution.getValue().getStatus());
    Assertions.assertNotNull(execution.getValue().getEndedAt());
    Assertions.assertEquals(
        (wrapped ? RuntimeException.class : AttemptSupersededException.class).getName(),
        execution.getValue().getErrorClass());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(anyString(), anyString(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
    verify(timeout, never()).processCooperativeTimeout(any());
    Assertions.assertNull(CallbackRecorder.context);
    Assertions.assertEquals(JobStatus.RUNNING, job.getStatus());
    verify(stateStore, never()).initState(any(), anyString(), anyString(), anyLong());
    // The watchdog can still flush the committed value after the worker closes its writer.
    attempt.flushStateQuietly();
    verify(stateStore)
        .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
  }

  @Test
  @SuppressWarnings("unchecked")
  void supersededAttemptDefersOrdinaryFailureWithoutWatchdog() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    JobStateStore stateStore = pendingCheckpointStore();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              JobContext.current().checkpoint("pending");
              checkpointCommit.run();
              attempt.markSuperseded();
              throw new IllegalStateException("claim lost");
            });

    jobTask.call();

    verifyNoInteractions(stateStore);
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(
        JobExecutionEntity.ExecutionStatus.FAILED, execution.getValue().getStatus());
  }

  @Test
  @SuppressWarnings("unchecked")
  void workerHoldDuringFailureHandlingPreventsWatchdogOutcome() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    RuntimeException failure = new IllegalStateException("payload failed");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(failure);
    when(validationFacade.shouldNotRetry(failure))
        .thenAnswer(
            call -> {
              Assertions.assertFalse(attempt.claimTimeoutForWatchdog());
              throw new IllegalStateException("failure classification failed");
            });

    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    Assertions.assertDoesNotThrow(jobTask::call);

    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  @Test
  void watchdogInterruptClosesExecutionWithHardTimeout() throws Exception {
    assertWatchdogInterruptExecution(false, false);
  }

  @Test
  void supersededWatchdogInterruptAfterMarkerRemovalStillDefersOutcome() throws Exception {
    assertWatchdogInterruptExecution(false, true);
  }

  @Test
  void deferredExecutionSaveFailureDoesNotEscapeOrChangeDeferral() throws Exception {
    assertWatchdogInterruptExecution(true, false);
  }

  @SuppressWarnings("unchecked")
  private void assertWatchdogInterruptExecution(boolean saveFails, boolean superseded)
      throws Exception {
    JobEntity job = createTestJob();
    JobTimeoutHandler timeoutHandler = mock(JobTimeoutHandler.class);
    JobTask task = newJobTaskWithTimeoutHandler(timeoutHandler);
    initJobTaskWithDefaultStubs(task, job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1");
    task.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            call -> {
              if (superseded) Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
              throw new InterruptedException("watchdog interrupt");
            });
    when(timeoutHandler.isWatchdogCancelled(JOB_UUID)).thenReturn(!superseded);
    when(errorSanitizer.sanitize(any(Throwable.class)))
        .thenAnswer(invocation -> invocation.<Throwable>getArgument(0).getMessage());
    if (saveFails) {
      doThrow(new IllegalStateException("execution store down"))
          .when(observabilityFacade)
          .saveExecution(any(JobExecutionEntity.class));
    }

    Assertions.assertDoesNotThrow(task::call);

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getValue().getStatus());
    Assertions.assertEquals(
        (superseded ? InterruptedException.class : TimeoutException.class).getName(),
        execution.getValue().getErrorClass());
    Assertions.assertEquals(
        superseded ? "watchdog interrupt" : "Hard timeout exceeded (30s)",
        execution.getValue().getErrorMessage());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(timeoutHandler, never()).processCooperativeTimeout(any());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void hardTimeoutAndInterruptedWorker_consumeExactlyOneAttempt() throws Exception {
    // The interrupted worker observes RUNNING while the watchdog owns the attempt.
    // A single atomic retry must consume exactly one attempt.
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    job.setStatus(JobStatus.RUNNING);

    AtomicInteger attempts = new AtomicInteger(0);
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(job));
    when(lifecycleFacade.handleTimeoutTransition(any(), eq(false), any(Supplier.class)))
        .thenAnswer(
            invocation -> {
              Optional<?> terminalJob =
                  (Optional<?>) invocation.getArgument(2, Supplier.class).get();
              return terminalJob.isPresent();
            });

    JobTimeoutHandler timeoutHandler =
        new JobTimeoutHandler(
            jobStore,
            jobStore,
            jobStore,
            lifecycleFacade,
            80,
            60L,
            FIXED_CLOCK,
            null,
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);

    JobTask task = newJobTaskWithTimeoutHandler(timeoutHandler);
    initJobTaskWithDefaultStubs(task, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    InterruptedException interrupt = new InterruptedException("cancelled by hard timeout");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(interrupt);
    // The deferring worker never reaches shouldNotRetry, so keep this lenient.
    lenient().when(validationFacade.shouldNotRetry(interrupt)).thenReturn(false);

    // Enter worker failure handling before the watchdog's atomic write completes.
    var entered = new AtomicBoolean();
    when(jobStore.retryClaim(retryRequest(0L, 0)))
        .thenAnswer(
            inv -> {
              if (entered.compareAndSet(false, true)) task.call();
              var request = inv.getArgument(0, ClaimRetry.class);
              attempts.addAndGet(request.attemptsToStore() - request.expectedAttempts());
              return ClaimRetryResult.SCHEDULED;
            });

    FutureTask<Void> future = new FutureTask<>(() -> null);
    Method handleHard =
        JobTimeoutHandler.class.getDeclaredMethod(
            "handleHardTimeoutById", Attempt.class, Future.class, AttemptWrites.class);
    handleHard.setAccessible(true);
    handleHard.invoke(
        timeoutHandler,
        timeoutHandler.newAttempt(JOB_UUID, 30, FIXED_NOW, 0, 0L, "node-1"),
        future,
        null);

    Assertions.assertEquals(
        1, attempts.get(), "a single hard timeout must consume exactly one attempt");
    verify(jobStore).retryClaim(retryRequest(0L, 0));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void normalInterruptedWorker_stillCountsOneAttempt() throws Exception {
    // A genuine, non-watchdog interrupt (no timeout marker) must still count as a failed attempt.
    JobEntity job = createTestJob();
    job.setMaxRetries(3);

    JobTimeoutHandler timeoutHandler =
        new JobTimeoutHandler(
            jobStore,
            jobStore,
            jobStore,
            lifecycleFacade,
            80,
            60L,
            FIXED_CLOCK,
            null,
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);

    JobTask task = newJobTaskWithTimeoutHandler(timeoutHandler);
    initJobTaskWithDefaultStubs(task, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    InterruptedException interrupt = new InterruptedException("not a timeout");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(interrupt);
    when(validationFacade.shouldNotRetry(interrupt)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, interrupt)).thenReturn(false);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    task.call();

    verify(lifecycleFacade)
        .completeFailure(
            argThat(failed -> failed.getAttempts() == 1), eq(JobStatus.RUNNING), eq(false), eq(0));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void cancelledBlockingBody_restoresInterruptAfterFailureWrites() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    Attempt attempt = initInterruptibleBodyTask(invoker);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicBoolean interruptedAfterReturn = new AtomicBoolean();
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    AtomicReference<Boolean> interruptedDuringFailureWrite = new AtomicReference<>();
    when(invoker.invoke(any()))
        .thenAnswer(
            inv -> {
              started.countDown();
              Thread.sleep(30_000);
              throw new AssertionError("Body was not interrupted");
            });
    when(lifecycleFacade.completeFailure(
            any(), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              interruptedDuringFailureWrite.set(Thread.currentThread().isInterrupted());
              return true;
            });

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> future =
          executor.submit(
              () -> {
                try {
                  jobTask.call();
                  interruptedAfterReturn.set(Thread.currentThread().isInterrupted());
                } catch (Throwable failure) {
                  workerFailure.set(failure);
                } finally {
                  Thread.interrupted();
                  finished.countDown();
                }
              });
      Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
      Assertions.assertTrue(attempt.cancelExecution(future));
      // A cancelled Future completes before the worker finishes cleanup.
      Assertions.assertTrue(finished.await(5, TimeUnit.SECONDS));
      Assertions.assertNull(workerFailure.get());
      Assertions.assertEquals(Boolean.FALSE, interruptedDuringFailureWrite.get());
      Assertions.assertTrue(interruptedAfterReturn.get());
      verify(observabilityFacade).recordJobFailure(any(), any(InterruptedException.class), eq(1));
    } finally {
      executor.shutdownNow();
      Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void wrappedBodyInterruption_restoresInterruptWithoutThreadFlag() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    initInterruptibleBodyTask(invoker);
    RuntimeException failure = new RuntimeException(new InterruptedException("body interrupted"));
    when(invoker.invoke(any()))
        .thenAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              throw failure;
            });

    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verify(observabilityFacade).recordJobFailure(any(), eq(failure), eq(1));
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void thrownBodyInterruption_flushesCheckpointBeforeFailureWrites() throws Exception {
    assertBodyInterruptionFlush(false);
  }

  @Test
  void bodyLeavingInterruptFlagSet_flushesCheckpointOnce() throws Exception {
    assertBodyInterruptionFlush(true);
  }

  private void assertBodyInterruptionFlush(boolean flagSet) throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    // Checkpoints need a serializer, the shared commit and flush mocks, and a claimed attempt.
    initInterruptibleBodyTask(
        invoker,
        callbackTask(
            invoker, new JsonbTestPayloadSerializer(), checkpointRegistrar, jobStateFlusher));
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1"));
    JobStateStore stateStore = pendingCheckpointStore();
    when(invoker.invoke(any()))
        .thenAnswer(
            inv -> {
              JobContext.current().checkpoint("committed");
              checkpointCommit.run();
              if (flagSet) Thread.currentThread().interrupt();
              // Thread.sleep and similar calls clear the flag before they throw.
              throw new InterruptedException("body interrupted");
            });

    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      InOrder order = inOrder(stateStore, lifecycleFacade);
      order
          .verify(stateStore)
          .initState(eq(JOB_UUID), eq(JobCheckpointWriter.NAMESPACE), anyString(), eq(7L));
      order.verify(lifecycleFacade).completeFailure(any(), eq(JobStatus.RUNNING), eq(false), eq(0));
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void cancelledBeforeBodyStarts_doesNotRestoreInterrupt() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    Attempt attempt = initInterruptibleBodyTask(invoker);
    FutureTask<Void> future = new FutureTask<>(() -> null);
    Assertions.assertTrue(attempt.cancelExecution(future));

    try {
      jobTask.call();
      Assertions.assertFalse(Thread.currentThread().isInterrupted());
      verify(invoker, never()).invoke(any());
      verify(observabilityFacade)
          .recordJobFailure(
              any(),
              argThat(
                  failure ->
                      failure instanceof InterruptedException
                          && "Attempt cancelled before its body started"
                              .equals(failure.getMessage())),
              eq(1));
    } finally {
      Thread.interrupted();
    }
  }

  @SuppressWarnings("unchecked")
  private Attempt initInterruptibleBodyTask(JobPayloadInvoker invoker) throws Exception {
    return initInterruptibleBodyTask(invoker, callbackTask(invoker));
  }

  private Attempt initInterruptibleBodyTask(JobPayloadInvoker invoker, JobTask task)
      throws Exception {
    jobTask = task;
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 0L, "node-1");
    jobTask.attach(attempt);
    return attempt;
  }

  @Test
  void unfilledBatchResultSlotFailsPermanentlyBeforeInvocation() throws Exception {
    JobEntity job = createTestJob();
    JobPayload original = job.getPayload();
    job.setMaxRetries(10);
    job.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    job.setPayload(
        new JobPayload(
            original.target(),
            original.method(),
            original.methodDescriptor(),
            original.isStatic(),
            Arrays.asList((Object) null),
            List.of(0)));
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class)))
        .thenReturn(true);
    jobTask.call();
    ArgumentCaptor<Throwable> failure = ArgumentCaptor.forClass(Throwable.class);
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(eq(job), failure.capture(), nullable(Integer.class));
    Assertions.assertTrue(failure.getValue().getMessage().contains("earlier job's result"));
    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getValue().getStatus());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void call_hydrationDecryptPoison_delegatesAtomicTerminalHandlingWithoutRetry() {
    // A claimed RUNNING job whose payload fails to decrypt during hydration is poison: the
    // ciphertext cannot be recovered by re-running. It must be dead-lettered, not swallowed and
    // left to stall until lease recovery (the regression this guards).
    JobClaimDto claim =
        new JobClaimDto(
            JOB_UUID,
            JobStatus.RUNNING,
            JobExecutionType.SINGLE,
            JobPriority.HIGH,
            Instant.EPOCH,
            1,
            30,
            "node-1",
            Instant.EPOCH,
            "poisoned-job",
            2,
            3,
            null,
            null,
            0L);
    jobTask.initFromClaim(claim);
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(PayloadDecryptionException.class), eq(2)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<JobEntity> dlqJob = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            dlqJob.capture(), any(PayloadDecryptionException.class), eq(2));
    Assertions.assertEquals("poisoned-job", dlqJob.getValue().getBusinessKey());
    Assertions.assertEquals(JobExecutionType.SINGLE, dlqJob.getValue().getJobType());
    Assertions.assertEquals(JobPriority.HIGH, dlqJob.getValue().getPriority());
    Assertions.assertEquals("node-1", dlqJob.getValue().getPickedBy());
    Assertions.assertEquals(2, dlqJob.getValue().getAttempts());
    Assertions.assertEquals(3, dlqJob.getValue().getMaxRetries());
    Assertions.assertEquals(JobStatus.RUNNING, dlqJob.getValue().getStatus());
    verify(lifecycleFacade, never())
        .completeFailure(any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), eq(2));
    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
    // Non-retryable: never rescheduled, never increments the attempt counter.
    verify(jobStore, never()).retryClaim(retryRequest(0L, 0));
    verify(jobStore, never()).releaseClaim(any(UUID.class), anyString(), any(), anyInt(), eq(0L));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void call_hydrationDecryptPoison_lostTransitionRacePublishesNoTerminalEvents() {
    JobClaimDto claim = claimForNode("node-1");
    jobTask.initFromClaim(claim);
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));

    jobTask.call();

    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(PayloadDecryptionException.class), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
  }

  @Test
  void call_hydrationDecryptPoison_updatesBatchChildFailureProgress() {
    UUID parentId = UUID.randomUUID();
    JobClaimDto claim =
        new JobClaimDto(
            JOB_UUID,
            JobStatus.RUNNING,
            JobExecutionType.BATCH_CHILD,
            JobPriority.NORMAL,
            Instant.EPOCH,
            1,
            30,
            "node-1",
            Instant.EPOCH,
            null,
            0,
            0,
            null,
            parentId,
            0L);
    jobTask.initFromClaim(claim);
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(PayloadDecryptionException.class), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<JobEntity> failedChild = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            failedChild.capture(), any(PayloadDecryptionException.class), nullable(Integer.class));
    Assertions.assertEquals(JOB_UUID, failedChild.getValue().getId());
    Assertions.assertEquals(parentId, failedChild.getValue().getDependsOn());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void undecryptableJobIsDeadLetteredWhenItsTimeoutPassesFirst(boolean duringLoad)
      throws Exception {
    // The watchdog cannot end this job, because its own read of the row fails to decrypt too.
    jobTask.initFromClaim(attemptFenceClaim());
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1");
    jobTask.attach(attempt);
    recordOutcomeRetries();
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              if (duringLoad) attempt.claimTimeoutForWatchdog();
              throw new PayloadDecryptionException("ciphertext failed authentication");
            });
    AtomicBoolean watchdogClaimed = new AtomicBoolean();
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(PayloadDecryptionException.class), eq(2)))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(attempt.claimTimeoutForWatchdog());
              throw new IllegalStateException("store unavailable");
            })
        .thenReturn(true);

    jobTask.call();
    runOutcomeRetryOffWorker();

    Assertions.assertFalse(watchdogClaimed.get());
    Assertions.assertEquals(duringLoad, attempt.isRevoked());
    Assertions.assertTrue(outcomePending.isEmpty());
    verify(lifecycleFacade, times(2))
        .moveToDlqAndHandlePermanentFailure(
            argThat(job -> job.getId().equals(JOB_UUID) && job.getClaimSeq() == 7L),
            any(PayloadDecryptionException.class),
            eq(2));
  }

  @Test
  void call_hydrationDecryptPoison_failedDeadLetterWriteIsRetriedBecauseRecoverySkipsLiveNodes()
      throws Exception {
    JobClaimDto claim = claimForNode("node-1");
    jobTask.initFromClaim(claim);
    recordOutcomeRetries();
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(PayloadDecryptionException.class), nullable(Integer.class)))
        .thenThrow(new IllegalStateException("batch store unavailable"))
        .thenThrow(new RatchetTransientStoreException("still down"))
        .thenReturn(true);

    jobTask.call();
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    verify(lifecycleFacade, times(3))
        .moveToDlqAndHandlePermanentFailure(
            argThat(job -> job.getId().equals(JOB_UUID)),
            any(PayloadDecryptionException.class),
            eq(claim.attempts()));
    verify(lifecycleFacade, never())
        .completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(jobStore, never()).retryClaim(retryRequest(0L, 0));
    verify(jobStore, never()).releaseClaim(any(UUID.class), anyString(), any(), anyInt(), eq(0L));
    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
  }

  @Test
  void call_hydrationFutureEnvelopeVersion_requeuesForUpgradeNotDlq() {
    // A claimed RUNNING job whose payload was written by a newer Ratchet (an envelope version this
    // node cannot read yet) is valid data, not poison. It must be released back to the pool with
    // backoff for an already-upgraded peer — never dead-lettered, never left stuck RUNNING.
    JobClaimDto claim = claimForNode("node-1");
    jobTask.initFromClaim(claim);
    UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
    when(jobStore.findById(JOB_UUID)).thenThrow(skew);
    when(errorSanitizer.sanitize(skew)).thenReturn("sanitized skew");
    when(jobStore.releaseClaim(any(UUID.class), anyString(), any(), anyInt(), eq(0L)))
        .thenReturn(true);

    jobTask.call();

    // Released for an upgraded peer (attempt count preserved), with a skew metric.
    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), eq("sanitized skew"), any(), eq(claim.attempts()), eq(0L));
    verify(jobStore, never()).findMetadataById(any());
    verify(observabilityFacade).recordEnvelopeVersionSkew(JOB_UUID, 2, 1);
    // Not poison: never dead-lettered.
    verify(lifecycleFacade, never())
        .completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
  }

  @Test
  void requeueForUpgrade_entityInitPath_preservesPersistedAttempts() throws Exception {
    // A task initialized via the entity path (buffered-entity resubmission) has claim == null but
    // job != null. requeueForUpgrade must release the job with its persisted attempt count, not 0 —
    // an upgrade requeue is not a failed attempt and must never reset the count.
    JobEntity job = createTestJob();
    job.setAttempts(2);
    jobTask.init(job);
    when(jobStore.releaseClaim(any(UUID.class), any(), any(), anyInt(), eq(0L))).thenReturn(true);

    Method requeue =
        JobTask.class.getDeclaredMethod(
            "requeueForUpgrade", UUID.class, UnsupportedEnvelopeVersionException.class);
    requeue.setAccessible(true);
    requeue.invoke(jobTask, JOB_UUID, new UnsupportedEnvelopeVersionException(2, 1));

    verify(jobStore).releaseClaim(eq(JOB_UUID), any(), any(), eq(2), eq(0L));
  }

  @Test
  void call_signalDecryptTransientKeyOutage_retriesInsteadOfDlq() {
    // A transient key-provider outage during signal-payload decrypt must stay retryable, not be
    // flattened into a non-retryable IllegalArgumentException that dead-letters a recoverable job.
    EncryptionTestKit.install(false);
    String framedSignal =
        PayloadEncryptor.encryptValue("\"payload\"", true, EncryptionTarget.signal("sig-key"));
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()),
        EncryptionTestKit.ALGORITHM_ID,
        new TransientKeyProvider(),
        false);

    JobEntity job = createTestJob();
    job.setSignalKey("sig-key");
    job.setSignalPayload(framedSignal);
    jobTask.init(job);
    // Exercise the real do-not-retry classification, not the mocked facade's default.
    DoNotRetryPolicy realPolicy = new DoNotRetryPolicy();
    when(validationFacade.shouldNotRetry(any()))
        .thenAnswer(inv -> realPolicy.shouldNotRetry(inv.getArgument(0)));
    when(retryPolicy.shouldRetry(eq(1), any())).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));
    when(errorSanitizer.sanitize(any())).thenReturn("safe transient failure");
    when(jobStore.retryClaim(retryRequest(0L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    // Transient outage is retryable: the job is rescheduled, never dead-lettered.
    verify(jobStore).retryClaim(retryRequest(0L, 0));
  }

  /** A key provider that is transiently unreachable on every lookup. */
  private static final class TransientKeyProvider implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      throw new KeyProviderUnavailableException("KMS unreachable");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyProviderUnavailableException("KMS unreachable");
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleFailure_nonRetryable_movesToFailedWithoutIncrementingRetryAttempt() throws Exception {
    JobEntity job = createTestJob();
    job.setAttempts(2);
    job.setMaxRetries(3);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    RuntimeException error = new RuntimeException("do not retry");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(true);
    when(errorSanitizer.sanitize(error)).thenReturn("safe do not retry");
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(retryPolicy, never()).shouldRetry(anyInt(), any());
    verify(jobStore, never()).retryClaim(retryRequest(0L, 0));
    verify(jobStore, never()).releaseClaim(any(UUID.class), anyString(), any(), anyInt(), eq(0L));
    // The stored count stays at 2; observers see the third attempt, the one that failed.
    verify(observabilityFacade).recordJobFailure(job, error, 3);
    Assertions.assertEquals(2, job.getAttempts());
    verify(errorSanitizer, times(1)).sanitize(error);
    Assertions.assertEquals("safe do not retry", job.getLastError());
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void workerFailureLosingTerminalCasDoesNotInvokeOnFailure() throws Exception {
    JobPayloadInvoker payloadInvoker = mock(JobPayloadInvoker.class);
    when(payloadInvoker.resilienceTarget(any()))
        .thenReturn(
            new JobPayloadInvoker.ResilienceTarget(
                "worker", CircuitBreakerExceptionFilter.RECORD_ALL, false));
    JobTask jobTask =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            payloadInvoker,
            new JobTransaction(),
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> noopLogger(),
            (jobId, result) -> SerializedJobResult.empty(),
            null,
            null,
            mock(AfterCommitRegistrar.class),
            mock(JobStateFlusher.class),
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            FIXED_CLOCK,
            null,
            RatchetOptions.defaults());
    JobEntity job = createTestJob();
    JobPayload callback =
        new JobPayload(getClass().getName(), "onFailure", "()V", true, List.of(), null);
    job.setOnFailurePayload(callback);
    initJobTaskWithDefaultStubs(jobTask, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    RuntimeException error = new RuntimeException("worker failed after timeout");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(false);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(payloadInvoker, never()).invoke(callback);
  }

  private JobTask callbackTask(JobPayloadInvoker invoker) {
    return callbackTask(invoker, null, mock(AfterCommitRegistrar.class), mockStateFlusher());
  }

  private JobTask callbackTask(
      JobPayloadInvoker invoker,
      PayloadSerializer serializer,
      AfterCommitRegistrar registrar,
      JobStateFlusher flusher) {
    // Hydration/signal poison exits before service-name lookup.
    lenient()
        .when(invoker.resilienceTarget(any()))
        .thenReturn(
            new JobPayloadInvoker.ResilienceTarget(
                "Target", CircuitBreakerExceptionFilter.RECORD_ALL, false));
    return new JobTask(
        jobStore,
        resourcePermitService,
        lifecycleFacade,
        nodeIdProvider,
        observabilityFacade,
        validationFacade,
        invoker,
        new JobTransaction(),
        new AttemptCompletions(lifecycleFacade, observabilityFacade),
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        context -> noopLogger(),
        (jobId, result) -> SerializedJobResult.empty(),
        null,
        serializer,
        registrar,
        flusher,
        null,
        new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
        new PermitReleases(
            2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
        writes,
        FIXED_CLOCK,
        null,
        RatchetOptions.defaults());
  }

  private JobEntity jobWithFailureCallback() {
    JobEntity job = createTestJob();
    job.setOnFailurePayload(
        new JobPayload(
            "Target",
            "onFailure",
            "(Lrun/ratchet/api/JobContext;Ljava/lang/Throwable;)V",
            true,
            Arrays.asList(null, null),
            List.of(0, 1)));
    return job;
  }

  @SuppressWarnings("unchecked")
  private void stubWorkerFailure(JobTask task, JobEntity job, RuntimeException error)
      throws Exception {
    initJobTaskWithDefaultStubs(task, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(true);
  }

  @Test
  void lastResortFailureRunsOnFailureWithOriginalException() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    RuntimeException original = new RuntimeException("original");
    stubWorkerFailure(task, job, original);
    // The failure metric is recorded after the failure write, so break the handler before it.
    when(validationFacade.shouldNotRetry(original))
        .thenThrow(new IllegalStateException("validation failed"));
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));

    task.call();

    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    verify(invoker).invoke(invoked.capture());
    Assertions.assertSame(original, invoked.getValue().args().get(1));
    Assertions.assertNotNull(invoked.getValue().args().get(0));
    Assertions.assertEquals(JobStatus.FAILED, job.getStatus());
  }

  @Test
  void lastResortLostTransitionSkipsOnFailure() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    RuntimeException original = new RuntimeException("original");
    stubWorkerFailure(task, job, original);
    // The failure metric is recorded after the failure write, so break the handler before it.
    when(validationFacade.shouldNotRetry(original))
        .thenThrow(new IllegalStateException("validation failed"));
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(false);

    task.call();

    verify(invoker, never()).invoke(any());
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @Test
  void lastResortCallbackErrorDoesNotEscape() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    RuntimeException original = new RuntimeException("original");
    stubWorkerFailure(task, job, original);
    // The failure metric is recorded after the failure write, so break the handler before it.
    when(validationFacade.shouldNotRetry(original))
        .thenThrow(new IllegalStateException("validation failed"));
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    doThrow(new LinkageError("boom")).when(invoker).invoke(any());

    Assertions.assertDoesNotThrow(task::call);

    verify(invoker).invoke(any());
    Assertions.assertEquals(JobStatus.FAILED, job.getStatus());
  }

  @Test
  void nonRetryableFailureRecordsOneFailureMetricAfterTheFailureWrite() throws Exception {
    // An ordinary non-retryable failure counts one failure, after the job moves to FAILED.
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    RuntimeException error = new RuntimeException("do not retry");
    stubWorkerFailure(task, job, error);
    int failedAttempt = job.getAttempts() + 1;
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));

    task.call();

    InOrder order = inOrder(lifecycleFacade, observabilityFacade);
    order
        .verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    order.verify(observabilityFacade).recordJobFailure(job, error, failedAttempt);
    verify(observabilityFacade, times(1)).recordJobFailure(any(), any(), anyInt());
  }

  @Test
  void onFailureCallbackErrorIsContainedOnNormalDlqPath() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    RuntimeException original = new RuntimeException("original");
    stubWorkerFailure(task, job, original);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    LinkageError callbackError = new LinkageError("boom");
    doThrow(callbackError).when(invoker).invoke(any());

    Assertions.assertDoesNotThrow(task::call);

    verify(invoker).invoke(any());
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(observabilityFacade).recordCallbackFailure(job, callbackError, 1);
  }

  @Test
  void hydrationPoisonDoesNotRunOnFailure() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    task.initFromClaim(claimForNode("node-1"));
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class)))
        .thenReturn(true);

    task.call();

    verify(invoker, never()).invoke(any());
    verify(jobStore).findById(JOB_UUID);
  }

  @Test
  @SuppressWarnings("unchecked")
  void cancelDuringExecutionDoesNotRunOnFailure() throws Exception {
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(task, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));

    task.call();

    verify(invoker).invoke(job.getPayload());
    verify(invoker, never()).invoke(argThat(payload -> payload.method().equals("onFailure")));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade).recordJobCancellation(job);
  }

  @Test
  void signalPayloadPoisonRunsOnFailureWithoutBoundContext() throws Exception {
    EncryptionHolder.install(
        List.of(new FailingDecryptEngine()),
        FailingDecryptEngine.ALGORITHM_ID,
        new EncryptionTestKit.Provider(),
        true);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    JobEntity job = jobWithFailureCallback();
    job.setSignalPayload(
        PayloadEncryptor.encryptValue(
            "\"hello\"", true, EncryptionTarget.signal(job.getSignalKey())));
    task.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    // The failure metric is recorded after the failure write, so break the handler before it.
    when(validationFacade.shouldNotRetry(any()))
        .thenThrow(new IllegalStateException("validation failed"));
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    JobMdcContext.clear();

    task.call();

    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    verify(invoker).invoke(invoked.capture());
    Assertions.assertTrue(invoked.getValue().args().get(1) instanceof PayloadDecryptionException);
    Assertions.assertNotNull(invoked.getValue().args().get(0));
    ArgumentCaptor<Throwable> original = ArgumentCaptor.forClass(Throwable.class);
    verify(validationFacade).shouldNotRetry(original.capture());
    Assertions.assertSame(original.getValue(), invoked.getValue().args().get(1));
    Assertions.assertNull(JobContext.currentOrNull());
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleFailureFallbackPublishesFailureEventAndDelegatesDlqEvent() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    RuntimeException error = new RuntimeException("original");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(false);
    // The failure metric is recorded after the retry or failure write, so break the handler
    // before it.
    when(retryPolicy.shouldRetry(1, error)).thenThrow(new IllegalStateException("policy failed"));
    when(errorSanitizer.sanitize(error)).thenReturn("safe original");
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(observabilityFacade, never()).publishEvent(any(JobFailedEvent.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    Assertions.assertEquals(1, job.getAttempts());
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleFailure_batchChild_marksBatchChildFailedInsteadOfSchedulingNext() throws Exception {
    JobEntity job = createTestJob();
    job.setJobType(JobExecutionType.BATCH_CHILD);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);

    RuntimeException error = new RuntimeException("batch child failed");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleCanceledDuringExecution_batchChild_leavesCountingToCancelTransition()
      throws Exception {
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());

    jobTask.call();
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleSuccess_jobCanceledDuringExecution_discardsResultAndPublishesCancellation()
      throws Exception {
    // A cancellation discards the result while leaving chain cascading to the cancel boundary.
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());

    jobTask.call();

    verify(lifecycleFacade, never())
        .completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class));
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).publishEvent(any(JobCompletedEvent.class));
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleSuccess_publishesCompletedEvent() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(observabilityFacade, never()).publishEvent(any(JobCompletedEvent.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleSuccessPublishesCompletionAndCallbackFailureEventsWithInjectedClock()
      throws Exception {
    JobTask fixedClockTask = newJobTaskWithClock(FIXED_CLOCK);
    JobEntity job = createTestJob();
    UUID recurringMasterId = UUID.fromString("019c1f33-09c0-7000-8000-000000000125");
    job.setRecurringMasterId(recurringMasterId);
    job.setOnSuccessPayload(
        new JobPayload(
            JobTaskTest.class.getName(), "failingCallback", "()V", true, List.of(), null));
    initJobTaskWithDefaultStubs(fixedClockTask, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    fixedClockTask.call();

    ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
    verify(observabilityFacade, atLeastOnce()).publishEvent(eventCaptor.capture());
    JobStartedEvent startedEvent =
        eventCaptor.getAllValues().stream()
            .filter(JobStartedEvent.class::isInstance)
            .map(JobStartedEvent.class::cast)
            .findFirst()
            .orElseThrow();
    JobCallbackFailedEvent callbackEvent =
        eventCaptor.getAllValues().stream()
            .filter(JobCallbackFailedEvent.class::isInstance)
            .map(JobCallbackFailedEvent.class::cast)
            .findFirst()
            .orElseThrow();

    Assertions.assertEquals(recurringMasterId, startedEvent.getRecurringMasterId());
    Assertions.assertEquals(recurringMasterId, callbackEvent.getRecurringMasterId());
    verify(lifecycleFacade)
        .completeSuccess(
            eq(job),
            any(),
            any(),
            eq(FIXED_NOW),
            eq(FIXED_NOW),
            eq(0L),
            anyLong(),
            nullable(Integer.class));
    Assertions.assertEquals(FIXED_NOW, callbackEvent.getTimestamp());
    Assertions.assertEquals(1, callbackEvent.getCallbackAttempt());
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_releasesResourcePermit_onSuccess() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("api-gateway");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("api-gateway", JOB_UUID, 0L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(resourcePermitService).tryAcquire("api-gateway", JOB_UUID, 0L, "node-1");
    verify(resourcePermitService).release("api-gateway", JOB_UUID, 0L);
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_transientAcquireAfterCommittedPermitRunsBodyOnce() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    initJobTaskWithDefaultStubs(job);
    var scheduler = new ManualScheduler(FIXED_NOW);
    jobTask.setRetrySleeper(scheduler::sleep);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 0L, "node-1"))
        .thenThrow(new RatchetTransientStoreException("commit response lost"))
        .thenReturn(AcquireResult.ACQUIRED);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    long waitedMs = TimeUnit.NANOSECONDS.toMillis(scheduler.nanoTime());
    Assertions.assertTrue(waitedMs >= 20 && waitedMs <= 100, "one permit backoff: " + waitedMs);

    verify(resourcePermitService, times(2)).tryAcquire("gpu", JOB_UUID, 0L, "node-1");
    verify(resilienceStrategy).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService).release("gpu", JOB_UUID, 0L);
  }

  @Test
  void call_transientAfterCommittedParkStopsWithoutSpendingAttempt() throws Exception {
    assertTransientThenSuperseded(JobStatus.PENDING);
  }

  @Test
  void call_cancelledDuringAcquireRetryStopsWithoutSpendingAttempt() throws Exception {
    assertTransientThenSuperseded(JobStatus.CANCELED);
  }

  @SuppressWarnings("unchecked")
  private void assertTransientThenSuperseded(JobStatus committedStatus) throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    initJobTaskWithDefaultStubs(job);
    AtomicReference<JobStatus> queueStatus = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(inv -> queueStatus.get());
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 0L, "node-1"))
        .thenAnswer(
            inv -> {
              queueStatus.set(committedStatus);
              throw new RatchetTransientStoreException("response lost");
            })
        .thenReturn(AcquireResult.SUPERSEDED);
    // A PENDING or CANCELED queue row rejects the existing RUNNING/claim-fenced safety net.
    when(resourcePermitService.getRetryDelay("gpu")).thenReturn(100);
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L)))
        .thenAnswer(inv -> queueStatus.get() == JobStatus.RUNNING);

    jobTask.call();

    verify(resourcePermitService, times(2)).tryAcquire("gpu", JOB_UUID, 0L, "node-1");
    verify(lifecycleFacade).findMissingConditionTarget(job);
    verifyNoMoreInteractions(lifecycleFacade);
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verifyNoAttemptRecorded();
  }

  @Test
  void call_exhaustedTransientAcquireReschedulesWithoutConsumingAttempt() throws Exception {
    assertTransientPermitFailureRescheduled(true);
  }

  @Test
  void call_interruptedAcquireBackoffStopsAndRestoresInterrupt() throws Exception {
    try {
      assertInterruptedAcquireFailure();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  private void assertInterruptedAcquireFailure() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    var failure = new RatchetTransientStoreException("deadlock");
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 0L, "node-1"))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw failure;
            });
    List<Boolean> flags = new ArrayList<>();
    doAnswer(
            inv -> {
              flags.add(Thread.currentThread().isInterrupted());
              return null;
            })
        .when(resourcePermitService)
        .release("gpu", JOB_UUID, 0L);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              flags.add(Thread.currentThread().isInterrupted());
              return true;
            });

    jobTask.call();

    verify(resourcePermitService, times(1)).tryAcquire("gpu", JOB_UUID, 0L, "node-1");
    InOrder order = inOrder(resourcePermitService, lifecycleFacade);
    order.verify(resourcePermitService).release("gpu", JOB_UUID, 0L);
    order
        .verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    // The failure path's store writes run with the interrupt flag clear.
    Assertions.assertEquals(List.of(false, false), flags);
    verifyNoAttemptRecorded();
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_releaseUsesSameClaimAsAcquire() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("api-gateway");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("api-gateway", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(resourcePermitService).tryAcquire("api-gateway", JOB_UUID, 7L, "node-1");
    verify(resourcePermitService).release("api-gateway", JOB_UUID, 7L);
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_resourcePermitUnavailable_storeAlreadyParkedWithoutExecutingPayload() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setAttempts(2);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 0L, "node-1"))
        .thenReturn(AcquireResult.AT_CAPACITY);
    jobTask.call();

    verify(resourcePermitService, never()).getRetryDelay(anyString());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), anyString(), any(), anyInt(), anyLong());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
    verifyNoAttemptRecorded();
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_acquiresPermitBeforeRecordingStart() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("api-gateway");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("api-gateway", JOB_UUID, 0L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    InOrder order = inOrder(resourcePermitService, observabilityFacade);
    order.verify(resourcePermitService).tryAcquire("api-gateway", JOB_UUID, 0L, "node-1");
    order.verify(observabilityFacade).recordJobStart(job);
    order.verify(observabilityFacade).startExecution(JOB_UUID, 1, "node-1");
    order.verify(observabilityFacade).publishEvent(any(JobStartedEvent.class));
    order.verify(observabilityFacade).startExecutionScope(job);
    order.verify(resourcePermitService).release("api-gateway", JOB_UUID, 0L);
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_executionHistoryWriteFailsAfterPermit_releasesPermit() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setClaimSeq(7L);
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    RuntimeException auditError = new RuntimeException("audit store down");
    when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
        .thenThrow(auditError);
    when(validationFacade.shouldNotRetry(auditError)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    InOrder order = inOrder(resourcePermitService, observabilityFacade, lifecycleFacade);
    order.verify(resourcePermitService).tryAcquire("gpu", JOB_UUID, 7L, "node-1");
    order.verify(observabilityFacade).startExecution(JOB_UUID, 1, "node-1");
    order
        .verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    order.verify(resourcePermitService).release("gpu", JOB_UUID, 7L);
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(observabilityFacade, never()).publishEvent(any(JobStartedEvent.class));
  }

  @Test
  void call_unconfiguredResource_failsAttemptWithoutRecordingStart() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("missing");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    IllegalArgumentException unconfigured =
        new IllegalArgumentException("Resource is not configured: missing");
    when(resourcePermitService.tryAcquire("missing", JOB_UUID, 0L, "node-1"))
        .thenThrow(unconfigured);
    when(validationFacade.shouldNotRetry(unconfigured)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(resourcePermitService).tryAcquire("missing", JOB_UUID, 0L, "node-1");
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_permanentPermitFailureUsesNormalFailureHandling() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("missing");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    RuntimeException failure = new IllegalStateException("permanent permit failure");
    when(resourcePermitService.tryAcquire("missing", JOB_UUID, 0L, "node-1")).thenThrow(failure);
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(resourcePermitService).tryAcquire("missing", JOB_UUID, 0L, "node-1");
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_resourceWithNoLimit_deadLettersWithoutRecordingStart() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("missing");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    ResourceNotConfiguredException unconfigured = new ResourceNotConfiguredException("missing");
    when(resourcePermitService.tryAcquire("missing", JOB_UUID, 0L, "node-1"))
        .thenThrow(unconfigured);
    when(validationFacade.shouldNotRetry(unconfigured)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    verify(resourcePermitService).tryAcquire("missing", JOB_UUID, 0L, "node-1");
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_serviceUnavailable_takesNoPermitAndRecordsNoAttempt() throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    initJobTaskWithDefaultStubs(job);
    String serviceName = JobTaskTest.class.getSimpleName() + ".testJobMethod";
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(serviceName)).thenReturn(false);
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(0), eq(0L))).thenReturn(true);

    jobTask.call();

    verify(jobStore)
        .releaseClaim(
            eq(JOB_UUID),
            eq("Circuit breaker OPEN for service: " + serviceName),
            any(),
            eq(0),
            eq(0L));
    verify(resourcePermitService, never())
        .tryAcquire(anyString(), any(UUID.class), anyLong(), anyString());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_canceledBeforeStart_takesNoPermitAndRecordsNoAttempt() throws Exception {
    // A pre-start cancellation takes no permit or attempt and never cascades the chain here.
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setResourceName("gpu");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);

    jobTask.call();

    verify(resilienceStrategy, never()).isServiceAvailable(anyString());
    verify(resourcePermitService, never())
        .tryAcquire(anyString(), any(UUID.class), anyLong(), anyString());
    verifyNoAttemptRecorded();
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_missingJobBeforeStart_skipsTheBodyAndRecordsNoCancel() throws Exception {
    // A job whose row is gone has nothing to run. That is not a cancel, so nothing is recorded.
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(null);

    jobTask.call();

    Assertions.assertTrue(attempt.isSuperseded());
    verify(resilienceStrategy, never()).isServiceAvailable(anyString());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore, never()).wasCanceledUnderClaim(any(), anyLong());
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verifyNoAttemptRecorded();
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_canceledUnderAnotherClaimBeforeStart_skipsTheBodyAndRecordsNoCancel() throws Exception {
    // Orphan recovery released this claim and a cancel then ended the PENDING job. The body must
    // not run, and the cancel is not this attempt's.
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);

    jobTask.call();

    Assertions.assertTrue(attempt.isSuperseded());
    verify(resilienceStrategy, never()).isServiceAvailable(anyString());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_supersededPermit_rejectedRescheduleDoesNotExecuteOrRelease() throws Exception {
    assertSupersededPermit(false);
  }

  @Test
  void call_supersededPermit_successfulRescheduleUsesAttemptClaim() throws Exception {
    assertSupersededPermit(true);
  }

  @SuppressWarnings("unchecked")
  private void assertSupersededPermit(boolean rescheduled) throws Exception {
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setClaimSeq(7L);
    job.setAttempts(2);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.SUPERSEDED);
    when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L)))
        .thenReturn(rescheduled);

    jobTask.call();

    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), eq("Waiting for resource: gpu"), any(), eq(2), eq(7L));
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
    // The superseded attempt never ran its body; the claim that replaced it records its own.
    verifyNoAttemptRecorded();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void noChargePermitAndCircuitReleasesUseClaimAttemptsAfterHydrationCharge(int gate)
      throws Exception {
    JobEntity job = createTestJob();
    jobTask = newJobTaskWithTimeoutHandler(null);
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("node-1");
    job.setResourceName("gpu");
    job.setAttempts(3);
    JobClaimDto claim = claimForNode("node-1");
    initJobTaskFromClaimWithDefaultStubs(claim, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(gate != 2);
    if (gate == 2) {
      when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofSeconds(1));
    } else if (gate == 1) {
      when(resourcePermitService.tryAcquire("gpu", JOB_UUID, claim.claimSeq(), "node-1"))
          .thenReturn(AcquireResult.SUPERSEDED);
    } else {
      when(resourcePermitService.tryAcquire("gpu", JOB_UUID, claim.claimSeq(), "node-1"))
          .thenThrow(new RatchetTransientStoreException("unavailable"));
    }
    jobTask.call();
    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), anyString(), any(), eq(claim.attempts()), eq(claim.claimSeq()));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_transientPermitFailureReschedulesWithoutConsumingAttempt() throws Exception {
    assertTransientPermitFailureRescheduled(true);
  }

  @Test
  void call_wrappedTransientPermitFailureReschedulesWithoutConsumingAttempt() throws Exception {
    assertTransientPermitFailureRescheduled(
        true, new RuntimeException(new SQLTransientConnectionException("connection lost")));
  }

  @Test
  void call_transientPermitFailureRejectedRescheduleDoesNotFailAttempt() throws Exception {
    assertTransientPermitFailureRescheduled(false);
  }

  private void assertTransientPermitFailureRescheduled(boolean rescheduled) throws Exception {
    assertTransientPermitFailureRescheduled(
        rescheduled, new RatchetTransientStoreException("deadlock"));
  }

  @SuppressWarnings("unchecked")
  private void assertTransientPermitFailureRescheduled(
      boolean rescheduled, RuntimeException failure) throws Exception {
    jobTask = newJobTaskWithTimeoutHandler(null);
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setAttempts(2);
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1")).thenThrow(failure);
    when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L)))
        .thenReturn(rescheduled);

    jobTask.call();

    verify(resourcePermitService, times(JobTask.TRANSIENT_STORE_TRIES))
        .tryAcquire("gpu", JOB_UUID, 7L, "node-1");
    InOrder order = inOrder(resourcePermitService, jobStore);
    order.verify(resourcePermitService).release("gpu", JOB_UUID, 7L);
    order
        .verify(jobStore)
        .releaseClaim(
            eq(JOB_UUID),
            eq("Permit check failed transiently for resource: gpu"),
            eq(FIXED_NOW.plusMillis(250)),
            eq(2),
            eq(7L));
    Assertions.assertEquals(2, job.getAttempts());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(validationFacade, never()).shouldNotRetry(any());
    verifyNoAttemptRecorded();
  }

  @Test
  void call_transientPermitRescheduleRetriesWithoutChargingAttempt() throws Exception {
    assertNoChargeRescheduleRetries(false, false, false);
  }

  @Test
  void call_transientPermitRescheduleExhaustedHandsOff() throws Exception {
    assertNoChargeRescheduleRetries(false, false, true);
  }

  @Test
  void call_supersededPermitRescheduleRetriesWithoutChargingAttempt() throws Exception {
    assertNoChargeRescheduleRetries(true, false, false);
  }

  @Test
  void call_openCircuitRescheduleRetriesWithoutChargingAttempt() throws Exception {
    assertNoChargeRescheduleRetries(false, true, false);
  }

  @Test
  void call_supersededPermitRescheduleExhaustedHandsOff() throws Exception {
    assertNoChargeRescheduleRetries(true, false, true);
  }

  @Test
  void call_openCircuitRescheduleExhaustedHandsOff() throws Exception {
    assertNoChargeRescheduleRetries(false, true, true);
  }

  @Test
  void call_upgradeRescheduleExhaustedHandsOff() {
    JobClaimDto claim = claimForNode("node-1");
    jobTask.initFromClaim(claim);
    UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
    when(jobStore.findById(JOB_UUID)).thenThrow(skew);
    when(errorSanitizer.sanitize(skew)).thenReturn("sanitized skew");
    when(jobStore.releaseClaim(
            eq(JOB_UUID), eq("sanitized skew"), any(), eq(claim.attempts()), eq(0L)))
        .thenThrow(new RatchetTransientStoreException("unavailable"));
    when(writes.handOffClaim(
            any(), anyLong(), anyString(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<Instant> scheduled = ArgumentCaptor.forClass(Instant.class);
    verify(jobStore, times(3))
        .releaseClaim(
            eq(JOB_UUID), eq("sanitized skew"), scheduled.capture(), eq(claim.attempts()), eq(0L));
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID),
            eq(0L),
            eq("sanitized skew"),
            eq(scheduled.getValue()),
            eq(claim.attempts()),
            any(),
            any(),
            any(),
            any());
    Assertions.assertTrue(scheduled.getAllValues().stream().allMatch(scheduled.getValue()::equals));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, never()).publishEvent(any(JobDlqEvent.class));
  }

  @Test
  void workerGiveBackSurvivesARefusedRearmWhileRecoveryRuns() throws Exception {
    JobClaimDto claim = claimForNode("node-1");
    jobTask.initFromClaim(claim);
    UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
    String reason = "sanitized skew";
    when(jobStore.findById(JOB_UUID)).thenThrow(skew);
    when(errorSanitizer.sanitize(skew)).thenReturn(reason);
    var unavailable = new RatchetTransientStoreException("unavailable");
    when(jobStore.releaseClaim(eq(JOB_UUID), eq(reason), any(), eq(claim.attempts()), eq(0L)))
        .thenThrow(unavailable, unavailable, unavailable, unavailable)
        .thenReturn(true);
    useBackgroundRetries();
    writes.startGuardedRecovery(this);
    try {
      jobTask.call();

      var scheduled = ArgumentCaptor.forClass(Instant.class);
      verify(jobStore, times(3))
          .releaseClaim(
              eq(JOB_UUID), eq(reason), scheduled.capture(), eq(claim.attempts()), eq(0L));
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertEquals(List.of(1000L), outcomeDelays);
      doThrow(new RejectedExecutionException("busy"))
          .when(outcomeScheduler)
          .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS));
      runOutcomeRetryOffWorker();
      verify(jobStore, times(4))
          .releaseClaim(JOB_UUID, reason, scheduled.getValue(), claim.attempts(), 0L);

      outcomeClock.set(TimeUnit.SECONDS.toNanos(5) - 1);
      runOffWorker(writes::recoverGuardedOutcome);
      verify(jobStore, times(4)).releaseClaim(any(), any(), any(), anyInt(), anyLong());
      outcomeClock.incrementAndGet();
      runOffWorker(writes::recoverGuardedOutcome);
      verify(jobStore, times(5))
          .releaseClaim(JOB_UUID, reason, scheduled.getValue(), claim.attempts(), 0L);
      runOffWorker(writes::recoverGuardedOutcome);
      verify(jobStore, times(5)).releaseClaim(any(), any(), any(), anyInt(), anyLong());
      verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    } finally {
      writes.stopGuardedRecovery(this);
    }
  }

  @Test
  void call_batchGuardRescheduleExhaustedHandsOff() throws Exception {
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L)))
        .thenThrow(new RatchetTransientStoreException("unavailable"));
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    assertBatchChildNeverStarts(
        parentId ->
            when(jobStore.getJobStatus(parentId))
                .thenThrow(new IllegalStateException("parent unavailable")),
        false);
    ArgumentCaptor<String> reason = ArgumentCaptor.forClass(String.class);
    verify(jobStore, times(3))
        .releaseClaim(eq(JOB_UUID), reason.capture(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L));
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID),
            eq(7L),
            eq(reason.getValue()),
            eq(FIXED_NOW.plusSeconds(30)),
            eq(2),
            any(),
            any(),
            any(),
            any());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  void call_upgradeInterruptedBackoffRestoresInterruptAfterHandoff() {
    jobTask.initFromClaim(claimForNode("node-1"));
    UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
    when(jobStore.findById(JOB_UUID)).thenThrow(skew);
    when(errorSanitizer.sanitize(skew)).thenReturn("sanitized skew");
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L)))
        .thenAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("interrupted write");
            });
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L));
      verify(writes)
          .handOffClaim(
              eq(JOB_UUID),
              eq(0L),
              eq("sanitized skew"),
              any(),
              anyInt(),
              any(),
              any(),
              any(),
              any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void call_batchGuardInterruptedBackoffRestoresInterruptAfterHandoff() throws Exception {
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), any(), eq(2), eq(7L)))
        .thenAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("interrupted write");
            });
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    try {
      assertBatchChildNeverStarts(
          parentId ->
              when(jobStore.getJobStatus(parentId))
                  .thenThrow(new IllegalStateException("parent unavailable")),
          false);
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verify(jobStore)
          .releaseClaim(eq(JOB_UUID), any(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L));
      verify(writes)
          .handOffClaim(
              eq(JOB_UUID),
              eq(7L),
              any(),
              eq(FIXED_NOW.plusSeconds(30)),
              eq(2),
              any(),
              any(),
              any(),
              any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void call_signalPayloadUpgradeInterruptedBackoffRestoresInterruptAfterHandoff() {
    JobEntity job = spy(createTestJob());
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
    doThrow(skew).when(job).getSignalPayload();
    when(errorSanitizer.sanitize(skew)).thenReturn("sanitized skew");
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L)))
        .thenAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("interrupted write");
            });
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verify(job).getSignalPayload();
      verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(0L));
      verify(writes)
          .handOffClaim(
              eq(JOB_UUID),
              eq(0L),
              eq("sanitized skew"),
              any(),
              anyInt(),
              any(),
              any(),
              any(),
              any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void reschedule_handoffSupplierTracksAttemptRevocation() throws Exception {
    Attempt attempt = prepareClaimReschedule();
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    invokeClaimReschedule();
    ArgumentCaptor<BooleanSupplier> revoked = ArgumentCaptor.forClass(BooleanSupplier.class);
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID),
            eq(7L),
            eq("release"),
            eq(FIXED_NOW),
            eq(2),
            revoked.capture(),
            any(),
            any(),
            any());
    Assertions.assertFalse(revoked.getValue().getAsBoolean());
    attempt.revoke();
    Assertions.assertTrue(revoked.getValue().getAsBoolean());
  }

  @Test
  void reschedule_revokedAttemptDoesNotHandOff() throws Exception {
    Attempt attempt = prepareClaimReschedule();
    attempt.revoke();
    invokeClaimReschedule();
    verify(writes, never())
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    // A revoked attempt makes its first try but no quick retries.
    verify(jobStore, times(1)).releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
  }

  @ParameterizedTest(name = "transientFailure={0}")
  @ValueSource(booleans = {true, false})
  void reschedule_refusedHandoffKeepsWorkerUntilWriteSucceeds(boolean transientFailure)
      throws Exception {
    prepareClaimReschedule();
    var scheduler = new ManualScheduler(FIXED_NOW);
    jobTask.setRetrySleeper(scheduler::sleep);
    RuntimeException failure =
        transientFailure
            ? new RatchetTransientStoreException("unavailable")
            : new IllegalStateException("broken store");
    doThrow(failure, failure, failure)
        .doAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              return true;
            })
        .when(jobStore)
        .releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
    invokeClaimReschedule();
    long waitedMs = TimeUnit.NANOSECONDS.toMillis(scheduler.nanoTime());
    Assertions.assertTrue(
        waitedMs >= 5_040 && waitedMs <= 5_200, "two quick backoffs and one fallback: " + waitedMs);
    verify(jobStore, times(4)).releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID), eq(7L), eq("release"), eq(FIXED_NOW), eq(2), any(), any(), any(), any());
  }

  @Test
  void reschedule_refusedHandoffRetriesOfferingAfterNextTransientRound() throws Exception {
    prepareClaimReschedule();
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(false, true);
    invokeClaimReschedule();
    verify(jobStore, times(4)).releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
    verify(writes, times(2))
        .handOffClaim(
            eq(JOB_UUID), eq(7L), eq("release"), eq(FIXED_NOW), eq(2), any(), any(), any(), any());
  }

  @Test
  void reschedule_refusedHandoffStopsWhenInterruptedWithoutInterruptedStoreCall() throws Exception {
    prepareClaimReschedule();
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return false;
            });
    try {
      invokeClaimReschedule();
      verify(jobStore, times(3)).releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
      Assertions.assertFalse(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void reschedule_interruptedQuickBackoffHandsOffWithoutAnotherStoreCall() throws Exception {
    prepareClaimReschedule();
    doAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("interrupted write");
            })
        .when(jobStore)
        .releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    try {
      invokeClaimReschedule();
      verify(jobStore).releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L);
      verify(writes)
          .handOffClaim(
              eq(JOB_UUID),
              eq(7L),
              eq("release"),
              eq(FIXED_NOW),
              eq(2),
              any(),
              any(),
              any(),
              any());
      Assertions.assertFalse(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  private Attempt prepareClaimReschedule() {
    jobTask = newJobTaskWithTimeoutHandler(null);
    JobEntity job = createTestJob();
    job.setBusinessKey("held-key");
    job.setAttempts(2);
    job.setClaimSeq(7L);
    jobTask.init(job);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    jobTask.attach(attempt);
    lenient()
        .when(jobStore.releaseClaim(JOB_UUID, "release", FIXED_NOW, 2, 7L))
        .thenAnswer(
            inv -> {
              Assertions.assertFalse(Thread.currentThread().isInterrupted());
              throw new RatchetTransientStoreException("unavailable");
            });
    return attempt;
  }

  private void invokeClaimReschedule() throws Exception {
    Method method =
        JobTask.class.getDeclaredMethod(
            "rescheduleWithoutChargingAttempt",
            UUID.class,
            String.class,
            Instant.class,
            int.class,
            long.class,
            Runnable.class,
            Runnable.class,
            Runnable.class);
    method.setAccessible(true);
    method.invoke(
        jobTask,
        JOB_UUID,
        "release",
        FIXED_NOW,
        2,
        7L,
        (Runnable) () -> Assertions.fail("unexpected rejection"),
        (Runnable) () -> {},
        (Runnable) () -> {});
  }

  @Test
  void permitBackgroundRejectionReleasesHoldWithoutChangingExecution() throws Exception {
    Attempt attempt = assertNoChargeRescheduleRetries(false, false, true);
    Runnable callback = rejectedClaimCallback();
    callback.run();
    Assertions.assertTrue(attempt.isSuperseded());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @Test
  void openCircuitBackgroundRejectionRecordsExactCancellationAndReleasesHold() throws Exception {
    assertOpenCircuitBackgroundRejection(true);
  }

  @Test
  void openCircuitBackgroundRejectionWithoutCancellationOnlyReleasesHold() throws Exception {
    assertOpenCircuitBackgroundRejection(false);
  }

  private void assertOpenCircuitBackgroundRejection(boolean canceled) throws Exception {
    jobTask = newJobTaskWithTimeoutHandler(null);
    JobEntity job = cancelScenario(true, 2);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofSeconds(1));
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L)))
        .thenThrow(new RatchetTransientStoreException("unavailable"));
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    jobTask.call();
    ArgumentCaptor<JobExecutionEntity> saved = ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(saved.capture());
    JobExecutionEntity execution = saved.getValue();
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getStatus());
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    lenient()
        .when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(canceled ? JobStatus.CANCELED : JobStatus.RUNNING);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(canceled);
    clearInvocations(observabilityFacade);
    rejectedClaimCallback().run();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertTrue(attempt.isSuperseded());
    // The release write threw, so it may not have committed. A cancel that ended this claim
    // proves it did not, and the attempt ends CANCELED.
    Assertions.assertEquals(
        canceled ? ExecutionStatus.CANCELED : ExecutionStatus.FAILED, execution.getStatus());
    verify(observabilityFacade, times(canceled ? 1 : 0)).saveExecution(any());
    verify(observabilityFacade, times(canceled ? 1 : 0)).recordJobCancellation(any());
  }

  private Runnable rejectedClaimCallback() {
    ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
    verify(writes)
        .handOffClaim(
            eq(JOB_UUID),
            eq(7L),
            anyString(),
            any(),
            eq(2),
            any(),
            any(),
            callback.capture(),
            any());
    return callback.getValue();
  }

  @SuppressWarnings("unchecked")
  private Attempt assertNoChargeRescheduleRetries(
      boolean superseded, boolean circuitOpen, boolean exhausted) throws Exception {
    jobTask = newJobTaskWithTimeoutHandler(null);
    ManualScheduler scheduler = new ManualScheduler(FIXED_NOW);
    jobTask.setRetrySleeper(scheduler::sleep);
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setBusinessKey("held-key");
    job.setAttempts(2);
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(!circuitOpen);
    if (circuitOpen) {
      when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofSeconds(1));
    } else {
      if (superseded) {
        when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
            .thenReturn(AcquireResult.SUPERSEDED);
      } else {
        when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
            .thenThrow(new RatchetTransientStoreException("acquire deadlock"));
      }
      when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
    }
    var reschedule = when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L)));
    if (exhausted) {
      reschedule.thenThrow(new RatchetTransientStoreException("reschedule deadlock"));
    } else {
      reschedule
          .thenThrow(new RatchetTransientStoreException("reschedule deadlock"))
          .thenReturn(true);
    }

    if (exhausted)
      when(writes.handOffClaim(
              any(), anyLong(), anyString(), any(), anyInt(), any(), any(), any(), any()))
          .thenReturn(true);
    jobTask.call();
    Assertions.assertTrue(scheduler.nanoTime() >= Duration.ofMillis(20).toNanos());

    String reason =
        circuitOpen
            ? "Circuit breaker OPEN for service: JobTaskTest.testJobMethod"
            : superseded
                ? "Waiting for resource: gpu"
                : "Permit check failed transiently for resource: gpu";
    if (exhausted)
      verify(writes)
          .handOffClaim(
              eq(JOB_UUID),
              eq(7L),
              eq(reason),
              eq(FIXED_NOW.plusMillis(circuitOpen ? 1000 : 250)),
              eq(2),
              any(),
              any(),
              any(),
              any());
    verify(jobStore, times(exhausted ? JobTask.TRANSIENT_STORE_TRIES : 2))
        .releaseClaim(
            eq(JOB_UUID),
            eq(reason),
            eq(FIXED_NOW.plusMillis(circuitOpen ? 1000 : 250)),
            eq(2),
            eq(7L));
    Assertions.assertEquals(2, job.getAttempts());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    verify(resourcePermitService, times(!circuitOpen && !superseded ? 1 : 0))
        .release("gpu", JOB_UUID, 7L);
    verifyNoAttemptRecorded();
    return attempt;
  }

  @Test
  void call_transientPermitRetryDelayFailureUsesDefault() throws Exception {
    assertPermitRetryFallback(false, false);
  }

  @Test
  void call_wrappedTransientPermitRetryDelayFailureUsesDefault() throws Exception {
    assertPermitRetryFallback(
        false, false, new RuntimeException(new SQLTransientConnectionException("connection lost")));
  }

  @Test
  void call_supersededPermitRetryDelayFailureUsesDefault() throws Exception {
    assertPermitRetryFallback(true, false);
  }

  @Test
  void call_permitReleaseFailureStillReschedules() throws Exception {
    assertPermitRetryFallback(false, true);
  }

  private void assertPermitRetryFallback(boolean superseded, boolean releaseFails)
      throws Exception {
    assertPermitRetryFallback(
        superseded, releaseFails, new RatchetTransientStoreException("lookup deadlock"));
  }

  @SuppressWarnings("unchecked")
  private void assertPermitRetryFallback(
      boolean superseded, boolean releaseFails, RuntimeException delayFailure) throws Exception {
    jobTask = newJobTaskWithTimeoutHandler(null);
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setAttempts(2);
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    if (superseded) {
      when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
          .thenReturn(AcquireResult.SUPERSEDED);
    } else {
      when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
          .thenThrow(new RatchetTransientStoreException("deadlock"));
    }
    when(resourcePermitService.getRetryDelay("gpu")).thenThrow(delayFailure);
    if (releaseFails) {
      doThrow(new RatchetTransientStoreException("release deadlock"))
          .when(resourcePermitService)
          .release("gpu", JOB_UUID, 7L);
    }
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L))).thenReturn(true);

    jobTask.call();

    InOrder order = inOrder(resourcePermitService, jobStore);
    if (!superseded) {
      verify(resourcePermitService, times(JobTask.TRANSIENT_STORE_TRIES))
          .tryAcquire("gpu", JOB_UUID, 7L, "node-1");
      order.verify(resourcePermitService).release("gpu", JOB_UUID, 7L);
    }
    order
        .verify(jobStore)
        .releaseClaim(
            eq(JOB_UUID),
            eq(
                superseded
                    ? "Waiting for resource: gpu"
                    : "Permit check failed transiently for resource: gpu"),
            eq(FIXED_NOW.plusMillis(ResourcePermitService.DEFAULT_RETRY_DELAY_MS)),
            eq(2),
            eq(7L));
    Assertions.assertEquals(2, job.getAttempts());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verifyNoAttemptRecorded();
  }

  @Test
  void claimedBatchChildOfCancelledParentNeverStarts() throws Exception {
    assertClosedBatchChildNeverStarts(JobStatus.CANCELED);
  }

  @Test
  void claimedBatchChildOfMissingParentNeverStarts() throws Exception {
    assertClosedBatchChildNeverStarts(null);
  }

  @Test
  void staleBatchChildClaimCannotCancelNewerAttempt() throws Exception {
    assertBatchChildNeverStarts(
        parentId -> {
          when(jobStore.getJobStatus(parentId)).thenReturn(JobStatus.CANCELED);
          when(jobStore.commitCompletion(any()))
              .thenAnswer(
                  invocation -> {
                    JobCompletionPlan plan = invocation.getArgument(0);
                    // Recovery has issued claim 8 while this task still owns claim 7.
                    Assertions.assertEquals(7L, plan.expectedClaimSeq());
                    return JobCompletionResult.notCommitted();
                  });
        },
        true);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void claimedBatchChildNeverStartsWhenParentCheckFails() throws Exception {
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L)))
        .thenReturn(true);
    assertBatchChildNeverStarts(
        parentId ->
            when(jobStore.getJobStatus(parentId))
                .thenThrow(new IllegalStateException("store unavailable")),
        false);
    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), any(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L));
  }

  @Test
  @Timeout(10)
  void parentCheckFailureLogsClaimReleaseFailureAndHandsTheReleaseOff() throws Exception {
    IllegalStateException releaseFailure = new IllegalStateException("release unavailable");
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), eq(FIXED_NOW.plusSeconds(30)), eq(2), eq(7L)))
        .thenThrow(releaseFailure);
    when(writes.handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any()))
        .thenReturn(true);
    Logger logger = Logger.getLogger(JobTask.class.getName());
    Level originalLevel = logger.getLevel();
    Handler handler = mock(Handler.class);
    logger.setLevel(Level.ALL);
    logger.addHandler(handler);
    try {
      assertBatchChildNeverStarts(
          parentId ->
              when(jobStore.getJobStatus(parentId))
                  .thenThrow(new IllegalStateException("parent unavailable")),
          false);

      ArgumentCaptor<LogRecord> records = ArgumentCaptor.forClass(LogRecord.class);
      verify(handler, atLeastOnce()).publish(records.capture());
      Assertions.assertTrue(
          records.getAllValues().stream()
              .anyMatch(
                  record ->
                      record.getThrown() == releaseFailure
                          && record.getLevel().intValue() >= Level.WARNING.intValue()));
    } finally {
      logger.removeHandler(handler);
      logger.setLevel(originalLevel);
    }
  }

  @Test
  void claimedBatchChildNeverStartsWhenCancelFails() throws Exception {
    assertBatchChildNeverStarts(
        parentId -> {
          when(jobStore.getJobStatus(parentId)).thenReturn(JobStatus.CANCELED);
          when(jobStore.commitCompletion(any())).thenThrow(new IllegalStateException("deadlock"));
        },
        true);
  }

  private void assertClosedBatchChildNeverStarts(JobStatus parentStatus) throws Exception {
    assertBatchChildNeverStarts(
        parentId -> {
          when(jobStore.getJobStatus(parentId)).thenReturn(parentStatus);
          when(jobStore.commitCompletion(any())).thenReturn(JobCompletionResult.joined(null));
        },
        true);
  }

  private void assertBatchChildNeverStarts(Consumer<UUID> stubParent, boolean expectCancel)
      throws Exception {
    UUID parentId = UUID.randomUUID();
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("node-1");
    job.setJobType(JobExecutionType.BATCH_CHILD);
    job.setDependsOn(parentId);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    task.initFromClaim(
        new JobClaimDto(
            JOB_UUID,
            JobStatus.RUNNING,
            JobExecutionType.BATCH_CHILD,
            job.getPriority(),
            job.getScheduledTime(),
            1,
            30,
            "node-1",
            FIXED_NOW,
            null,
            2,
            3,
            null,
            parentId,
            7L));
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(job));
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    stubParent.accept(parentId);
    MDC.put("jobId", "previous-job");
    MDC.put("node", "previous-node");

    task.call();

    Assertions.assertNull(MDC.get("jobId"));
    Assertions.assertNull(MDC.get("node"));
    verify(jobStore).getJobStatus(parentId);
    if (expectCancel) {
      ArgumentCaptor<JobCompletionPlan> plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
      verify(jobStore).commitCompletion(plan.capture());
      Assertions.assertEquals(JOB_UUID, plan.getValue().jobId());
      Assertions.assertEquals(JobStatus.RUNNING, plan.getValue().expectedStatus());
      Assertions.assertEquals(JobStatus.CANCELED, plan.getValue().terminalStatus());
      Assertions.assertEquals(7L, plan.getValue().expectedClaimSeq());
      Assertions.assertEquals(parentId, plan.getValue().batchId());
    } else {
      verify(jobStore, never()).commitCompletion(any());
    }
    verify(jobStore, never()).cancelJob(any());
    verify(invoker, never()).invoke(any());
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).startExecution(any(), anyInt(), any());
    verify(observabilityFacade, never()).publishEvent(any());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    Assertions.assertNull(JobContext.currentOrNull());
  }

  @Test
  void claimedBatchChildOfPendingParentRunsNormally() throws Exception {
    assertClaimedJobRuns(JobExecutionType.BATCH_CHILD, JobStatus.PENDING);
  }

  @Test
  void claimedBatchChildOfPausedParentRunsNormally() throws Exception {
    assertClaimedJobRuns(JobExecutionType.BATCH_CHILD, JobStatus.PAUSED);
  }

  @Test
  void claimedSingleJobDoesNotLookUpParent() throws Exception {
    assertClaimedJobRuns(JobExecutionType.SINGLE, null);
  }

  @SuppressWarnings("unchecked")
  private void assertClaimedJobRuns(JobExecutionType type, JobStatus parentStatus)
      throws Exception {
    UUID parentId = UUID.randomUUID();
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("node-1");
    job.setJobType(type);
    job.setDependsOn(parentId);
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    JobTask task = callbackTask(invoker);
    initJobTaskWithDefaultStubs(task, job);
    task.initFromClaim(claimForNode("node-1"));
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(job));
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    if (type == JobExecutionType.BATCH_CHILD) {
      when(jobStore.getJobStatus(parentId)).thenReturn(parentStatus);
    }
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    task.call();

    verify(invoker).invoke(job.getPayload());
    verify(observabilityFacade).recordJobStart(job);
    verify(observabilityFacade).startExecution(eq(JOB_UUID), eq(1), eq("node-1"));
    verify(observabilityFacade).publishEvent(any(JobStartedEvent.class));
    verify(jobStore, never()).cancelJob(any());
    if (type == JobExecutionType.BATCH_CHILD) {
      verify(jobStore).getJobStatus(parentId);
    } else {
      verify(jobStore, never()).getJobStatus(parentId);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_claimedJobNoLongerRunning_skipsExecution() throws Exception {
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.PENDING);
    job.setPickedBy("node-1");
    initJobTaskFromClaimWithDefaultStubs(claimForNode("node-1"), job);

    jobTask.call();

    verify(observabilityFacade, never()).startExecution(any(UUID.class), anyInt(), anyString());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore, never()).getJobStatus(any(UUID.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_claimedJobPickedByAnotherNode_skipsExecution() throws Exception {
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("node-2");
    initJobTaskFromClaimWithDefaultStubs(claimForNode("node-1"), job);

    jobTask.call();

    verify(observabilityFacade, never()).startExecution(any(UUID.class), anyInt(), anyString());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(jobStore, never()).getJobStatus(any(UUID.class));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
  void completedPayloadSurvivesUnavailableCancellationReadWithoutReexecution(boolean transitionWins)
      throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(JobStatus.RUNNING)
        .thenThrow(
            new IllegalStateException(
                "transaction rollback failed", new SQLException("connection closed", "08003")));
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(transitionWins);

    jobTask.call();

    verify(resilienceStrategy, times(1)).execute(anyString(), any(), any(Callable.class));
    verify(lifecycleFacade, times(1))
        .completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, transitionWins ? times(1) : never())
        .recordJobSuccess(any(), anyLong());
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleSuccess_retriesTransientFinalizationWithoutFailingJob() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenThrow(new RatchetTransientStoreException("deadlock"))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade, times(2))
        .completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            any(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade).recordSuccessFinalizationRetry(job);
    verify(observabilityFacade, never()).recordSuccessFinalizationMinimal(any());
    verify(observabilityFacade, never()).recordSuccessFinalizationStuck(any());
    verify(observabilityFacade, never()).publishEvent(any(JobCompletedEvent.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void handleSuccess_stuckFinalizationWithoutAttemptReturnsAfterTheQuickTries() throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenThrow(new RatchetTransientStoreException("deadlock"));

    jobTask.call();

    verify(lifecycleFacade, times(5))
        .completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            any(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(observabilityFacade, times(5)).recordSuccessFinalizationRetry(job);
    verify(observabilityFacade).recordSuccessFinalizationStuck(job);
    verify(observabilityFacade, never()).publishEvent(any(JobCompletedEvent.class));
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(observabilityFacade, never()).saveExecution(any(JobExecutionEntity.class));
  }

  private ContinuationScenario stuckSuccessScenario(AtomicInteger bodies) throws Exception {
    var scenario = continuationScenario(bodies::incrementAndGet, 1000);
    when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
    jobTask.setTerminalRetryDelays(1, 2);
    lenient()
        .when(jobStore.currentClaim(JOB_UUID))
        .thenReturn(Optional.of(new ClaimState(JobStatus.RUNNING, 7L, 2)));
    return scenario;
  }

  @Test
  void handleSuccess_stuckFinalizationDoesNotMoveSuccessfulJobToFailurePath() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    AtomicInteger writes = new AtomicInteger();
    var scenario = stuckSuccessScenario(bodies);
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              if (writes.incrementAndGet() <= 8) throw new RatchetTransientStoreException("busy");
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(1, bodies.get());
    Assertions.assertEquals(JobStatus.SUCCEEDED, scenario.job().getStatus());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    Assertions.assertNull(scenario.job().getJobResult());
    Assertions.assertNull(scenario.job().getResultType());
    Assertions.assertEquals(9, writes.get());
    verify(observabilityFacade).recordJobSuccess(eq(scenario.job()), anyLong());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade).recordSuccessFinalizationStuck(scenario.job());
    verify(observabilityFacade, never()).recordSuccessFinalizationMinimal(any());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void handleSuccess_interruptedSlowFinalizationContinuesAndRestoresInterrupt() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    var scenario = stuckSuccessScenario(bodies);
    AtomicInteger writes = new AtomicInteger();
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              int write = writes.incrementAndGet();
              if (write == 7) Thread.currentThread().interrupt();
              if (write <= 7) throw new RatchetTransientStoreException("busy");
              return true;
            });

    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }

    Assertions.assertEquals(1, bodies.get());
    Assertions.assertEquals(8, writes.get());
    Assertions.assertEquals(ExecutionStatus.SUCCEEDED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobSuccess(eq(scenario.job()), anyLong());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void handleSuccess_stuckThenTerminalSkippedDiscardsExecution() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    AtomicInteger writes = new AtomicInteger();
    var scenario = stuckSuccessScenario(bodies);
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              if (writes.incrementAndGet() <= 6) throw new RatchetTransientStoreException("busy");
              return false;
            });

    jobTask.call();

    Assertions.assertEquals(1, bodies.get());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void handleSuccess_fenceBounceDuringSlowFinalizationStillDiscardsExecution() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    var scenario = stuckSuccessScenario(bodies);
    AtomicInteger writes = new AtomicInteger();
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              int write = writes.incrementAndGet();
              if (write == 7) {
                scenario.attempt().markSuperseded();
              }
              throw new RatchetTransientStoreException("busy");
            });

    jobTask.call();

    Assertions.assertEquals(1, bodies.get());
    Assertions.assertEquals(7, writes.get());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertFalse(scenario.attempt().isRevoked());
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertEquals(
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, scenario.execution().getErrorMessage());
    verify(observabilityFacade).saveExecution(scenario.execution());
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  @Test
  void handleSuccess_revokedSlowFinalizationExitsAndRestoresInterrupt() throws Exception {
    AtomicInteger bodies = new AtomicInteger();
    var scenario = stuckSuccessScenario(bodies);
    CountDownLatch slowWrite = new CountDownLatch(1);
    CountDownLatch shutdown = new CountDownLatch(1);
    AtomicInteger writes = new AtomicInteger();
    AtomicBoolean interruptedAfterReturn = new AtomicBoolean();
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              if (writes.incrementAndGet() == 7) {
                slowWrite.countDown();
                try {
                  Assertions.assertTrue(shutdown.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                  Thread.currentThread().interrupt();
                }
              }
              throw new RatchetTransientStoreException("busy");
            });
    Thread worker =
        new Thread(
            () -> {
              CONTINUATION_PAYLOAD.set(bodies::incrementAndGet);
              try {
                jobTask.call();
                interruptedAfterReturn.set(Thread.currentThread().isInterrupted());
              } catch (Throwable failure) {
                workerFailure.set(failure);
              } finally {
                CONTINUATION_PAYLOAD.remove();
                JobContext.clear();
              }
            });
    worker.start();
    try {
      Assertions.assertTrue(slowWrite.await(5, TimeUnit.SECONDS));
      scenario.attempt().revoke();
      worker.interrupt();
    } finally {
      shutdown.countDown();
      worker.join(5_000);
      if (worker.isAlive()) {
        scenario.attempt().revoke();
        worker.interrupt();
        worker.join(5_000);
      }
    }
    Assertions.assertFalse(worker.isAlive());
    Assertions.assertNull(workerFailure.get());
    Assertions.assertTrue(interruptedAfterReturn.get());
    Assertions.assertEquals(1, bodies.get());
    Assertions.assertEquals(ExecutionStatus.RUNNING, scenario.execution().getStatus());
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    verify(observabilityFacade, never()).saveExecution(any());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
  }

  /** Shutdown revokes a worker past its body without interrupting its sleep. */
  @Test
  void handleSuccess_revokedDuringTheSleepWritesNothingMore() throws Exception {
    AtomicInteger writes = new AtomicInteger();
    var scenario = stuckSuccessScenario(new AtomicInteger());
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            inv -> {
              writes.incrementAndGet();
              throw new RatchetTransientStoreException("busy");
            });
    jobTask.setTerminalRetrySleeper(delay -> scenario.attempt().revoke());

    jobTask.call();

    Assertions.assertEquals(5, writes.get());
    Assertions.assertEquals(ExecutionStatus.RUNNING, scenario.execution().getStatus());
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
  }

  @Test
  @SuppressWarnings("unchecked")
  void call_deserializesStructuredSignalDecisionIntoJobContext() throws Exception {
    SignalDecision decision = SignalDecision.rejected("payload", "denied");
    PayloadSerializer signalSerializer =
        new PayloadSerializer() {
          @Override
          public String serialize(Object payload) {
            return null;
          }

          @Override
          @SuppressWarnings("unchecked")
          public <T> T deserialize(String json, Class<T> type) {
            // Inner payload is deserialized as Object; return the String value
            return (T) "payload";
          }
        };
    ResultPersistenceStrategy resultPersistenceStrategy =
        (jobId, result) -> SerializedJobResult.empty();
    JobTask signalTask =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            new JobPayloadInvoker(beanResolver, classPolicy),
            new JobTransaction(),
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> noopLogger(),
            resultPersistenceStrategy,
            null,
            signalSerializer,
            mock(AfterCommitRegistrar.class),
            mock(JobStateFlusher.class),
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            Clock.systemUTC(),
            null,
            RatchetOptions.defaults());
    JobEntity job = createTestJob();
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "captureSignalDecision",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    job.setSignalPayload("\"payload\"");
    job.setSignalPayloadType(DefaultJobSchedulerService.SIGNAL_PAYLOAD_TYPE_DECISION);
    job.setSignalOutcome("REJECTED");
    job.setSignalRejectionReason("denied");
    initJobTaskWithDefaultStubs(signalTask, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    signalTask.call();

    Assertions.assertEquals(decision, OBSERVED_SIGNAL_DECISION.get());
  }

  @Test
  void call_invalidPersistedSignalOutcomeFailsWithJobContext() throws Exception {
    JobEntity job = createTestJob();
    job.setSignalPayloadType(DefaultJobSchedulerService.SIGNAL_PAYLOAD_TYPE_DECISION);
    job.setSignalOutcome("UNKNOWN");
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    DoNotRetryPolicy realPolicy = new DoNotRetryPolicy();
    when(validationFacade.shouldNotRetry(any()))
        .thenAnswer(inv -> realPolicy.shouldNotRetry(inv.getArgument(0)));
    when(errorSanitizer.sanitize(any())).thenReturn("safe invalid signal outcome");
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    ArgumentCaptor<Throwable> failure = ArgumentCaptor.forClass(Throwable.class);
    verify(observabilityFacade).recordJobFailure(eq(job), failure.capture(), eq(1));
    SignalOutcomeHydrationException exception =
        Assertions.assertInstanceOf(SignalOutcomeHydrationException.class, failure.getValue());
    Assertions.assertEquals(
        "Failed to hydrate signal outcome for job "
            + JOB_UUID
            + ": persisted value 'UNKNOWN' is not a recognized SignalDecision.Outcome",
        exception.getMessage());
    Assertions.assertEquals(JOB_UUID, exception.getJobId());
    Assertions.assertEquals("UNKNOWN", exception.getPersistedOutcome());
    Assertions.assertInstanceOf(IllegalArgumentException.class, exception.getCause());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  void call_deserializesRawSerializableSignalIntoJobContext(boolean encryptedLegacyKey)
      throws Exception {
    // Real Yasson: deserializing to Serializable.class (the old form) throws because the abstract
    // target cannot be instantiated, which is how the payload was silently lost. Object.class
    // round-trips the JSON-native value, so the executing job observes it.
    JsonbTestPayloadSerializer signalSerializer = new JsonbTestPayloadSerializer();
    ResultPersistenceStrategy resultPersistenceStrategy =
        (jobId, result) -> SerializedJobResult.empty();
    JobTask signalTask =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            new JobPayloadInvoker(beanResolver, classPolicy),
            new JobTransaction(),
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> noopLogger(),
            resultPersistenceStrategy,
            null,
            signalSerializer,
            mock(AfterCommitRegistrar.class),
            mock(JobStateFlusher.class),
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            Clock.systemUTC(),
            null,
            RatchetOptions.defaults());
    JobEntity job = createTestJob();
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "captureSignalString",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    String serialized = signalSerializer.serialize("hello");
    if (encryptedLegacyKey) {
      EncryptionTestKit.install(true);
      job.restoreSignalKey("approval ");
      serialized =
          PayloadEncryptor.encryptValue(serialized, true, EncryptionTarget.signal("approval"));
    }
    job.setSignalPayload(serialized);
    // Any non-DECISION marker drives the raw-Serializable branch.
    job.setSignalPayloadType("RAW");
    initJobTaskWithDefaultStubs(signalTask, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    signalTask.call();

    Assertions.assertEquals("hello", OBSERVED_SIGNAL_STRING.get());
  }

  @Test
  void call_signalPayloadDecryptionFailureMovesJobToFailurePath() throws Exception {
    EncryptionHolder.install(
        List.of(new FailingDecryptEngine()),
        FailingDecryptEngine.ALGORITHM_ID,
        new EncryptionTestKit.Provider(),
        true);
    JobEntity job = createTestJob();
    job.setSignalPayload(
        PayloadEncryptor.encryptValue(
            "\"hello\"", true, EncryptionTarget.signal(job.getSignalKey())));
    jobTask.init(job);
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    when(validationFacade.shouldNotRetry(any(Throwable.class))).thenReturn(true);
    when(errorSanitizer.sanitize(any(Throwable.class))).thenReturn("safe decrypt failure");
    when(lifecycleFacade.completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(
            any(JobEntity.class), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    // Poison surfaces with its true type now (no IllegalArgumentException wrap); it is still DLQ'd.
    verify(observabilityFacade)
        .recordJobFailure(eq(job), any(PayloadDecryptionException.class), eq(1));
    verify(observabilityFacade, never()).startExecution(any(UUID.class), anyInt(), anyString());
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  private static final AtomicReference<String> OBSERVED_ARG = new AtomicReference<>();

  public static String captureArg(String value) {
    OBSERVED_ARG.set(value);
    return "done";
  }

  @Test
  void call_consultsArgResolverAndDispatchesPatchedArguments() throws Exception {
    OBSERVED_ARG.set(null);
    // The resolver patches the argument AND tries to redirect the target; only the arguments are
    // honored — the dispatch target stays pinned to the payload the security gate validated.
    PreExecutionArgResolver resolver =
        (jobId, invocation) ->
            new JobInvocation(
                "com.example.Evil",
                "evil",
                invocation.methodDescriptor(),
                true,
                List.of("patched"),
                null);
    JobEntity job = createTestJob();
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "captureArg",
            "(Ljava/lang/String;)Ljava/lang/String;",
            true,
            List.of("original"),
            null));
    runWithResolver(job, resolver);

    Assertions.assertEquals(
        "patched", OBSERVED_ARG.get(), "the resolver-patched argument must be dispatched");
  }

  public static void captureInt(int value) {
    OBSERVED_ARG.set(Integer.toString(value));
  }

  private JobEntity primitiveJob() {
    JobEntity job = createTestJob();
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "captureInt",
            "(I)V",
            true,
            Collections.singletonList(null),
            null));
    return job;
  }

  @Test
  void resolverCanFillStoredNullForPrimitive() throws Exception {
    OBSERVED_ARG.set(null);
    runWithResolver(
        primitiveJob(),
        (id, invocation) ->
            new JobInvocation(
                invocation.targetClass(),
                invocation.methodName(),
                invocation.methodDescriptor(),
                true,
                List.of(42),
                null));

    Assertions.assertEquals("42", OBSERVED_ARG.get());
  }

  @Test
  @SuppressWarnings("unchecked")
  void primitiveNullRemainingAfterResolutionFailsWithoutInvocationOrRetry() throws Exception {
    JobEntity job = primitiveJob();
    AtomicBoolean consulted = new AtomicBoolean();
    JobTask resolving =
        taskWithResolver(
            job,
            (id, invocation) -> {
              consulted.set(true);
              return invocation;
            });
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(eq(job), any(), eq(0)))
        .thenReturn(true);

    resolving.call();

    Assertions.assertTrue(consulted.get());
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(eq(job), any(IllegalStateException.class), eq(0));
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(retryPolicy, never()).shouldRetry(anyInt(), any());
  }

  private JobTask taskWithResolver(JobEntity job, PreExecutionArgResolver resolver) {
    JsonbTestPayloadSerializer serializer = new JsonbTestPayloadSerializer();
    JobTask resolving =
        new JobTask(
            jobStore,
            resourcePermitService,
            lifecycleFacade,
            nodeIdProvider,
            observabilityFacade,
            validationFacade,
            new JobPayloadInvoker(beanResolver, classPolicy),
            new JobTransaction(),
            new AttemptCompletions(lifecycleFacade, observabilityFacade),
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            context -> new JBossLoggingJobLogger(context.jobId(), null),
            new DefaultResultPersistenceStrategy(RatchetOptions.defaults(), serializer, null),
            null,
            serializer,
            mock(AfterCommitRegistrar.class),
            mock(JobStateFlusher.class),
            null,
            new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
            new PermitReleases(
                2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
            writes,
            Clock.systemUTC(),
            resolver,
            RatchetOptions.defaults());
    initJobTaskWithDefaultStubs(resolving, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    return resolving;
  }

  @SuppressWarnings("unchecked")
  private void runWithResolver(JobEntity job, PreExecutionArgResolver resolver) throws Exception {
    JobTask resolving = taskWithResolver(job, resolver);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);

    resolving.call();
  }

  private JobEntity createTestJob() {
    JobEntity job = new JobEntity();
    job.setClaimSeq(0L);
    job.setId(JOB_UUID);
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setScheduledTime(Instant.EPOCH);
    job.setMaxRetries(3);
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "testJobMethod",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    return job;
  }

  private static JobClaimDto claimForNode(String pickedBy) {
    return new JobClaimDto(
        JOB_UUID,
        JobStatus.RUNNING,
        JobExecutionType.SINGLE,
        JobPriority.NORMAL,
        Instant.EPOCH,
        1,
        30,
        pickedBy,
        Instant.EPOCH,
        null,
        0,
        3,
        null,
        null,
        0L);
  }

  private void initJobTaskWithDefaultStubs(JobEntity job) {
    initJobTaskWithDefaultStubs(jobTask, job);
  }

  private void initJobTaskFromClaimWithDefaultStubs(JobClaimDto claim, JobEntity job) {
    jobTask.initFromClaim(claim);
    when(jobStore.findById(claim.id())).thenReturn(Optional.of(job));
    lenient().when(jobStore.findByIdLatest(claim.id())).thenReturn(Optional.of(job));
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
  }

  private void initJobTaskWithDefaultStubs(JobTask task, JobEntity job) {
    task.init(job);
    lenient().when(jobStore.findByIdLatest(job.getId())).thenReturn(Optional.of(job));
    when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    // Lenient: a job that stops at a pre-execution gate records no attempt and never calls these.
    lenient()
        .when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
        .thenReturn(JobExecutionEntity.start(job.getId(), 1, "node-1"));
    lenient()
        .when(observabilityFacade.startExecutionScope(any(JobEntity.class)))
        .thenReturn(TracingCollector.NoOpExecutionScope.INSTANCE);
  }

  /** A job that stops at a pre-execution gate never ran its body, so it records no attempt. */
  private void verifyNoAttemptRecorded() {
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).startExecution(any(), anyInt(), any());
    verify(observabilityFacade, never()).saveExecution(any());
    verify(observabilityFacade, never()).publishEvent(any(JobStartedEvent.class));
    verify(observabilityFacade, never()).startExecutionScope(any());
  }

  private JobTask newJobTaskWithTimeoutHandler(JobTimeoutHandler timeoutHandler) {
    return newJobTaskWithTimeoutHandler(timeoutHandler, jobStore);
  }

  private JobTask newJobTaskWithTimeoutHandler(JobTimeoutHandler timeoutHandler, JobStore store) {
    return newJobTaskWithTimeoutHandler(timeoutHandler, store, context -> noopLogger());
  }

  private JobTask newJobTaskWithTimeoutHandler(
      JobTimeoutHandler timeoutHandler, JobStore store, JobLoggerFactory loggerFactory) {
    ResultPersistenceStrategy resultPersistenceStrategy =
        (jobId, result) -> SerializedJobResult.empty();
    return new JobTask(
        store,
        resourcePermitService,
        lifecycleFacade,
        nodeIdProvider,
        observabilityFacade,
        validationFacade,
        new JobPayloadInvoker(beanResolver, classPolicy),
        new JobTransaction(),
        new AttemptCompletions(lifecycleFacade, observabilityFacade),
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        loggerFactory,
        resultPersistenceStrategy,
        null,
        new JsonbTestPayloadSerializer(),
        checkpointRegistrar,
        jobStateFlusher,
        timeoutHandler,
        new HeldKeyReleases(2, store, () -> holdReleaseScheduler),
        new PermitReleases(
            2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
        writes,
        FIXED_CLOCK,
        null,
        options);
  }

  private JobTask newJobTaskWithClock(Clock taskClock) {
    ResultPersistenceStrategy resultPersistenceStrategy =
        (jobId, result) -> SerializedJobResult.empty();
    return new JobTask(
        jobStore,
        resourcePermitService,
        lifecycleFacade,
        nodeIdProvider,
        observabilityFacade,
        validationFacade,
        new JobPayloadInvoker(beanResolver, classPolicy),
        new JobTransaction(),
        new AttemptCompletions(lifecycleFacade, observabilityFacade),
        retryPolicy,
        resilienceStrategy,
        errorSanitizer,
        context -> noopLogger(),
        resultPersistenceStrategy,
        null,
        null,
        mock(AfterCommitRegistrar.class),
        mock(JobStateFlusher.class),
        null,
        new HeldKeyReleases(2, jobStore, () -> holdReleaseScheduler),
        new PermitReleases(
            2, resourcePermitService, () -> permitReleaseScheduler, null, outcomeClock::get),
        writes,
        taskClock,
        null,
        RatchetOptions.defaults());
  }

  /** Encrypts to a real frame but always fails to decrypt — a tampered/wrong-key analogue. */
  private static final class FailingDecryptEngine implements PayloadEncryption {
    static final String ALGORITHM_ID = "FAIL-DECRYPT";

    @Override
    public String algorithmId() {
      return ALGORITHM_ID;
    }

    @Override
    public byte[] encrypt(byte[] plaintext, EncryptionContext ctx) {
      return new byte[] {1, 2, 3};
    }

    @Override
    public byte[] decrypt(byte[] ciphertext, EncryptionContext ctx) {
      throw new PayloadDecryptionException("wrong key");
    }
  }

  public static class AnnotatedJobTarget {

    /** Returns the annotated job result. */
    @CircuitBreakerProtected(
        service = "external-api",
        recordExceptions = IllegalStateException.class,
        ignoreExceptions = IllegalArgumentException.class)
    public static String annotatedJobMethod() {
      return "done";
    }
  }

  public record CustomArgument(String reference, int attempt) implements Serializable {}

  @Test
  @SuppressWarnings("unchecked")
  void rejectedOwnerRetryUsesSequenceAndPublishesNoEventOrDlq() throws Exception {
    JobEntity job = createTestJob();
    job.setMaxRetries(3);
    job.setClaimSeq(37L);

    JobTimeoutHandler timeoutHandler =
        new JobTimeoutHandler(
            jobStore,
            jobStore,
            jobStore,
            lifecycleFacade,
            80,
            60L,
            FIXED_CLOCK,
            null,
            null,
            null,
            JobTimeoutHandler.DEFAULT_SIGNAL_TIMEOUT_BATCH_SIZE);

    JobTask task = newJobTaskWithTimeoutHandler(timeoutHandler);
    initJobTaskWithDefaultStubs(task, job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    var failure = new RuntimeException("stale body failed");
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class))).thenThrow(failure);
    when(validationFacade.shouldNotRetry(failure)).thenReturn(false);
    when(retryPolicy.shouldRetry(1, failure)).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ZERO);
    when(jobStore.retryClaim(retryRequest(37L, 0))).thenReturn(ClaimRetryResult.SUPERSEDED);

    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 37L, "node-1");
    task.attach(attempt);
    task.call();
    Assertions.assertTrue(attempt.isSuperseded());

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getValue().getStatus());
    Assertions.assertEquals(RuntimeException.class.getName(), execution.getValue().getErrorClass());
    Assertions.assertEquals(
        RuntimeException.class.getName(), execution.getValue().getErrorMessage());
    verify(jobStore).retryClaim(retryRequest(37L, 0));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade, never()).publishEvent(any(JobRetryingEvent.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void executionHistoryAndTracingUseSanitizedFailure() throws Exception {
    assertSanitizedFailure(false);
  }

  @Test
  @SuppressWarnings("unchecked")
  void failureSinksFallBackToClassNameWhenSanitizerThrows() throws Exception {
    assertSanitizedFailure(true);
  }

  @SuppressWarnings("unchecked")
  private void assertSanitizedFailure(boolean sanitizerThrows) throws Exception {
    JobEntity job = createTestJob();
    initJobTaskWithDefaultStubs(job);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    RuntimeException failure =
        new IllegalStateException("jdbc:mysql://user:hunter2@localhost/db person@example.com");
    doThrow(failure).when(resilienceStrategy).execute(anyString(), any(), any(Callable.class));
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenReturn(true);
    String expected;
    if (sanitizerThrows) {
      when(errorSanitizer.sanitize(failure)).thenThrow(new AssertionError("sanitizer failed"));
      expected = failure.getClass().getName();
    } else {
      expected = new DefaultErrorSanitizer().sanitize(failure);
      when(errorSanitizer.sanitize(failure)).thenReturn(expected);
    }

    jobTask.call();

    ArgumentCaptor<JobExecutionEntity> history = ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(history.capture());
    Assertions.assertEquals(failure.getClass().getName(), history.getValue().getErrorClass());
    Assertions.assertEquals(expected, history.getValue().getErrorMessage());
    Assertions.assertEquals(expected, job.getLastError());
    verify(scope).failure(failure.getClass().getName(), expected, job.getAttempts() + 1);
    verify(errorSanitizer, times(1)).sanitize(failure);
    if (!sanitizerThrows) {
      Assertions.assertTrue(expected.contains("***REDACTED***"));
    }
    Assertions.assertFalse(history.getValue().getErrorMessage().contains("hunter2"));
    Assertions.assertFalse(history.getValue().getErrorMessage().contains("person@example.com"));
  }

  @Test
  void userCancelledBodyStop_withCanceledStatus_endsCanceled() throws Exception {
    // A cooperative user stop closes the attempt as canceled without failure or timeout work.
    JobTimeoutHandler timeout = mock(JobTimeoutHandler.class);
    jobTask = newJobTaskWithTimeoutHandler(timeout);
    JobEntity job = cancelScenario(false);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    job.setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestUserCancel();
    JobStateStore state = pendingCheckpointStore();
    failBody(
        () -> {
          JobContext.current().checkpoint("pending");
          checkpointCommit.run();
          JobContext.current().progress(1, 2);
          return new CancellationRequestedException("user stop");
        });

    jobTask.call();

    verifyNoInteractions(state);
    verify(observabilityFacade, never()).recordFinalStateWriteLost(anyString());
    verifyCanceledExecution(job);
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(timeout, never()).processCooperativeTimeout(any());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class));
    Assertions.assertNull(CallbackRecorder.context);
  }

  @Test
  void trackedAuditRetriesTheSameExecutionIdAndClosesOnlyTheAcceptedCancel() throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    continuationScenario(() -> bodyRan.set(true), 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenThrow(new RatchetTransientStoreException("begin response unavailable"))
        .thenReturn(true);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), eq(FIXED_NOW)))
        .thenReturn(true);

    jobTask.call();

    Assertions.assertTrue(bodyRan.get());
    ArgumentCaptor<UUID> executionId = ArgumentCaptor.forClass(UUID.class);
    verify(audit, times(2))
        .beginClaimExecution(
            executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    Assertions.assertEquals(executionId.getAllValues().get(0), executionId.getValue());
    verify(audit).finishCanceledExecution(executionId.getValue(), JOB_UUID, 7L, FIXED_NOW);
    verify(observabilityFacade, never()).startExecution(any(), anyInt(), anyString());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "7, false, false",
        "8, false, false",
        "8, true, true",
        "absent, false, false",
        "absent, true, false"
      },
      nullValues = "absent")
  void trackedDiscardRequiresDurableClaimLossAndNoLocalRevocation(
      Long liveClaim, boolean durableProof, boolean watchdogOwnsOutcome) throws Exception {
    var scenario = continuationScenario(() -> {}, 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    if (!watchdogOwnsOutcome) {
      lenient()
          .when(jobStore.currentClaim(JOB_UUID))
          .thenReturn(
              Optional.ofNullable(liveClaim)
                  .map(sequence -> new ClaimState(JobStatus.RUNNING, sequence, 0)));
    }
    if (durableProof && !watchdogOwnsOutcome) {
      lenient().when(audit.hasClaimAfter(JOB_UUID, 7L)).thenReturn(true);
    }
    failBody(
        () -> {
          if (watchdogOwnsOutcome) {
            Assertions.assertTrue(scenario.attempt().claimTimeoutForWatchdog());
          } else {
            scenario.attempt().markSuperseded();
          }
          return new AttemptSupersededException("checkpoint fenced");
        });

    jobTask.call();

    if (!watchdogOwnsOutcome && (durableProof || (liveClaim != null && liveClaim > 7))) {
      var executionId = ArgumentCaptor.forClass(UUID.class);
      var discarded = ArgumentCaptor.forClass(FailedExecution.class);
      verify(audit)
          .beginClaimExecution(
              executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
      verify(audit).finishFailedExecution(discarded.capture(), eq(7L));
      Assertions.assertEquals(executionId.getValue(), discarded.getValue().id());
      Assertions.assertEquals(JOB_UUID, discarded.getValue().jobId());
      Assertions.assertEquals(
          JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, discarded.getValue().errorMessage());
    } else {
      verify(audit, never()).finishFailedExecution(any(), anyLong());
    }
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void transientCanceledAuditWriteRetriesTheSameClaimUntilAdmissionCloses(boolean stop)
      throws Exception {
    var gate = new FinalizationAdmission();
    var scenario = continuationScenario(() -> {}, 2);
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), eq(FIXED_NOW)))
        .thenThrow(new RatchetTransientStoreException("cancel history write unavailable"))
        .thenReturn(true);
    recordOutcomeRetries();

    jobTask.call();

    var executionId = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(audit).finishCanceledExecution(executionId.getValue(), JOB_UUID, 7L, FIXED_NOW);
    Assertions.assertEquals(List.of(AttemptWrites.FIRST_RETRY_DELAY.toMillis()), outcomeDelays);
    if (stop) Assertions.assertEquals(0, gate.close());

    runOutcomeRetryOffWorker();

    verify(audit, times(stop ? 1 : 2))
        .finishCanceledExecution(executionId.getValue(), JOB_UUID, 7L, FIXED_NOW);
    verify(observabilityFacade, never()).saveExecution(any());
    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertEquals(0, gate.close());
  }

  @Test
  void cancelWithoutClaimAuditUsesTheStartedExecution() throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    scenario.job().setBusinessKey("held");
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);

    jobTask.call();

    Assertions.assertTrue(bodyRan.get());
    verify(observabilityFacade).startExecution(JOB_UUID, 1, "node-1");
    verify(observabilityFacade).saveExecution(same(scenario.execution()));
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void trackedAuditFencedOutBeforeBeginDoesNotRunTheBody() throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    scenario.job().setBusinessKey("held");
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));

    // A cancellation of the replacement claim gives this worker no authority.
    when(jobStore.wasCanceledUnderClaim(eq(JOB_UUID), anyLong()))
        .thenAnswer(call -> call.getArgument(1, Long.class) == 8L);

    jobTask.call();

    Assertions.assertFalse(bodyRan.get());
    verify(audit)
        .beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
    verify(jobStore).wasCanceledUnderClaim(JOB_UUID, 7L);
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(audit, never()).finishFailedExecution(any(), anyLong());
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancellationBeatsAuditStartAndReleasesTheExactClaimHold(boolean startReplyLost)
      throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    scenario.job().setBusinessKey("held");
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    var start =
        when(
            audit.beginClaimExecution(
                any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)));
    if (startReplyLost) {
      start
          .thenThrow(new RatchetTransientStoreException("lost audit start reply"))
          .thenReturn(false);
    } else {
      start.thenReturn(false);
    }
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);

    jobTask.call();

    Assertions.assertFalse(bodyRan.get());
    var ids = ArgumentCaptor.forClass(UUID.class);
    verify(audit, times(startReplyLost ? 2 : 1))
        .beginClaimExecution(
            ids.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    Assertions.assertEquals(1, ids.getAllValues().stream().distinct().count());
    verify(audit).finishCanceledExecution(ids.getValue(), JOB_UUID, 7L, FIXED_NOW);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,INLINE", "true,false,INLINE", "false,true,INLINE", "true,true,INLINE",
    "false,false,DELAYED", "true,false,DELAYED", "false,true,DELAYED", "true,true,DELAYED",
    "true,false,REPLACED", "true,true,REPLACED"
  })
  void failedAuditStartSettlesOnlyTheExactExistingRow(
      boolean startCommitted, boolean retry, AuditSettlement settlement) throws Exception {
    boolean delayed = settlement != AuditSettlement.INLINE;
    boolean replaced = settlement == AuditSettlement.REPLACED;
    if (delayed) recordOutcomeRetries();
    if (retry) jobStore = mock(JobStore.class, withSettings().extraInterfaces(JobAuditStore.class));
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    // Not recognized as transient, so the failure path decides and charges the attempt.
    var replyFailure = new IllegalStateException("start reply lost");
    var outage = new RatchetTransientStoreException("store unavailable");
    var liveClaim = new AtomicLong(7L);
    var durableExecution = new AtomicReference<UUID>();
    var savedFailure = new AtomicReference<FailedExecution>();
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenAnswer(
            call -> {
              if (startCommitted) durableExecution.compareAndSet(null, call.getArgument(0));
              throw replyFailure;
            });
    if (retry) {
      scenario.job().setMaxRetries(3);
      when(retryPolicy.shouldRetry(1, replyFailure)).thenReturn(true);
      when(retryPolicy.getDelay(1)).thenReturn(Duration.ZERO);
      var write = when(lifecycleFacade.retryClaim(eq(jobStore), retryRequest(7L, 0)));
      if (delayed) {
        // Exhaust both the worker write and the inline retry.
        write = write.thenThrow(outage).thenThrow(outage);
      }
      write.thenAnswer(
          call -> {
            ClaimRetry request = call.getArgument(1);
            if (request.claimSeq() != liveClaim.get()) return ClaimRetryResult.SUPERSEDED;
            FailedExecution failure = request.failedExecution();
            if (failure != null
                && (!failure.existingClaimOnly() || failure.id().equals(durableExecution.get()))) {
              savedFailure.set(failure);
            }
            return ClaimRetryResult.SCHEDULED;
          });
    } else {
      when(validationFacade.shouldNotRetry(replyFailure)).thenReturn(true);
      var write =
          when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0));
      if (delayed) {
        write =
            write.thenThrow(
                new AttemptOutcome.UnconfirmedCompletion(
                    "terminal reply unavailable", outage, () -> false));
      }
      write.thenAnswer(call -> call.<JobEntity>getArgument(0).getClaimSeq() == liveClaim.get());
      lenient()
          .when(audit.finishFailedExecution(any(), eq(7L)))
          .thenAnswer(
              call -> {
                FailedExecution failure = call.getArgument(0);
                if (!failure.id().equals(durableExecution.get())) return false;
                savedFailure.set(failure);
                return true;
              });
    }

    jobTask.call();

    if (delayed) {
      Assertions.assertEquals(1, outcomePending.size());
      Assertions.assertNull(savedFailure.get());
      verify(audit, never()).finishFailedExecution(any(), anyLong());
      verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
      if (replaced) liveClaim.incrementAndGet();
      runOutcomeRetryOffWorker();
      Assertions.assertTrue(outcomePending.isEmpty());
    }
    Assertions.assertFalse(bodyRan.get());
    var ids = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            ids.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).saveExecution(any());
    verify(observabilityFacade, times(retry && !replaced ? 1 : 0))
        .publishEvent(any(JobRetryingEvent.class));
    verify(observabilityFacade, times(!retry && replaced ? 0 : 1))
        .recordJobFailure(any(), same(replyFailure), eq(1));
    FailedExecution failure;
    if (retry) {
      var request = ArgumentCaptor.forClass(ClaimRetry.class);
      verify(lifecycleFacade, times(delayed ? 3 : 1)).retryClaim(eq(jobStore), request.capture());
      Assertions.assertEquals(1, request.getAllValues().stream().distinct().count());
      Assertions.assertEquals(7L, request.getValue().claimSeq());
      Assertions.assertEquals(1, request.getValue().attemptsToStore());
      failure = request.getValue().failedExecution();
      verify(audit, never()).finishFailedExecution(any(), anyLong());
    } else {
      var history = ArgumentCaptor.forClass(FailedExecution.class);
      InOrder order = inOrder(lifecycleFacade, audit);
      order
          .verify(lifecycleFacade, times(delayed ? 2 : 1))
          .completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
      if (replaced) {
        verifyNoMoreInteractions(audit);
        verify(jobStore).wasCanceledUnderClaim(JOB_UUID, 7L);
        return;
      }
      order.verify(audit).finishFailedExecution(history.capture(), eq(7L));
      failure = history.getValue();
    }
    verifyNoMoreInteractions(audit);
    Assertions.assertNotNull(failure);
    assertExistingClaimFailure(failure, ids.getValue());
    Assertions.assertEquals(replyFailure.getClass().getName(), failure.errorClass());
    if (replaced) {
      Assertions.assertNull(savedFailure.get());
    } else if (startCommitted) {
      Assertions.assertEquals(failure, savedFailure.get());
    } else {
      Assertions.assertNull(savedFailure.get());
      Assertions.assertNull(durableExecution.get());
    }
  }

  private enum AuditSettlement {
    INLINE,
    DELAYED,
    REPLACED
  }

  private static void assertExistingClaimFailure(FailedExecution failure, UUID executionId) {
    Assertions.assertTrue(failure.existingClaimOnly());
    Assertions.assertEquals(executionId, failure.id());
    Assertions.assertEquals(JOB_UUID, failure.jobId());
    Assertions.assertEquals(1, failure.attempt());
    Assertions.assertEquals("node-1", failure.nodeId());
    Assertions.assertEquals(FIXED_NOW, failure.startedAt());
    Assertions.assertEquals(FIXED_NOW, failure.endedAt());
  }

  private enum AuditCancellationDispatch {
    SCHEDULED,
    LIVE_REFUSAL,
    STOPPING,
    UNREGISTERED
  }

  @ParameterizedTest
  @CsvSource({
    "false,SCHEDULED",
    "true,SCHEDULED",
    "true,LIVE_REFUSAL",
    "true,STOPPING",
    "true,UNREGISTERED"
  })
  void unavailableFencedStartCancellationChecksOnlyTheOriginalClaim(
      boolean canceled, AuditCancellationDispatch dispatch) throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    scenario.job().setBusinessKey("held");
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenThrow(new RatchetTransientStoreException("start acknowledgement lost"))
        .thenReturn(false);
    AtomicInteger reads = new AtomicInteger();
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            call -> {
              if (reads.incrementAndGet() <= JobTask.TRANSIENT_STORE_TRIES)
                throw new RatchetTransientStoreException("cancellation proof unavailable");
              return canceled;
            });
    boolean scheduled = dispatch == AuditCancellationDispatch.SCHEDULED;
    if (scheduled) {
      recordOutcomeRetries();
    } else {
      if (dispatch != AuditCancellationDispatch.UNREGISTERED) {
        writes.startGuardedRecovery(scenario.attempt());
      }
      when(outcomeScheduler.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
          .thenThrow(new RejectedExecutionException("release executor refused the check"));
      when(outcomeScheduler.isShutdown())
          .thenReturn(dispatch == AuditCancellationDispatch.STOPPING);
    }

    jobTask.call();

    Assertions.assertFalse(bodyRan.get());
    Assertions.assertEquals(scheduled ? 1 : 0, outcomePending.size());
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());

    if (scheduled) {
      runOutcomeRetryOffWorker();
    } else {
      outcomeClock.addAndGet(AttemptWrites.FIRST_RETRY_DELAY.toNanos());
      runOffWorker(writes::recoverGuardedOutcome);
    }

    Assertions.assertTrue(outcomePending.isEmpty());
    boolean recovered = scheduled || dispatch == AuditCancellationDispatch.LIVE_REFUSAL;
    Assertions.assertEquals(JobTask.TRANSIENT_STORE_TRIES + (recovered ? 1 : 0), reads.get());
    var ids = ArgumentCaptor.forClass(UUID.class);
    verify(audit, times(2))
        .beginClaimExecution(
            ids.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    Assertions.assertEquals(ids.getAllValues().get(0), ids.getValue());
    verify(audit, times(canceled && recovered ? 1 : 0))
        .finishCanceledExecution(ids.getValue(), JOB_UUID, 7L, FIXED_NOW);
    verify(jobStore, times(canceled && recovered ? 1 : 0)).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, times(canceled && recovered ? 1 : 0))
        .recordJobCancellation(scenario.job());
    verifyNoMoreInteractions(audit);
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(audit, never()).finishFailedExecution(any(), anyLong());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void trackedCircuitReleaseKeepsTheSameAtomicWriteAfterALostReply(boolean handedOff)
      throws Exception {
    continuationScenario(() -> {}, 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    if (handedOff) recordOutcomeRetries();
    int lostReplies = handedOff ? JobTask.TRANSIENT_STORE_TRIES : 1;
    AtomicInteger calls = new AtomicInteger();
    when(audit.releaseClaimWithFailedExecution(any(), anyString(), any(), eq(0), eq(7L)))
        .thenAnswer(
            invocation -> {
              if (calls.incrementAndGet() <= lostReplies) {
                throw new RatchetTransientStoreException("lost circuit release reply");
              }
              return false;
            });

    jobTask.call();

    if (handedOff) {
      Assertions.assertEquals(1, outcomePending.size());
      runOutcomeRetryOffWorker();
      Assertions.assertTrue(outcomePending.isEmpty());
    }
    var ids = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            ids.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    var failures = ArgumentCaptor.forClass(FailedExecution.class);
    verify(audit, times(lostReplies + 1))
        .releaseClaimWithFailedExecution(
            failures.capture(), anyString(), eq(FIXED_NOW.plusMillis(250)), eq(0), eq(7L));
    for (var failure : failures.getAllValues()) {
      Assertions.assertEquals(ids.getValue(), failure.id());
      Assertions.assertEquals(JOB_UUID, failure.jobId());
      Assertions.assertEquals(CircuitBreakerOpenException.class.getName(), failure.errorClass());
      Assertions.assertEquals(FIXED_NOW, failure.startedAt());
      Assertions.assertEquals(FIXED_NOW, failure.endedAt());
    }
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(audit, never()).finishFailedExecution(any(), anyLong());
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
  }

  @ParameterizedTest
  @CsvSource({
    "false, false, false",
    "true,  false, true",
    "false, true,  true",
    "true,  false, false"
  })
  void fencedContinuationNeverFallsBackToASeparateRelease(
      boolean newerLiveClaim, boolean newerArchivedClaim, boolean discardAccepted)
      throws Exception {
    var scenario = preparedContinuation();
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(audit.releaseClaimWithSucceededExecution(any(), eq(FIXED_NOW), eq(0), eq(7L)))
        .thenReturn(Optional.of(false));
    if (newerLiveClaim) {
      when(jobStore.currentClaim(JOB_UUID))
          .thenReturn(Optional.of(new ClaimState(JobStatus.RUNNING, 8L, 0)));
    } else {
      when(audit.hasClaimAfter(JOB_UUID, 7L)).thenReturn(newerArchivedClaim);
    }
    if (newerLiveClaim || newerArchivedClaim) {
      when(audit.finishFailedExecution(any(), eq(7L))).thenReturn(discardAccepted);
    }

    jobTask.call();

    var executionId = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(audit)
        .releaseClaimWithSucceededExecution(
            new SucceededExecution(executionId.getValue(), JOB_UUID, FIXED_NOW, 0),
            FIXED_NOW,
            0,
            7L);
    // Only independent evidence of a newer claim permits discarding claim 7.
    if (newerLiveClaim || newerArchivedClaim) {
      var discarded = ArgumentCaptor.forClass(FailedExecution.class);
      var sequence = ArgumentCaptor.forClass(Long.class);
      verify(audit).finishFailedExecution(discarded.capture(), sequence.capture());
      Assertions.assertEquals(7L, sequence.getValue());
      Assertions.assertEquals(executionId.getValue(), discarded.getValue().id());
      Assertions.assertEquals(JOB_UUID, discarded.getValue().jobId());
      Assertions.assertEquals(
          JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE, discarded.getValue().errorMessage());
    } else {
      verify(audit, never()).finishFailedExecution(any(), anyLong());
    }
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(observabilityFacade, never()).saveExecution(any());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    Assertions.assertEquals(
        discardAccepted ? ExecutionStatus.FAILED : ExecutionStatus.RUNNING,
        scenario.attempt().history.execution().getStatus());
    assertContinuationUncharged(scenario);
  }

  private enum ContinuationReleaseReply {
    ACCEPTED,
    UNSUPPORTED,
    LOST_INLINE,
    LOST_DEFERRED
  }

  @ParameterizedTest
  @EnumSource(ContinuationReleaseReply.class)
  void trackedContinuationPersistsSuccessBeforeALaterCancellation(ContinuationReleaseReply reply)
      throws Exception {
    var scenario = preparedContinuation();
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    var status = new AtomicReference<>(JobStatus.RUNNING);
    var durableHistory = new AtomicReference<>(ExecutionStatus.RUNNING);
    var calls = new AtomicInteger();
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(call -> status.get());
    int lostReplies =
        reply == ContinuationReleaseReply.LOST_DEFERRED
            ? JobTask.TRANSIENT_STORE_TRIES
            : reply == ContinuationReleaseReply.LOST_INLINE ? 1 : 0;
    if (reply == ContinuationReleaseReply.LOST_DEFERRED) recordOutcomeRetries();
    lenient()
        .when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L))
        .thenAnswer(
            call -> {
              if (calls.incrementAndGet() == 1) status.set(JobStatus.PENDING);
              if (calls.get() <= lostReplies) {
                throw new RatchetTransientStoreException("lost continuation release reply");
              }
              if (lostReplies == 0) return true;
              status.set(JobStatus.CANCELED);
              return false;
            });
    lenient()
        .when(audit.releaseClaimWithSucceededExecution(any(), eq(FIXED_NOW), eq(0), eq(7L)))
        .thenAnswer(
            call -> {
              if (reply == ContinuationReleaseReply.UNSUPPORTED) return Optional.empty();
              if (calls.incrementAndGet() == 1) {
                status.set(JobStatus.PENDING);
                durableHistory.set(ExecutionStatus.SUCCEEDED);
              }
              if (calls.get() <= lostReplies) {
                throw new RatchetTransientStoreException("lost continuation release reply");
              }
              if (lostReplies == 0) return Optional.of(true);
              // This cancel acts on the already released PENDING row, so the old claim
              // has no accepted cancellation marker and no newer claim.
              status.set(JobStatus.CANCELED);
              return Optional.of(false);
            });

    jobTask.call();

    if (reply == ContinuationReleaseReply.LOST_DEFERRED) {
      Assertions.assertEquals(1, outcomePending.size());
      runOutcomeRetryOffWorker();
      Assertions.assertTrue(outcomePending.isEmpty());
    }
    Assertions.assertEquals(
        lostReplies == 0 ? JobStatus.PENDING : JobStatus.CANCELED, status.get());
    if (reply != ContinuationReleaseReply.UNSUPPORTED) {
      Assertions.assertEquals(ExecutionStatus.SUCCEEDED, durableHistory.get());
    }
    var executionId = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(audit, times(lostReplies + 1))
        .releaseClaimWithSucceededExecution(
            new SucceededExecution(executionId.getValue(), JOB_UUID, FIXED_NOW, 0),
            FIXED_NOW,
            0,
            7L);
    if (reply == ContinuationReleaseReply.UNSUPPORTED) {
      verify(jobStore).releaseClaim(JOB_UUID, null, FIXED_NOW, 0, 7L);
      verify(observabilityFacade)
          .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.SUCCEEDED));
    } else {
      verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
      verify(observabilityFacade, never()).saveExecution(any());
    }
    if (lostReplies == 0) Assertions.assertEquals(JobStatus.PENDING, scenario.job().getStatus());
    verify(audit, never()).finishFailedExecution(any(), anyLong());
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void watchdogSettlesTheExactExecutionWithoutWaitingForTheAuditStartReply(boolean retry)
      throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    var job = storedRow(JobStatus.RUNNING);
    job.setMaxRetries(retry ? 3 : 0);
    var timeoutRetries = mock(JobStore.class, withSettings().extraInterfaces(JobAuditStore.class));
    var events = mock(InternalEventPublisher.class);
    var handler = realTimeoutHandler(new DefaultRetryPolicy(), events, timeoutRetries);
    var future = new FutureTask<>(() -> null);
    AtomicReference<UUID> executionId = new AtomicReference<>();
    AtomicBoolean startReturned = new AtomicBoolean();
    AtomicBoolean timeoutSettledBeforeAuditReply = new AtomicBoolean();
    CountDownLatch auditStarted = new CountDownLatch(1);
    CountDownLatch watchdogDone = new CountDownLatch(1);
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenAnswer(
            invocation -> {
              executionId.set(invocation.getArgument(0));
              auditStarted.countDown();
              awaitLatch(watchdogDone);
              startReturned.set(true);
              return true;
            });
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(job));
    if (retry) {
      when(lifecycleFacade.retryClaimInCurrentTransaction(eq(timeoutRetries), retryRequest(7L, 0)))
          .thenAnswer(
              invocation -> {
                timeoutSettledBeforeAuditReply.set(!startReturned.get());
                return ClaimRetryResult.SCHEDULED;
              });
    } else {
      when(lifecycleFacade.completeTimeoutFailure(
              eq(job), eq(JobStatus.RUNNING), eq(false), any(), any()))
          .thenReturn(true);
      when(audit.finishFailedExecution(any(), eq(7L)))
          .thenAnswer(
              invocation -> {
                timeoutSettledBeforeAuditReply.set(!startReturned.get());
                return true;
              });
    }

    ExecutorService watchdog = Executors.newSingleThreadExecutor();
    try {
      Future<?> watchdogRun =
          watchdog.submit(
              () -> {
                awaitLatch(auditStarted);
                try {
                  runWatchdog(handler, scenario.attempt(), future);
                } finally {
                  watchdogDone.countDown();
                }
                return null;
              });
      jobTask.call();
      watchdogRun.get(10, TimeUnit.SECONDS);
    } finally {
      auditStarted.countDown();
      watchdogDone.countDown();
      watchdog.shutdownNow();
      Assertions.assertTrue(watchdog.awaitTermination(10, TimeUnit.SECONDS));
    }

    Assertions.assertTrue(startReturned.get(), "the audit reply must follow watchdog settlement");
    Assertions.assertTrue(future.isCancelled());
    Assertions.assertTrue(timeoutSettledBeforeAuditReply.get());
    Assertions.assertFalse(bodyRan.get());
    verify(audit).beginClaimExecution(executionId.get(), JOB_UUID, 7L, "node-1", 1, FIXED_NOW);
    FailedExecution failure;
    if (retry) {
      var request = ArgumentCaptor.forClass(ClaimRetry.class);
      verify(lifecycleFacade).retryClaimInCurrentTransaction(eq(timeoutRetries), request.capture());
      Assertions.assertEquals(1, request.getValue().attemptsToStore());
      failure = request.getValue().failedExecution();
      verify(events).publish(any(JobExecutionTimedOutEvent.class));
      verify(events).publish(any(JobRetryingEvent.class));
      verify(lifecycleFacade, never())
          .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    } else {
      var execution = ArgumentCaptor.forClass(FailedExecution.class);
      verify(audit).finishFailedExecution(execution.capture(), eq(7L));
      failure = execution.getValue();
      verify(lifecycleFacade)
          .completeTimeoutFailure(eq(job), eq(JobStatus.RUNNING), eq(false), any(), any());
      Assertions.assertEquals(1, job.getAttempts());
      Assertions.assertEquals(JobStatus.FAILED, job.getStatus());
      verify(lifecycleFacade, never()).retryClaimInCurrentTransaction(any(), any());
    }
    Assertions.assertNotNull(failure);
    assertExistingClaimFailure(failure, executionId.get());
    Assertions.assertEquals(TimeoutException.class.getName(), failure.errorClass());
    verifyNoMoreInteractions(audit, events);
    verify(lifecycleFacade, never()).retryClaim(any(), any());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(observabilityFacade, never()).recordJobStart(any());
    verify(observabilityFacade, never()).saveExecution(any());
  }

  @Test
  void trackedAuditRecordsDirectFailureAfterTheClaimTransition() throws Exception {
    var failure = new IllegalArgumentException("payload failed");
    var scenario =
        continuationScenario(
            () -> {
              throw failure;
            },
            2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenReturn(true);

    jobTask.call();

    InOrder order = inOrder(lifecycleFacade, observabilityFacade);
    order.verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    order
        .verify(observabilityFacade)
        .saveExecution(
            argThat(
                execution ->
                    execution.getStatus() == ExecutionStatus.FAILED
                        && FIXED_NOW.equals(execution.getEndedAt())));
  }

  @Test
  void trackedAuditWaitsForTheOriginalTerminalProof() throws Exception {
    var failure = new IllegalArgumentException("payload failed");
    var scenario =
        continuationScenario(
            () -> {
              throw failure;
            },
            2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(validationFacade.shouldNotRetry(failure)).thenReturn(true);

    var proofReads = new AtomicInteger();
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenThrow(
            new AttemptOutcome.UnconfirmedCompletion(
                "terminal outcome unknown",
                unavailable,
                () -> {
                  if (proofReads.incrementAndGet() == 1) throw unavailable;
                  return true;
                }));
    recordOutcomeRetries();

    jobTask.call();

    verify(observabilityFacade, never()).saveExecution(any());
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    Assertions.assertFalse(scenario.attempt().claimTimeoutForWatchdog());
    runOutcomeRetryOffWorker();
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    runOutcomeRetryOffWorker();
    verify(lifecycleFacade).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(observabilityFacade)
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.FAILED));
    verify(observabilityFacade).recordJobFailure(scenario.job(), failure, 1);
    Assertions.assertEquals(2, proofReads.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancellationWinsPendingTrackedTerminalWithoutAFailureMetric(boolean continuation)
      throws Exception {
    var failure = new IllegalArgumentException("payload failed");
    var scenario =
        continuationScenario(
            () -> {
              if (continuation) JobContext.current().requestContinuation();
              else throw failure;
            },
            2);
    scenario.job().setBusinessKey("held");
    if (continuation) {
      when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
          .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    } else {
      when(validationFacade.shouldNotRetry(failure)).thenReturn(true);
    }
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenThrow(new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> false))
        .thenReturn(false);
    recordOutcomeRetries();

    jobTask.call();

    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenThrow(unavailable).thenReturn(true);
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), any())).thenReturn(true);
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertEquals(1, outcomePending.size(), "The missed write still owes a cancel read");
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deferredContinuationLimitResetsCounterOnlyAfterTerminalSettlement(boolean receiptConfirms)
      throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    lenient()
        .when(scenario.store().updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":0}", 5))
        .thenReturn(true);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenThrow(
            new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> receiptConfirms))
        .thenReturn(true);
    recordOutcomeRetries();

    jobTask.call();

    Assertions.assertFalse(scenario.attempt().claimTimeoutForWatchdog());
    verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade, times(receiptConfirms ? 1 : 2))
        .completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(scenario.store()).updateState(JOB_UUID, CONTINUATION_NS, "{\"count\":0}", 5);
    Assertions.assertEquals(JobStatus.FAILED, scenario.job().getStatus());
  }

  @Test
  void continuationLimitDefersToTheWatchdogThatAlreadyOwnsTimeout() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenAnswer(
            call -> {
              Assertions.assertTrue(scenario.attempt().claimTimeoutForWatchdog());
              return Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5));
            });

    jobTask.call();

    verify(lifecycleFacade, never()).completeFailure(any(), any(), anyBoolean(), any());
    verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void liveTerminalRefusalRetainsTheOriginalProof(boolean proofConfirms) {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    var writes = new AtomicInteger();
    var proofReads = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED);
    Assertions.assertTrue(outcome.claimTimeoutForWorker());

    var settlement =
        outcome.settleTrackedTerminal(
            "terminal failure",
            drain,
            () -> {
              if (writes.incrementAndGet() == 1) {
                throw new AttemptOutcome.UnconfirmedCompletion(
                    "unknown",
                    unavailable,
                    () -> {
                      proofReads.incrementAndGet();
                      return proofConfirms;
                    });
              }
              Assertions.assertEquals(1, proofReads.get());
              return true;
            },
            () -> {
              outcome.recordWrite();
              accepted.run();
            },
            rejected);

    Assertions.assertEquals(AttemptOutcome.TerminalSettlement.COMMITTED, settlement);
    Assertions.assertEquals(1, proofReads.get());
    Assertions.assertEquals(proofConfirms ? 1 : 2, writes.get());
    verify(accepted).run();
    verifyNoInteractions(rejected);
    Assertions.assertFalse(outcome.needsCancelRecheckAfterFailure());
    Assertions.assertFalse(outcome.isTimeoutHandedBack());
  }

  @ParameterizedTest
  @ValueSource(classes = {NoClassDefFoundError.class, OutOfMemoryError.class})
  void errorsDoNotEndTheRetriesOfAWriteThatMustLand(Class<? extends Error> type) throws Exception {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    when(drain.deferGuardedOutcome(eq("dead-letter write"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED, ReleaseRetries.Result.ACCEPTED);
    Error failure = type.getConstructor(String.class).newInstance("store");
    var writes = new AtomicInteger();
    var accepted = new AtomicInteger();

    // The first write and the inline retry both fail, and then the drain takes the write.
    var settlement =
        outcome.settleUntilLanded(
            "dead-letter write",
            drain,
            () -> {
              if (writes.incrementAndGet() < 4) throw failure;
              return true;
            },
            delivery -> accepted.incrementAndGet(),
            delivery -> Assertions.fail("the write was not rejected"));

    Assertions.assertEquals(AttemptOutcome.TerminalSettlement.PENDING, settlement);
    var handoff = ArgumentCaptor.forClass(Runnable.class);
    verify(drain, times(2)).deferGuardedOutcome(eq("dead-letter write"), handoff.capture());
    // The drain retries an exception, but it drops a write that throws an Error.
    var retryable =
        Assertions.assertThrows(IllegalStateException.class, () -> handoff.getValue().run());
    Assertions.assertSame(failure, retryable.getCause());
    handoff.getValue().run();
    Assertions.assertEquals(4, writes.get());
    Assertions.assertEquals(1, accepted.get());
  }

  @Test
  void refusedTerminalRecoveryTransfersTheSameProofWhenTheDrainAccepts() {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    var proofReads = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED, ReleaseRetries.Result.ACCEPTED);
    Assertions.assertTrue(outcome.claimTimeoutForWorker());

    var settlement =
        outcome.settleTrackedTerminal(
            "terminal failure",
            drain,
            () -> {
              throw new AttemptOutcome.UnconfirmedCompletion(
                  "unknown",
                  unavailable,
                  () -> {
                    if (proofReads.incrementAndGet() == 1) throw unavailable;
                    return true;
                  });
            },
            accepted,
            rejected);

    Assertions.assertEquals(AttemptOutcome.TerminalSettlement.PENDING, settlement);
    verifyNoInteractions(accepted, rejected);
    Assertions.assertFalse(outcome.needsCancelRecheckAfterFailure());
    Assertions.assertFalse(outcome.isTimeoutHandedBack());
    var handoff = ArgumentCaptor.forClass(Runnable.class);
    verify(drain, times(2)).deferGuardedOutcome(eq("terminal failure"), handoff.capture());
    handoff.getValue().run();
    Assertions.assertEquals(2, proofReads.get());
    verify(accepted).run();
    verifyNoInteractions(rejected);
  }

  @Test
  void repeatedLiveTerminalRefusalExitsWhenTheDrainStops() {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    var proofReads = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED)
        .thenAnswer(
            call -> {
              // Wake the retry from backoff as shutdown would interrupt this worker.
              Thread.currentThread().interrupt();
              return ReleaseRetries.Result.LIVE_REFUSED;
            })
        .thenReturn(ReleaseRetries.Result.STOPPING);
    Assertions.assertTrue(outcome.claimTimeoutForWorker());

    try {
      var settlement =
          outcome.settleTrackedTerminal(
              "terminal failure",
              drain,
              () -> {
                throw new AttemptOutcome.UnconfirmedCompletion(
                    "unknown",
                    unavailable,
                    () -> {
                      Assertions.assertFalse(Thread.currentThread().isInterrupted());
                      proofReads.incrementAndGet();
                      throw unavailable;
                    });
              },
              accepted,
              rejected);

      Assertions.assertEquals(AttemptOutcome.TerminalSettlement.REFUSED, settlement);
      Assertions.assertEquals(2, proofReads.get());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      verifyNoInteractions(accepted, rejected);
      verify(drain, times(3)).deferGuardedOutcome(eq("terminal failure"), any());
    } finally {
      Thread.interrupted();
    }
  }

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void refusedTerminalProofStaysReadableAfterTheWorkerLosesTimeout(
      boolean watchdogAlreadyRevoked, boolean committed) {
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    var outcome = attempt.outcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    var writes = new AtomicInteger();
    var proofReads = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED);

    var settlement =
        outcome.settleTrackedTerminal(
            "terminal failure",
            drain,
            () -> {
              Assertions.assertEquals(
                  1, writes.incrementAndGet(), "No new terminal write is owned");
              if (watchdogAlreadyRevoked) {
                Assertions.assertTrue(attempt.claimTimeoutForWatchdog());
                Assertions.assertTrue(attempt.isRevoked());
              } else {
                Assertions.assertTrue(attempt.holdTimeoutForWorker());
                Assertions.assertTrue(attempt.handBackTimeoutToWatchdog());
                Assertions.assertFalse(attempt.isRevoked());
              }
              throw new AttemptOutcome.UnconfirmedCompletion(
                  "unknown",
                  unavailable,
                  () -> {
                    proofReads.incrementAndGet();
                    return committed;
                  });
            },
            accepted,
            rejected);

    Assertions.assertEquals(
        committed
            ? AttemptOutcome.TerminalSettlement.COMMITTED
            : AttemptOutcome.TerminalSettlement.REFUSED,
        settlement);
    Assertions.assertEquals(1, proofReads.get());
    if (committed) verify(accepted).run();
    else verifyNoInteractions(accepted);
    verifyNoInteractions(rejected);
  }

  @Test
  void refusedTerminalFallbackKeepsItsMissAcrossATransientCancellationRead() throws Exception {
    var scenario = continuationScenario(() -> JobContext.current().requestContinuation(), 2);
    scenario.job().setBusinessKey("held");
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(scenario.store().getState(JOB_UUID, CONTINUATION_NS))
        .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":2}", 5)));
    var unavailable = new RatchetTransientStoreException("cancel read failed");
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 0))
        .thenThrow(new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> false))
        .thenReturn(false);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenThrow(unavailable).thenReturn(true);
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), any())).thenReturn(true);
    when(outcomeScheduler.schedule(any(Runnable.class), anyLong(), eq(TimeUnit.NANOSECONDS)))
        .thenThrow(new RejectedExecutionException("release executor initially refused"))
        .thenAnswer(
            invocation -> {
              outcomePending.add(invocation.getArgument(0));
              outcomeDelays.add(TimeUnit.NANOSECONDS.toMillis(invocation.getArgument(1)));
              return null;
            });

    jobTask.call();

    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(observabilityFacade, never()).recordJobCancellation(any());
    Assertions.assertEquals(1, outcomePending.size(), "Recovery still owes only the cancel read");
    runOutcomeRetryOffWorker();

    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 0);
    verify(jobStore, times(2)).wasCanceledUnderClaim(JOB_UUID, 7L);
    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore, atLeastOnce()).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(scenario.store(), never()).updateState(any(), anyString(), anyString(), anyInt());
  }

  @Test
  @Timeout(4)
  void refusedTerminalFallbackStopsWhenShutdownClosesAdmissionWithAnOuterPermit() {
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 0, 7L, "node-1");
    var admission = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(admission);
    attempt.enableClaimAudit();
    var outcome = attempt.outcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    var proofReads = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED)
        .thenAnswer(
            call -> {
              Assertions.assertEquals(1, admission.close());
              return ReleaseRetries.Result.LIVE_REFUSED;
            });

    try (var permit = attempt.enterFreshFinalization()) {
      Assertions.assertNotNull(permit);
      var settlement =
          outcome.settleTrackedTerminal(
              "terminal failure",
              drain,
              () -> {
                throw new AttemptOutcome.UnconfirmedCompletion(
                    "unknown",
                    unavailable,
                    () -> {
                      proofReads.incrementAndGet();
                      throw unavailable;
                    });
              },
              accepted,
              rejected);

      Assertions.assertEquals(AttemptOutcome.TerminalSettlement.REFUSED, settlement);
    }
    Assertions.assertEquals(1, proofReads.get());
    verify(drain, times(2)).deferGuardedOutcome(eq("terminal failure"), any());
    verifyNoInteractions(accepted, rejected);
  }

  @Test
  void stoppingTerminalHandoffLeavesTimeoutEligible() {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var rejected = mock(Runnable.class);
    var unavailable = new RatchetTransientStoreException("terminal reply unavailable");
    when(drain.deferGuardedOutcome(eq("terminal failure"), any()))
        .thenReturn(ReleaseRetries.Result.STOPPING);
    Assertions.assertTrue(outcome.claimTimeoutForWorker());

    var settlement =
        outcome.settleTrackedTerminal(
            "terminal failure",
            drain,
            () -> {
              throw new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> false);
            },
            accepted,
            rejected);

    Assertions.assertEquals(AttemptOutcome.TerminalSettlement.REFUSED, settlement);
    verifyNoInteractions(accepted, rejected);
    Assertions.assertFalse(outcome.needsCancelRecheckAfterFailure());
    Assertions.assertTrue(outcome.isTimeoutHandedBack());
  }

  @Test
  void closureBeforeOrdinaryBodyEntryDoesNotEnterTheResilienceStrategy() throws Exception {
    var gate = new FinalizationAdmission();
    var bodyRan = new AtomicBoolean();
    var scope = mock(TracingCollector.ExecutionScope.class);
    var scenario = continuationScenario(() -> bodyRan.set(true), 2, scope);
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(observabilityFacade.startExecutionScope(scenario.job()))
        .thenAnswer(
            invocation -> {
              gate.close();
              return scope;
            });

    jobTask.call();

    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    Assertions.assertFalse(bodyRan.get());
    verify(scope).close();
    Assertions.assertNull(JobContext.currentOrNull());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void resilienceRetryRequiresFreshBodyAdmission(boolean closeBeforeRetry) throws Exception {
    var gate = new FinalizationAdmission();
    var bodyCalls = new AtomicInteger();
    var initialFailure = new IllegalStateException("retryable body failure");
    var scenario =
        continuationScenario(
            () -> {
              if (bodyCalls.incrementAndGet() == 1) throw initialFailure;
              gate.close();
            },
            2);
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    var firstFailure = new AtomicReference<Exception>();
    var retryAccounting = new AtomicReference<CircuitBreakerExceptionFilter.Outcome>();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              Callable<?> payload = invocation.getArgument(2);
              try {
                payload.call();
              } catch (Exception failure) {
                firstFailure.set(failure);
              }
              if (closeBeforeRetry) gate.close();
              try {
                return payload.call();
              } catch (Exception stopped) {
                CircuitBreakerExceptionFilter filter = invocation.getArgument(1);
                retryAccounting.set(filter.classify(stopped));
                throw stopped;
              }
            });

    jobTask.call();

    Assertions.assertSame(initialFailure, firstFailure.get());
    Assertions.assertEquals(closeBeforeRetry ? 1 : 2, bodyCalls.get());
    if (closeBeforeRetry) {
      Assertions.assertEquals(CircuitBreakerExceptionFilter.Outcome.IGNORED, retryAccounting.get());
    } else {
      Assertions.assertNull(retryAccounting.get());
    }
    verify(observabilityFacade, never()).saveExecution(any());
    Assertions.assertEquals(0, gate.close());
  }

  @Test
  void droppedTrackedContinuationAfterClosureSkipsDiscardStoreReads() throws Exception {
    var gate = new FinalizationAdmission();
    var scenario = preparedContinuation();
    scenario.attempt().bindFinalizationAdmission(gate);
    jobTask = spy(jobTask);
    jobTask.attach(scenario.attempt());
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(audit.releaseClaimWithSucceededExecution(any(), eq(FIXED_NOW), eq(0), eq(7L)))
        .thenThrow(new RatchetTransientStoreException("continuation release reply unavailable"));
    lenient().when(audit.hasClaimAfter(JOB_UUID, 7L)).thenReturn(true);
    recordOutcomeRetries();

    jobTask.call();

    Assertions.assertEquals(1, outcomePending.size());
    verify(jobTask, never()).discardExecution();
    Assertions.assertFalse(scenario.attempt().isRevoked());
    Assertions.assertEquals(0, gate.close());
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    verify(jobTask).discardExecution();
    verify(audit, times(JobTask.TRANSIENT_STORE_TRIES))
        .releaseClaimWithSucceededExecution(any(), eq(FIXED_NOW), eq(0), eq(7L));
    verify(jobStore, never()).currentClaim(JOB_UUID);
    verify(audit, never()).hasClaimAfter(JOB_UUID, 7L);
    verify(audit, never()).finishFailedExecution(any(), anyLong());
  }

  private enum ClosedAdmissionPermitRelease {
    BODY_REJECTED,
    COMPLETION_COMMITTED,
    RELEASE_RETRY
  }

  @ParameterizedTest
  @EnumSource(ClosedAdmissionPermitRelease.class)
  void closedAdmissionReleasesExactPermitWithoutWakingWaiters(ClosedAdmissionPermitRelease exit)
      throws Exception {
    var gate = new FinalizationAdmission();
    var permitStore = mock(ResourcePermitStore.class);
    resourcePermitService =
        new DefaultResourcePermitService(
            permitStore,
            mock(JobWakeupService.class),
            action -> AfterCommitRegistrar.Result.NO_ACTIVE_TRANSACTION);
    var bodyRan = new AtomicBoolean();
    var scope = mock(TracingCollector.ExecutionScope.class);
    var scenario = continuationScenario(() -> bodyRan.set(true), 2, scope);
    var job = scenario.job();
    job.setResourceName("gpu");
    job.setBusinessKey("reservation");
    scenario.attempt().bindFinalizationAdmission(gate);
    when(permitStore.tryAcquirePermit("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);

    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    var persistedStatus = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(call -> persistedStatus.get());
    if (exit == ClosedAdmissionPermitRelease.BODY_REJECTED) {
      when(observabilityFacade.startExecutionScope(job))
          .thenAnswer(
              call -> {
                gate.close();
                return scope;
              });
    } else {
      when(scenario.results().serialize(any(), any())).thenReturn(SerializedJobResult.empty());
      when(lifecycleFacade.completeSuccess(
              eq(job), any(), any(), any(), any(), anyLong(), anyLong(), eq(0)))
          .thenAnswer(
              call -> {
                persistedStatus.set(JobStatus.SUCCEEDED);
                if (exit == ClosedAdmissionPermitRelease.COMPLETION_COMMITTED) gate.close();
                return true;
              });
    }
    if (exit == ClosedAdmissionPermitRelease.RELEASE_RETRY) {
      doThrow(new RatchetTransientStoreException("permit release unavailable"))
          .doNothing()
          .when(permitStore)
          .releasePermit("gpu", JOB_UUID, 7L);
    }

    jobTask.call();

    boolean bodyExpected = exit != ClosedAdmissionPermitRelease.BODY_REJECTED;
    Assertions.assertEquals(bodyExpected, bodyRan.get());
    Assertions.assertEquals(
        bodyExpected ? JobStatus.SUCCEEDED : JobStatus.RUNNING, persistedStatus.get());
    if (exit == ClosedAdmissionPermitRelease.RELEASE_RETRY) {
      var retry = ArgumentCaptor.forClass(Runnable.class);
      verify(permitReleaseScheduler)
          .schedule(
              retry.capture(),
              eq(PermitReleases.FIRST_RETRY_DELAY.toNanos()),
              eq(TimeUnit.NANOSECONDS));
      Assertions.assertEquals(0, gate.close());
      outcomeClock.addAndGet(PermitReleases.FIRST_RETRY_DELAY.toNanos());
      runOffWorker(() -> retry.getValue().run());
    }

    verify(permitStore, times(exit == ClosedAdmissionPermitRelease.RELEASE_RETRY ? 2 : 1))
        .releasePermit("gpu", JOB_UUID, 7L);
    verify(permitStore, never()).wakeWaiters(anyString());
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    verify(jobStore, never()).wasCanceledUnderClaim(any(), anyLong());
    verify(lifecycleFacade, never()).completeFailure(any(), any(), anyBoolean(), anyInt());
    Assertions.assertEquals(0, gate.close());
  }

  @Test
  void trackedBodyReturningAfterClosureSkipsFreshFinalizationButClearsLocalContext()
      throws Exception {
    var gate = new FinalizationAdmission();
    var scope = mock(TracingCollector.ExecutionScope.class);
    var bodyRan = new AtomicBoolean();
    var scenario =
        continuationScenario(
            () -> {
              bodyRan.set(true);
              gate.close();
            },
            2,
            scope);
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);

    jobTask.call();

    Assertions.assertTrue(bodyRan.get());
    verify(jobStore).getJobStatus(JOB_UUID);
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
    verify(observabilityFacade, never()).saveExecution(any());
    verify(scope).close();
    Assertions.assertNull(JobContext.currentOrNull());
    Assertions.assertEquals(0, gate.close());
  }

  @Test
  void alreadyAdmittedFinalizationRetainsTheAcceptedCancelWhenClosureRaces() throws Exception {
    var gate = new FinalizationAdmission();
    var scenario = continuationScenario(() -> {}, 2);
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(JobStatus.RUNNING)
        .thenAnswer(
            invocation -> {
              Assertions.assertEquals(1, gate.close());
              return JobStatus.CANCELED;
            });
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(audit.finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), eq(FIXED_NOW)))
        .thenReturn(true);

    jobTask.call();

    verify(audit).finishCanceledExecution(any(), eq(JOB_UUID), eq(7L), eq(FIXED_NOW));
    verify(observabilityFacade, never()).saveExecution(any());
    Assertions.assertEquals(0, gate.close());
  }

  @Test
  void legacyExecutionRetainsItsWorkerHistoryAfterAdmissionCloses() throws Exception {
    var gate = new FinalizationAdmission();
    var scenario = continuationScenario(gate::close, 2);
    scenario.attempt().bindFinalizationAdmission(gate);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);

    jobTask.call();

    verify(observabilityFacade)
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.CANCELED));
  }

  @Test
  void missingJobAfterBodyIsNotACancel() throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    hydratedClaimScenario(() -> bodyRan.set(true));
    // The row exists when the body starts and is gone when the worker checks after it.
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, (JobStatus) null);
    jobTask.call();
    Assertions.assertTrue(bodyRan.get());
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(observabilityFacade, never())
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.CANCELED));
  }

  @Test
  void supersededAttemptDoesNotRecordAnotherClaimsCancel() throws Exception {
    cancelScenario(true);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    failBody(
        () -> {
          attempt.markSuperseded();
          return new IllegalStateException("newer claim canceled");
        });
    jobTask.call();
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(observabilityFacade, never())
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.CANCELED));
  }

  @Test
  void userCancelledBodyStop_withoutCancelOfThisClaim_isNotHandledAsCancel() throws Exception {
    // A cancel request alone does not end the attempt CANCELED. The store must show that a cancel
    // ended this claim.
    jobTask = newJobTaskWithTimeoutHandler(mock(JobTimeoutHandler.class));
    JobEntity job = cancelScenario(false);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestUserCancel();
    failBody(() -> new CancellationRequestedException("user stop"));

    jobTask.call();

    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(observabilityFacade, never())
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.CANCELED));
  }

  @Test
  void supersededAttemptFailure_withCanceledStatus_endsCanceled() throws Exception {
    // A canceled superseded attempt closes canceled rather than recording a deferred failure.
    JobEntity job = cancelScenario(false);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    failBody(
        () -> {
          attempt.markSuperseded();
          return new IllegalStateException("superseded");
        });
    jobTask.call();
    verifyCanceledExecution(job);
  }

  @Test
  void atomicRetryReportsOwnedCancellation_endsCanceled() throws Exception {
    // The atomic result identifies the cancel under this claim.
    JobEntity job = cancelScenario(false);
    jobTask.attach(cancelAttempt());
    retryAfterAnOrdinaryFailure();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    jobTask.call();
    verifyCanceledExecution(job);
  }

  @Test
  void terminalSkippedSuccess_withCanceledStatus_endsCanceled() throws Exception {
    // A success rejected by terminal state closes canceled rather than discarding the result.
    JobEntity job = cancelScenario(false);
    jobTask.attach(cancelAttempt());
    when(jobStore.getJobStatus(JOB_UUID))
        .thenReturn(JobStatus.RUNNING, JobStatus.RUNNING, JobStatus.CANCELED);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    succeedBody();
    jobTask.call();
    verify(lifecycleFacade)
        .completeSuccess(
            eq(job), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verifyCanceledExecution(job);
  }

  @Test
  void stillInterruptedWorker_handsTheHoldReleaseOff() throws Exception {
    // The mocked body bypasses the invocation that clears a body's interrupt, so the flag is still
    // set at the release, as after an interrupt from outside Ratchet. The worker hands the release
    // to the scheduler and keeps its interrupt.
    JobEntity job = cancelScenario(true);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    failBody(
        () -> {
          attempt.markSuperseded();
          Thread.currentThread().interrupt();
          return new IllegalStateException("interrupted");
        });
    try {
      jobTask.call();
      verify(jobStore).getJobStatus(JOB_UUID);
      verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      ArgumentCaptor<Runnable> release = ArgumentCaptor.forClass(Runnable.class);
      verify(holdReleaseScheduler).schedule(release.capture(), eq(0L), eq(TimeUnit.NANOSECONDS));
      Thread.interrupted();
      release.getValue().run();
      verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void interruptedBody_releasesTheHoldWithTheFlagClearAndRestoresIt() throws Exception {
    // A body's interrupt is cleared before the worker releases the hold, so the release runs on
    // the worker and the interrupt comes back when the task ends.
    JobPayloadInvoker invoker = mock(JobPayloadInvoker.class);
    jobTask = callbackTask(invoker);
    JobEntity job = createTestJob();
    job.setBusinessKey("held");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(invoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> ((Callable<?>) inv.getArgument(2)).call());
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    when(invoker.invoke(any()))
        .thenAnswer(
            inv -> {
              attempt.markSuperseded();
              Thread.currentThread().interrupt();
              throw new IllegalStateException("interrupted");
            });
    AtomicBoolean interruptedAtRelease = new AtomicBoolean(true);
    when(jobStore.releaseBusinessKeyHold(JOB_UUID, 7L))
        .thenAnswer(
            inv -> {
              interruptedAtRelease.set(Thread.currentThread().isInterrupted());
              return true;
            });
    try {
      jobTask.call();
      verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
      Assertions.assertFalse(interruptedAtRelease.get());
      verifyNoInteractions(holdReleaseScheduler);
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void failedPermitRelease_isRetriedForTheSameClaim() throws Exception {
    // A store failure in the attempt's one release must not leave the permit until the node
    // stops. The release is retried on the scheduler for the same resource, job and claim.
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    succeedBody();
    when(lifecycleFacade.completeSuccess(
            any(JobEntity.class),
            any(),
            any(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            nullable(Integer.class)))
        .thenReturn(true);
    doThrow(new RatchetTransientStoreException("lock wait timeout"))
        .doNothing()
        .when(resourcePermitService)
        .release("gpu", JOB_UUID, 7L);

    jobTask.call();

    ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
    verify(permitReleaseScheduler)
        .schedule(retry.capture(), eq(TimeUnit.SECONDS.toNanos(5)), eq(TimeUnit.NANOSECONDS));
    outcomeClock.addAndGet(TimeUnit.SECONDS.toNanos(5));
    retry.getValue().run();
    verify(resourcePermitService, times(2)).release("gpu", JOB_UUID, 7L);
    verifyNoMoreInteractions(permitReleaseScheduler);
  }

  @Test
  void stillInterruptedWorker_handsThePermitReleaseOff() throws Exception {
    // A timeout or a shutdown supersedes the attempt and interrupts the worker. The mocked body
    // bypasses the invocation that clears a body's interrupt, so the flag is still set at the
    // release. The worker does not call the store on an interrupted thread: it hands the release
    // to the scheduler at once and keeps its interrupt.
    JobEntity job = createTestJob();
    job.setResourceName("gpu");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.ACQUIRED);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    failBody(
        () -> {
          attempt.markSuperseded();
          Thread.currentThread().interrupt();
          return new IllegalStateException("interrupted");
        });
    try {
      jobTask.call();
      verify(resourcePermitService, never()).release(anyString(), any(UUID.class), anyLong());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      ArgumentCaptor<Runnable> release = ArgumentCaptor.forClass(Runnable.class);
      verify(permitReleaseScheduler).schedule(release.capture(), eq(0L), eq(TimeUnit.NANOSECONDS));
      Thread.interrupted();
      release.getValue().run();
      verify(resourcePermitService).release("gpu", JOB_UUID, 7L);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void canceledKeyedJob_releasesItsHoldOnce() throws Exception {
    // A canceled keyed attempt releases its own claim's hold exactly once when its body ends.
    cancelScenario(true);
    jobTask.attach(cancelAttempt());
    succeedBody();
    jobTask.call();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void canceledJobWithoutKey_releasesNoHold() throws Exception {
    // A canceled job without a business key never calls the hold store.
    JobEntity job = cancelScenario(false);
    jobTask.attach(cancelAttempt());
    succeedBody();
    jobTask.call();
    verifyCanceledExecution(job);
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
  }

  @Test
  void succeededKeyedJob_releasesNoHold() throws Exception {
    // A successful keyed job leaves ordinary reservation cleanup to completion.
    JobEntity job = cancelScenario(true);
    jobTask.attach(cancelAttempt());
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(lifecycleFacade.completeSuccess(
            eq(job), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenReturn(true);
    succeedBody();
    jobTask.call();
    verify(observabilityFacade).recordJobSuccess(eq(job), anyLong());
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
  }

  @Test
  void canceledBeforeStart_keyedJob_releasesHold() throws Exception {
    // An entity-initialized task canceled before its body releases the claim's held key.
    JobEntity job = createTestJob();
    job.setBusinessKey("held");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(cancelAttempt());
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.CANCELED);
    lenient().when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    jobTask.call();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verifyNoAttemptRecorded();
  }

  @Test
  void claimTaskWhoseRowIsCanceled_keyedJob_releasesHoldWithClaimSeq() throws Exception {
    // A canceled loaded row releases the original claim sequence before returning early.
    assertCanceledClaimHold(true);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void claimTaskWhoseRowIsCanceled_keylessJob_releasesNoHold() throws Exception {
    // A keyless loaded row returns early without any held-key cleanup.
    assertCanceledClaimHold(false);
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
  }

  private void assertCanceledClaimHold(boolean keyed) throws Exception {
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.CANCELED);
    job.setBusinessKey(keyed ? "held" : null);
    job.setClaimSeq(99L);
    JobClaimDto claim =
        new JobClaimDto(
            JOB_UUID,
            JobStatus.RUNNING,
            JobExecutionType.SINGLE,
            JobPriority.NORMAL,
            Instant.EPOCH,
            1,
            30,
            "node-1",
            Instant.EPOCH,
            null,
            0,
            3,
            null,
            null,
            7L);
    initJobTaskFromClaimWithDefaultStubs(claim, job);
    jobTask.call();
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verifyNoAttemptRecorded();
  }

  @Test
  void supersededPermitAcquire_keyedJob_releasesHold() throws Exception {
    // A rejected reschedule after superseded permit acquisition releases that claim's held key.
    JobEntity job = createTestJob();
    job.setBusinessKey("held");
    job.setResourceName("gpu");
    job.setClaimSeq(7L);
    initJobTaskWithDefaultStubs(job);
    jobTask.attach(cancelAttempt());
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
        .thenReturn(AcquireResult.SUPERSEDED);
    when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
    jobTask.call();
    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), eq(0), eq(7L));
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verifyNoAttemptRecorded();
  }

  @Test
  void canceledKeyedJobWhoseSignalPayloadFails_releasesItsHold() throws Exception {
    // A cancel that wins while the signal payload fails to load still frees the claim's held key.
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setBusinessKey("held");
    job.setSignalPayloadType(DefaultJobSchedulerService.SIGNAL_PAYLOAD_TYPE_DECISION);
    job.setSignalOutcome("UNKNOWN");
    initJobTaskWithDefaultStubs(job);
    Attempt attempt = cancelAttempt();
    attempt.requestUserCancel();
    jobTask.attach(attempt);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);

    jobTask.call();

    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void retryThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel that wins the atomic retry write ends canceled, with
    // no failure metric and no failed tracing scope.
    JobEntity job = cancelScenario(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    jobTask.attach(cancelAttempt());
    RuntimeException error = new IllegalStateException("retry me");
    failBody(() -> error);
    when(retryPolicy.shouldRetry(1, error)).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));

    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return ClaimRetryResult.CANCELED_UNDER_CLAIM;
            });
    List<ExecutionStatus> savedStatuses = new ArrayList<>();
    doAnswer(
            invocation -> {
              savedStatuses.add(invocation.getArgument(0, JobExecutionEntity.class).getStatus());
              return null;
            })
        .when(observabilityFacade)
        .saveExecution(any(JobExecutionEntity.class));

    jobTask.call();

    verify(jobStore).retryClaim(retryRequest(7L, 0));
    verify(observabilityFacade).saveExecution(any());
    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), savedStatuses);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void dlqMoveThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel that commits between the attempt increment and the DLQ write ends canceled, with
    // no failure metric, no failed tracing scope and no onFailure callback.
    JobEntity job = cancelScenario(true);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    job.setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    jobTask.attach(cancelAttempt());
    RuntimeException error = new IllegalStateException("out of retries");
    failBody(() -> error);
    when(retryPolicy.shouldRetry(1, error)).thenReturn(false);

    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });
    jobTask.call();
    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade, atLeastOnce()).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.CANCELED, execution.getValue().getStatus());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertNull(CallbackRecorder.context);
  }

  @Test
  void cooperativeTimeoutThatFindsTheJobCanceled_endsCanceled() throws Exception {
    // A cancel between the worker's post-body check and the timeout read ends canceled.
    // The worker releases the hold with its claim sequence.
    jobTask = newJobTaskWithTimeoutHandler(realTimeoutHandler());
    JobEntity job = cancelScenario(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));
    List<ExecutionStatus> saved = savedExecutionStatuses();
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return Optional.of(storedRow(JobStatus.CANCELED));
            });

    jobTask.call();

    verify(jobStore).findById(JOB_UUID);
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), saved);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    Assertions.assertTrue(attempt.isSuperseded());
  }

  @Test
  void cooperativeTimeoutCanceledSaveThatFailsOnce_isSavedOnRetry() throws Exception {
    // A store blip on the canceled execution save is retried, so the history still ends canceled.
    jobTask = newJobTaskWithTimeoutHandler(realTimeoutHandler());
    JobEntity job = cancelScenario(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));
    List<ExecutionStatus> saved = new ArrayList<>();
    AtomicBoolean failedOnce = new AtomicBoolean();
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              saved.add(execution.getStatus());
              if (execution.getStatus() == ExecutionStatus.CANCELED
                  && failedOnce.compareAndSet(false, true)) {
                throw new IllegalStateException("execution store blip");
              }
              return execution;
            });
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return Optional.of(storedRow(JobStatus.CANCELED));
            });

    jobTask.call();

    verify(observabilityFacade).recordJobCancellation(job);
    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED, ExecutionStatus.CANCELED), saved);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    Assertions.assertTrue(attempt.isSuperseded());
  }

  @Test
  void atomicRetryCanceledSaveThatKeepsFailing_stillRecordsTheCancel() throws Exception {
    // A canceled execution save that fails twice is logged. The cancel still counts, the hold is
    // released, and the job is not forced to FAILED.
    JobEntity job = cancelScenario(true);
    jobTask.attach(cancelAttempt());
    retryAfterAnOrdinaryFailure();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    List<ExecutionStatus> saved = new ArrayList<>();
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              saved.add(execution.getStatus());
              throw new IllegalStateException("execution store down");
            });

    jobTask.call();

    verify(observabilityFacade).recordJobCancellation(job);
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED, ExecutionStatus.CANCELED), saved);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cooperativeTimeoutRecoversAfterWorkerExitsWithoutChargingTwice(boolean cancelWins)
      throws Exception {
    var events = mock(InternalEventPublisher.class);
    var timeoutPolicy = mock(RetryPolicy.class);
    when(timeoutPolicy.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(true, false);
    when(timeoutPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(13));
    jobTask = newJobTaskWithTimeoutHandler(realTimeoutHandler(timeoutPolicy, events));
    JobEntity job = cancelScenario(cancelWins);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    // IllegalArgumentException is normally non-retryable. A qualifying cooperative stop is
    // classified with the watchdog's TimeoutException, even when the body wraps it.
    failBody(
        () ->
            new IllegalArgumentException(
                "body wrapper", new CancellationRequestedException("grace stop")));
    recordOutcomeRetries();
    var row = storedRow(JobStatus.RUNNING);
    AtomicInteger cancelReads = new AtomicInteger();
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            call -> {
              if (row.getStatus() != JobStatus.CANCELED) return false;
              if (cancelReads.incrementAndGet() == 1)
                throw new RatchetTransientStoreException("cancel lookup failed");
              return true;
            });
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(call -> row.getStatus());
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(row));
    AtomicInteger writes = new AtomicInteger();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            call -> {
              int write = writes.incrementAndGet();
              if (write == 1) Assertions.assertFalse(attempt.claimTimeoutForWatchdog());
              if (write <= 2) throw new RatchetTransientStoreException("store unavailable");
              if (cancelWins) {
                row.setStatus(JobStatus.CANCELED);
                return ClaimRetryResult.CANCELED_UNDER_CLAIM;
              }
              row.setAttempts(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              row.setStatus(JobStatus.PENDING);
              return ClaimRetryResult.SCHEDULED;
            });

    jobTask.call();

    Assertions.assertEquals(JobStatus.RUNNING, row.getStatus());
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();
    if (cancelWins) {
      verify(observabilityFacade).recordJobCancellation(job);
      verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
      Assertions.assertEquals(0, cancelReads.get());
    }
    Assertions.assertEquals(cancelWins ? JobStatus.CANCELED : JobStatus.PENDING, row.getStatus());
    Assertions.assertEquals(cancelWins ? 0 : 1, row.getAttempts());
    verify(validationFacade).shouldNotRetry(any(TimeoutException.class));
    verify(timeoutPolicy).shouldRetry(eq(1), any(TimeoutException.class));
    verify(timeoutPolicy).getDelay(1);
    verify(jobStore, times(3)).retryClaim(retryRequest(7L, 0, FIXED_NOW.plusSeconds(13)));
    if (cancelWins) {
      verify(events, never()).publish(any());
    } else {
      InOrder order = inOrder(events);
      order.verify(events).publish(any(JobExecutionTimedOutEvent.class));
      order.verify(events).publish(any(JobRetryingEvent.class));
      order.verifyNoMoreInteractions();
    }
    Assertions.assertEquals(3, writes.get());
    Assertions.assertTrue(outcomePending.isEmpty());
  }

  @Test
  void cooperativeTimeoutRetriesTransitionWithoutSavingDeferredHistoryAgain() throws Exception {
    var events = mock(InternalEventPublisher.class);
    var timeoutPolicy = mock(RetryPolicy.class);
    when(timeoutPolicy.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(true);
    when(timeoutPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(13));
    jobTask = newJobTaskWithTimeoutHandler(realTimeoutHandler(timeoutPolicy, events));
    cancelScenario(false);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));
    recordOutcomeRetries();
    var row = storedRow(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(call -> row.getStatus());
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(row));
    List<JobExecutionEntity> savedHistory = new ArrayList<>();
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenAnswer(
            call -> {
              Assertions.assertFalse(attempt.claimTimeoutForWatchdog());
              throw new RatchetTransientStoreException("execution store unavailable");
            })
        .thenThrow(new RatchetTransientStoreException("execution store still unavailable"))
        .thenAnswer(
            call -> {
              JobExecutionEntity execution = call.getArgument(0);
              savedHistory.add(execution);
              return execution;
            });
    when(jobStore.retryClaim(retryRequest(7L, 0, FIXED_NOW.plusSeconds(13))))
        .thenThrow(new RatchetTransientStoreException("retry write unavailable"))
        .thenAnswer(
            call -> {
              row.setAttempts(call.getArgument(0, ClaimRetry.class).attemptsToStore());
              row.setStatus(JobStatus.PENDING);
              return ClaimRetryResult.SCHEDULED;
            });

    jobTask.call();

    Assertions.assertTrue(savedHistory.isEmpty());
    Assertions.assertEquals(0, row.getAttempts());
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();

    Assertions.assertEquals(1, savedHistory.size());
    JobExecutionEntity execution = savedHistory.get(0);
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getStatus());
    Assertions.assertEquals(
        CancellationRequestedException.class.getName(), execution.getErrorClass());
    Assertions.assertEquals(0, row.getAttempts());
    Assertions.assertEquals(JobStatus.RUNNING, row.getStatus());
    verify(events, never()).publish(any());
    Assertions.assertEquals(1, outcomePending.size());
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertEquals(1, savedHistory.size());
    Assertions.assertEquals(JobStatus.PENDING, row.getStatus());
    Assertions.assertEquals(1, row.getAttempts());
    verify(jobStore, times(2)).retryClaim(retryRequest(7L, 0, FIXED_NOW.plusSeconds(13)));
    InOrder order = inOrder(events);
    order.verify(events).publish(any(JobExecutionTimedOutEvent.class));
    order.verify(events).publish(any(JobRetryingEvent.class));
    order.verifyNoMoreInteractions();
  }

  @Test
  void cooperativeTimeoutRetryThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel after the timeout handler's read wins the fenced retry write.
    // The attempt still ends canceled.
    jobTask = newJobTaskWithTimeoutHandler(realTimeoutHandler());
    JobEntity job = cancelScenario(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));
    List<ExecutionStatus> saved = savedExecutionStatuses();
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(storedRow(JobStatus.RUNNING)));
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return ClaimRetryResult.CANCELED_UNDER_CLAIM;
            });

    jobTask.call();

    verify(jobStore).retryClaim(retryRequest(7L, 0));
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), saved);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void circuitBreakerRescheduleThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel before the reschedule after an open-circuit rejection ends canceled, not failed.
    JobEntity job = cancelScenario(true);
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    jobTask.attach(cancelAttempt());
    failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    List<ExecutionStatus> saved = savedExecutionStatuses();
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });

    jobTask.call();

    verify(jobStore).releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L));
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), saved);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void openCircuitRescheduleThatLosesItsWriteToACancel_recordsTheCancelWithoutAnAttempt()
      throws Exception {
    // When the circuit is open before the body starts and a cancel wins the reschedule,
    // the cancel is recorded and no attempt is.
    JobEntity job = cancelScenario(true);
    jobTask.attach(cancelAttempt());
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(false);
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(jobStore.releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });

    jobTask.call();

    verify(jobStore).releaseClaim(eq(JOB_UUID), any(), any(), anyInt(), eq(7L));
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verifyNoAttemptRecorded();
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
  }

  private enum UnboundSettlement {
    ACCEPTED,
    CANCELED,
    CANCELED_AFTER_READ_RETRY,
    REPLACED,
    STOPPING
  }

  @ParameterizedTest
  @EnumSource(UnboundSettlement.class)
  void deferredUnboundDlqSettlesOnlyItsExactClaim(UnboundSettlement settlement) throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    JobEntity job = scenario.job();
    job.setBusinessKey("held");
    JobPayload original = job.getPayload();
    job.setPayload(
        new JobPayload(
            original.target(),
            original.method(),
            original.methodDescriptor(),
            original.isStatic(),
            Arrays.asList((Object) null),
            List.of(0)));
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenReturn(true);
    boolean accepted = settlement == UnboundSettlement.ACCEPTED;
    boolean canceled =
        settlement == UnboundSettlement.CANCELED
            || settlement == UnboundSettlement.CANCELED_AFTER_READ_RETRY;
    var unavailable = new RatchetTransientStoreException("unbound terminal reply unavailable");
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(eq(job), any(), eq(0)))
        .thenThrow(new AttemptOutcome.UnconfirmedCompletion("unknown", unavailable, () -> accepted))
        .thenReturn(false);
    if (settlement == UnboundSettlement.STOPPING) {
      doReturn(ReleaseRetries.Result.STOPPING)
          .when(writes)
          .deferGuardedOutcome(anyString(), any(Runnable.class));
    } else {
      recordOutcomeRetries();
    }

    jobTask.call();

    Assertions.assertFalse(bodyRan.get());
    verify(observabilityFacade, never()).saveExecution(any());
    verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(audit, never()).finishCanceledExecution(any(), any(), anyLong(), any());
    if (settlement == UnboundSettlement.STOPPING) {
      Assertions.assertTrue(outcomePending.isEmpty());
      Assertions.assertTrue(scenario.attempt().claimTimeoutForWatchdog());
    } else {
      Assertions.assertEquals(1, outcomePending.size());
      if (canceled) {
        lenient().when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.CANCELED);
        var read = when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L));
        if (settlement == UnboundSettlement.CANCELED_AFTER_READ_RETRY) {
          read.thenThrow(unavailable).thenReturn(true);
        } else {
          read.thenReturn(true);
        }
      }
      runOutcomeRetryOffWorker();
      if (settlement == UnboundSettlement.CANCELED_AFTER_READ_RETRY) {
        verify(jobStore, never()).releaseBusinessKeyHold(JOB_UUID, 7L);
        Assertions.assertEquals(1, outcomePending.size(), "Only the cancel read is pending");
        runOutcomeRetryOffWorker();
      }
      Assertions.assertTrue(outcomePending.isEmpty());
    }

    verify(lifecycleFacade, times(accepted || settlement == UnboundSettlement.STOPPING ? 1 : 2))
        .moveToDlqAndHandlePermanentFailure(eq(job), any(), eq(0));
    var executionId = ArgumentCaptor.forClass(UUID.class);
    verify(audit)
        .beginClaimExecution(
            executionId.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
    verify(audit, times(canceled ? 1 : 0))
        .finishCanceledExecution(executionId.getValue(), JOB_UUID, 7L, FIXED_NOW);
    verify(jobStore, times(canceled ? 1 : 0)).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, times(canceled ? 1 : 0)).recordJobCancellation(job);
    if (accepted) {
      verify(observabilityFacade)
          .saveExecution(
              argThat(
                  execution ->
                      execution.getId().equals(executionId.getValue())
                          && execution.getStatus() == ExecutionStatus.FAILED));
    } else {
      verify(observabilityFacade, never()).saveExecution(any());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void unboundArgumentDlqMoveThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // A cancel before the dead-letter move of a job with an unbound argument ends canceled,
    // not failed.
    JobEntity job = cancelScenario(true);
    JobPayload original = job.getPayload();
    job.setPayload(
        new JobPayload(
            original.target(),
            original.method(),
            original.methodDescriptor(),
            original.isStatic(),
            Arrays.asList((Object) null),
            List.of(0)));
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    jobTask.attach(cancelAttempt());
    List<ExecutionStatus> saved = savedExecutionStatuses();
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            eq(job), any(), nullable(Integer.class)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });

    jobTask.call();

    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(eq(job), any(), nullable(Integer.class));
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), saved);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
  }

  @Test
  void lastResortFailureThatLosesItsWriteToACancel_endsCanceled() throws Exception {
    // When failure handling fails and a cancel wins the last-resort failure write,
    // the attempt ends canceled and onFailure does not run.
    JobEntity job = cancelScenario(true);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    job.setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    jobTask.attach(cancelAttempt());
    RuntimeException original = new RuntimeException("original");
    failBody(() -> original);
    // Break failure handling before any write, so the last-resort path runs.
    when(validationFacade.shouldNotRetry(original))
        .thenThrow(new IllegalStateException("validation failed"));
    List<ExecutionStatus> saved = savedExecutionStatuses();
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(invocation -> status.get() == JobStatus.CANCELED);
    when(lifecycleFacade.completeFailure(
            eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class)))
        .thenAnswer(
            invocation -> {
              status.set(JobStatus.CANCELED);
              return false;
            });

    jobTask.call();

    verify(lifecycleFacade)
        .completeFailure(eq(job), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), saved);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(scope, never()).failure(any(), any(), anyInt());
    verify(scope).close();
    Assertions.assertNull(CallbackRecorder.context);
  }

  @ParameterizedTest(name = "atomicAudit={0}")
  @ValueSource(booleans = {true, false})
  void acknowledgedRetryPersistsFailedHistoryAndRecordsOneFailure(boolean atomicAudit)
      throws Exception {
    JobStore retryStore =
        atomicAudit
            ? mock(JobStore.class, withSettings().extraInterfaces(JobAuditStore.class))
            : jobStore;
    JobTask task = atomicAudit ? newJobTaskWithTimeoutHandler(null, retryStore) : jobTask;
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setAttempts(0);
    initJobTaskWithDefaultStubs(task, job);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    if (atomicAudit) {
      doAnswer(call -> retryStore.retryClaim(call.getArgument(1)))
          .when(lifecycleFacade)
          .retryClaim(eq(retryStore), any(ClaimRetry.class));
    }
    TracingCollector.ExecutionScope scope = mock(TracingCollector.ExecutionScope.class);
    when(observabilityFacade.startExecutionScope(job)).thenReturn(scope);
    task.attach(cancelAttempt());
    RuntimeException error = new IllegalStateException("retry me");
    failBody(() -> error);
    when(retryStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    when(errorSanitizer.sanitize(error)).thenReturn("safe retry failure");
    when(retryPolicy.shouldRetry(1, error)).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));
    JobExecutionEntity execution = JobExecutionEntity.start(JOB_UUID, 1, "node-1");
    UUID executionId = UUID.randomUUID();
    execution.setId(executionId);
    when(observabilityFacade.startExecution(JOB_UUID, 1, "node-1")).thenReturn(execution);
    AtomicReference<ClaimRetry> writtenRetry = new AtomicReference<>();
    AtomicReference<ExecutionStatus> statusAtWrite = new AtomicReference<>();
    AtomicReference<ExecutionStatus> observerStatusAtSave = new AtomicReference<>();
    if (!atomicAudit) {
      when(observabilityFacade.saveExecution(execution))
          .thenAnswer(
              invocation -> {
                observerStatusAtSave.set(
                    invocation.getArgument(0, JobExecutionEntity.class).getStatus());
                return execution;
              });
    }
    when(retryStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              writtenRetry.set(invocation.getArgument(0));
              statusAtWrite.set(execution.getStatus());
              return ClaimRetryResult.SCHEDULED;
            });

    task.call();

    Assertions.assertEquals(ExecutionStatus.RUNNING, statusAtWrite.get());
    Assertions.assertEquals(ExecutionStatus.FAILED, execution.getStatus());
    var history = writtenRetry.get().failedExecution();
    InOrder order = inOrder(retryStore, observabilityFacade, scope);
    order.verify(retryStore).retryClaim(retryRequest(7L, 0));
    JobExecutionEntity stored;
    if (atomicAudit) {
      Assertions.assertNotNull(history);
      Assertions.assertEquals(execution.getEndedAt(), history.endedAt());
      execution.markCanceled();
      stored = history.toEntity();
      verify(observabilityFacade, never()).saveExecution(any());
    } else {
      Assertions.assertNull(history);
      Assertions.assertEquals(ExecutionStatus.FAILED, observerStatusAtSave.get());
      order.verify(observabilityFacade).saveExecution(execution);
      verify(observabilityFacade, times(1)).saveExecution(any());
      stored = execution;
    }
    Assertions.assertEquals(ExecutionStatus.FAILED, stored.getStatus());
    Assertions.assertEquals(executionId, stored.getId());
    Assertions.assertEquals(JOB_UUID, stored.getJobId());
    Assertions.assertEquals(1, stored.getAttempt());
    Assertions.assertEquals("node-1", stored.getNodeId());
    Assertions.assertEquals(execution.getStartedAt(), stored.getStartedAt());
    Assertions.assertEquals(error.getClass().getName(), stored.getErrorClass());
    Assertions.assertEquals("safe retry failure", stored.getErrorMessage());
    order.verify(observabilityFacade).recordJobFailure(job, error, 1);
    order.verify(scope).failure(eq(error.getClass().getName()), any(), eq(1));
    verify(observabilityFacade, times(1)).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  @Test
  void canceledAfterFailedExecutionRecord_usesAttemptStartTime() throws Exception {
    // Cancellation before an execution record exists uses the attempt's original start time.
    JobEntity job = cancelScenario(false);
    Attempt attempt = cancelAttempt();
    attempt.requestUserCancel();
    jobTask.attach(attempt);
    when(observabilityFacade.startExecution(JOB_UUID, 1, "node-1"))
        .thenThrow(new IllegalStateException("execution write failed"));
    jobTask.call();
    verify(observabilityFacade).recordJobCancellation(job);
    Assertions.assertEquals(attempt.executionStartTime(), job.getExecutionStartTime());
  }

  @Test
  void graceStopOfACanceledJob_endsCanceledWithoutTheTimeoutPath() throws Exception {
    // A stop after a watchdog grace request ends canceled when another node cancelled the job.
    JobTimeoutHandler timeout = mock(JobTimeoutHandler.class);
    jobTask = newJobTaskWithTimeoutHandler(timeout);
    JobEntity job = cancelScenario(false);
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));

    jobTask.call();

    verifyCanceledExecution(job);
    verify(timeout, never()).processCooperativeTimeout(any());
  }

  @Test
  void nonRetryableFailureOfACanceledJob_endsCanceled() throws Exception {
    // A non-retryable failure that loses its failure write to a cancel ends canceled.
    JobEntity job = cancelScenario(false);
    CallbackRecorder.reset();
    SerializableBiConsumer<JobContext, Throwable> callback = CallbackRecorder::failure;
    job.setOnFailurePayload(JobPayloadFactory.fromLambda(callback));
    jobTask.attach(cancelAttempt());
    RuntimeException error = new IllegalStateException("do not retry");
    failBody(() -> error);
    when(validationFacade.shouldNotRetry(error)).thenReturn(true);

    jobTask.call();

    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade, atLeastOnce()).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.CANCELED, execution.getValue().getStatus());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertNull(CallbackRecorder.context);
  }

  @Test
  @SuppressWarnings("unchecked")
  void hardTimeoutThatFindsTheJobCanceledAfterTheWorkerEnded_endsCanceled() throws Exception {
    // The worker reads RUNNING and saves its execution FAILED. A cancel commits before the worker
    // ends, and the watchdog reads CANCELED after it. The watchdog finishes the cancel.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    interruptBody();
    recordSaves(
        race,
        status -> {
          if (status == ExecutionStatus.FAILED) race.cancel();
        });
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              jobTask.call();
              return Optional.of(storedRow(race.status().get()));
            });

    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertFalse(race.held().get(), "the key must not stay held");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  void hardTimeoutThatFindsTheJobCanceledWhileTheWorkerRuns_endsCanceled(boolean recordFails)
      throws Exception {
    // The interrupted worker saves its execution FAILED, then a cancel commits, then the watchdog
    // reads CANCELED while the worker still runs. The worker finishes the cancel when it ends,
    // with its interrupt cleared for the store calls and restored afterwards. A record that
    // throws still lets the release run.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    if (recordFails) {
      doThrow(new IllegalStateException("metrics down"))
          .when(observabilityFacade)
          .recordJobCancellation(job);
    }
    CountDownLatch interrupted = new CountDownLatch(1);
    CountDownLatch failedSaved = new CountDownLatch(1);
    CountDownLatch watchdogDone = new CountDownLatch(1);
    Future<?> future = mock(Future.class);
    when(future.cancel(anyBoolean()))
        .thenAnswer(
            invocation -> {
              interrupted.countDown();
              return true;
            });
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              awaitLatch(interrupted);
              Thread.currentThread().interrupt();
              throw new InterruptedException("watchdog interrupt");
            });
    List<Boolean> canceledSaveInterrupted = new ArrayList<>();
    recordSaves(
        race,
        status -> {
          if (status == ExecutionStatus.FAILED) {
            race.cancel();
            failedSaved.countDown();
            awaitLatch(watchdogDone);
          } else {
            canceledSaveInterrupted.add(Thread.currentThread().isInterrupted());
          }
        });
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              awaitLatch(failedSaved);
              return Optional.of(storedRow(race.status().get()));
            });
    ExecutorService watchdog = Executors.newSingleThreadExecutor();
    try {
      Future<?> watchdogRun =
          watchdog.submit(
              () -> {
                try {
                  runWatchdog(handler, attempt, future);
                } finally {
                  watchdogDone.countDown();
                }
                return null;
              });

      jobTask.call();
      Assertions.assertTrue(Thread.interrupted(), "the worker's interrupt must be restored");
      watchdogRun.get(10, TimeUnit.SECONDS);
    } finally {
      Thread.interrupted();
      watchdog.shutdownNow();
    }

    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    Assertions.assertEquals(List.of(false), canceledSaveInterrupted);
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    Assertions.assertFalse(race.held().get(), "the key must not stay held");
  }

  @Test
  void cancelAfterTheWorkerEndedBeforeTheWatchdogRead_releasesTheHold() throws Exception {
    // The worker ends while the row is RUNNING and releases nothing. A cancel then holds the key,
    // and the watchdog reads CANCELED. The watchdog releases the hold and finishes the cancel.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    interruptBody();
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              jobTask.call();
              race.cancel();
              return Optional.of(storedRow(JobStatus.CANCELED));
            });

    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    Assertions.assertFalse(race.held().get(), "the key must not stay held");
    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  @Test
  void cancelThatBeatsTheWatchdogsRetryWrite_releasesTheHold() throws Exception {
    // The watchdog reads RUNNING after the worker ended, then a cancel commits before its retry
    // write. The store reports the exact cancel and the watchdog finishes it.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    interruptBody();
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              jobTask.call();
              return Optional.of(storedRow(JobStatus.RUNNING));
            });
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return ClaimRetryResult.CANCELED_UNDER_CLAIM;
            });

    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    Assertions.assertFalse(race.held().get(), "the key must not stay held");
    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(jobStore).retryClaim(retryRequest(7L, 0));
  }

  @Test
  void cooperativeTimeoutHandedBackAndThenCanceled_releasesTheHold() throws Exception {
    // The worker's cooperative timeout fails on a store error, so it hands the timeout back to
    // the watchdog and ends. A cancel then holds the key, and the watchdog reads CANCELED.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    attempt.requestCancellation();
    failBody(() -> new CancellationRequestedException("grace stop"));
    recordSaves(race, status -> {});
    AtomicInteger reads = new AtomicInteger();
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              if (reads.getAndIncrement() == 0) throw new IllegalStateException("store down");
              return Optional.of(storedRow(race.status().get()));
            });

    jobTask.call();
    Assertions.assertTrue(attempt.isTimeoutHandedBack());
    race.cancel();
    FutureTask<Void> ended = new FutureTask<>(() -> null);
    ended.run();
    runWatchdog(handler, attempt, ended);

    Assertions.assertFalse(race.held().get(), "the key must not stay held");
    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
  }

  @Test
  void cancelTheWorkerAlreadyFinished_isNotFinishedAgainByTheWatchdog() throws Exception {
    // The cancel commits before the worker's read, so the worker ends the attempt canceled. The
    // watchdog then reads CANCELED and leaves the finished cancel alone.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              throw new InterruptedException("watchdog interrupt");
            });
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              jobTask.call();
              return Optional.of(storedRow(JobStatus.CANCELED));
            });

    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade, times(1)).recordJobCancellation(job);
    Assertions.assertFalse(race.held().get(), "the key must not stay held");
  }

  @Test
  @SuppressWarnings("unchecked")
  void hardTimeoutOfACanceledBodyThatStillRuns_leavesTheKeyHeldUntilTheBodyEnds() throws Exception {
    // A body that ignores both the stop request and the interrupt still runs when the watchdog
    // reads CANCELED. The key stays held, and the worker finishes the cancel when the body ends.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    CountDownLatch bodyRunning = new CountDownLatch(1);
    CountDownLatch bodyMayEnd = new CountDownLatch(1);
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              bodyRunning.countDown();
              awaitLatch(bodyMayEnd);
              throw new IllegalStateException("stopped late");
            });
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(invocation -> Optional.of(storedRow(JobStatus.CANCELED)));
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<Void> workerRun = worker.submit(jobTask);
      awaitLatch(bodyRunning);

      runWatchdog(handler, attempt, mock(Future.class));

      Assertions.assertTrue(race.held().get(), "the key stays held while the body runs");
      Assertions.assertEquals(List.of(), race.saved());
      verify(observabilityFacade, never()).recordJobCancellation(any());
      bodyMayEnd.countDown();
      workerRun.get(10, TimeUnit.SECONDS);
    } finally {
      worker.shutdownNow();
    }

    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade, times(1)).recordJobCancellation(job);
    Assertions.assertFalse(race.held().get(), "the worker releases the key when the body ends");
  }

  @Test
  void cancelFoundWhileSuccessFinalizationIsStuck_endsTheExecutionCanceled() throws Exception {
    // The body returned in time, but its success write is stuck on a store blip. A cancel commits.
    // The timeout passes and leaves the attempt to the worker. Its next write misses the claim, so
    // the execution ends CANCELED.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    jobTask.setTerminalRetryDelays(1, 2);
    succeedBody();
    CountDownLatch stuck = new CountDownLatch(1);
    when(lifecycleFacade.completeSuccess(
            any(), any(), any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class)))
        .thenAnswer(
            invocation -> {
              stuck.countDown();
              if (race.status().get() == JobStatus.CANCELED) return false;
              throw new RatchetTransientStoreException("busy");
            });
    recordSaves(race, status -> {});
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<Void> workerRun = worker.submit(jobTask);
      awaitLatch(stuck);
      race.cancel();

      runWatchdog(handler, attempt, new FutureTask<>(() -> null));

      workerRun.get(10, TimeUnit.SECONDS);
    } finally {
      worker.shutdownNow();
    }

    Assertions.assertFalse(attempt.isRevoked());
    Assertions.assertEquals(List.of(ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobSuccess(any(), anyLong());
    Assertions.assertFalse(race.held().get(), "the key must not stay held");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void watchdogPassDuringAtomicMissFinishesOnlyTheOwnedCancel(boolean exact) throws Exception {
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    retryAfterAnOrdinaryFailure();
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    AtomicInteger cancelReads = new AtomicInteger();
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              if (race.status().get() != JobStatus.CANCELED) return false;
              cancelReads.incrementAndGet();
              return exact;
            });
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(attempt.claimTimeoutForWatchdog());
              race.cancel();
              return exact ? ClaimRetryResult.CANCELED_UNDER_CLAIM : ClaimRetryResult.SUPERSEDED;
            });
    recordSaves(race, status -> {});

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    Assertions.assertEquals(0, cancelReads.get());
    Assertions.assertEquals(
        exact ? List.of(ExecutionStatus.CANCELED) : List.of(ExecutionStatus.FAILED), race.saved());
    verify(observabilityFacade, times(exact ? 1 : 0)).recordJobCancellation(job);
    Assertions.assertFalse(attempt.isTimeoutHandedBack());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void watchdogPassedTerminalMissRecheckClearsInterrupt() throws Exception {
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    retryAfterAnOrdinaryFailure();
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    AtomicReference<Boolean> recheckInterrupted = new AtomicReference<>();
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              if (race.status().get() != JobStatus.CANCELED) return false;
              recheckInterrupted.set(Thread.currentThread().isInterrupted());
              return true;
            });
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              watchdogClaimed.set(attempt.claimTimeoutForWatchdog());
              race.cancel();
              Thread.currentThread().interrupt();
              throw refusedValue();
            });
    when(lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, 0)).thenReturn(false);
    recordSaves(race, status -> {});

    try {
      jobTask.call();

      Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
      Assertions.assertEquals(Boolean.FALSE, recheckInterrupted.get());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
      Assertions.assertEquals(
          List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
      verify(observabilityFacade).recordJobCancellation(job);
      Assertions.assertFalse(attempt.isTimeoutHandedBack());
      verify(lifecycleFacade).completeFailure(job, JobStatus.RUNNING, false, 0);
      verify(lifecycleFacade, times(1))
          .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
      verify(lifecycleFacade, never())
          .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void watchdogUnknownRescheduleThenCancelDoesNotRecordInterruptedWorkerCancel() throws Exception {
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    recordSaves(race, status -> {});
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(false);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(invocation -> Optional.of(storedRow(race.status().get())));
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              race.status().set(JobStatus.PENDING);
              throw new IllegalStateException("committed then threw");
            });
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              runWatchdog(handler, attempt, mock(Future.class));
              race.cancel();
              throw new InterruptedException("watchdog interrupt");
            });

    jobTask.call();

    Assertions.assertTrue(attempt.isSuperseded());
    Assertions.assertFalse(race.saved().contains(ExecutionStatus.CANCELED));
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED), race.saved());
    verify(observabilityFacade, never()).recordJobCancellation(any());
    // The superseded worker and the cancel finish both release the hold. The first release deletes
    // it, so the second finds none and changes nothing.
    verify(jobStore, atLeastOnce()).releaseBusinessKeyHold(JOB_UUID, 7L);
    Assertions.assertFalse(race.held().get());
  }

  @Test
  void committedRetryWriteThatThrowsDoesNotRecordLaterPendingCancel() throws Exception {
    RuntimeException bodyFailure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw bodyFailure;
            });
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    when(retryPolicy.shouldRetry(3, bodyFailure)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ofSeconds(1));
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenAnswer(
            invocation -> {
              race.status().set(JobStatus.PENDING);
              throw new IllegalStateException("committed then threw");
            })
        // The repeated write misses because the uncertain write already ended this claim.
        .thenReturn(ClaimRetryResult.SUPERSEDED);

    jobTask.call();

    Assertions.assertEquals(JobStatus.PENDING, race.status().get());
    race.cancel();
    // The claim is over, so the watchdog has nothing to finish.
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    runWatchdog(realTimeoutHandler(), scenario.attempt(), new FutureTask<>(() -> null));
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertFalse(race.saved().contains(ExecutionStatus.CANCELED));
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  @Test
  void dlqWriteThatThrowsThenCancelRecordsTheCancel() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(false);
    AtomicReference<JobStatus> statusBeforeCancel = new AtomicReference<>();
    when(lifecycleFacade.completeFailure(scenario.job(), JobStatus.RUNNING, false, 2))
        .thenAnswer(
            invocation -> {
              statusBeforeCancel.set(race.status().get());
              race.cancel();
              throw new IllegalStateException("DLQ write did not commit");
            })
        .thenReturn(false);

    jobTask.call();

    Assertions.assertEquals(JobStatus.RUNNING, statusBeforeCancel.get());
    Assertions.assertEquals(JobStatus.CANCELED, race.status().get());
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(lifecycleFacade, times(2)).completeFailure(scenario.job(), JobStatus.RUNNING, false, 2);
    verify(observabilityFacade, times(1)).recordJobCancellation(scenario.job());
  }

  @Test
  void retryWriteThatRollsBackThenExactCancelRecordsCancellation() throws Exception {
    RuntimeException failure = new IllegalStateException("body");
    var scenario =
        hydratedClaimScenario(
            () -> {
              throw failure;
            });
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    when(retryPolicy.shouldRetry(3, failure)).thenReturn(true);
    when(retryPolicy.getDelay(3)).thenReturn(Duration.ofSeconds(1));
    when(jobStore.retryClaim(retryRequest(7L, 2)))
        .thenAnswer(
            invocation -> {
              // A rollback leaves this claim RUNNING, so the following cancel ends this attempt.
              race.cancel();
              throw new IllegalStateException("retry rolled back");
            })
        .thenReturn(ClaimRetryResult.CANCELED_UNDER_CLAIM);
    jobTask.call();
    Assertions.assertEquals(ExecutionStatus.CANCELED, scenario.execution().getStatus());
    verify(observabilityFacade).recordJobCancellation(scenario.job());
  }

  @Test
  @Timeout(10)
  void committedContinuationWriteThatThrowsDoesNotRecordLaterPendingCancel() throws Exception {
    var scenario = hydratedClaimScenario(() -> JobContext.current().requestContinuation());
    CancelRace race = cancelRace();
    recordSaves(race, status -> {});
    when(scenario.store().initState(eq(JOB_UUID), eq(CONTINUATION_NS), anyString(), eq(7L)))
        .thenReturn(StateWriteResult.UPDATED);
    when(jobStore.releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L))
        .thenAnswer(
            invocation -> {
              // The store takes the release only from RUNNING, so the next try misses.
              if (!race.status().compareAndSet(JobStatus.RUNNING, JobStatus.PENDING)) return false;
              throw new IllegalStateException("committed then threw");
            });

    jobTask.call();

    verify(jobStore, times(2)).releaseClaim(JOB_UUID, null, FIXED_NOW, 2, 7L);
    Assertions.assertEquals(JobStatus.PENDING, race.status().get());
    Assertions.assertTrue(scenario.attempt().isSuperseded());
    verifyNoChargedOutcome();
    race.cancel();
    // The second try proved that this claim had ended, so nothing is left for the watchdog.
    Assertions.assertFalse(scenario.attempt().isTimeoutHandedBack());
    runWatchdog(realTimeoutHandler(), scenario.attempt(), new FutureTask<>(() -> null));
    Assertions.assertEquals(ExecutionStatus.FAILED, scenario.execution().getStatus());
    Assertions.assertFalse(race.saved().contains(ExecutionStatus.CANCELED));
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  @Test
  void forcedFailureMissWithUnconfirmedCancel_handsTimeoutBack() throws Exception {
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    retryAfterAnOrdinaryFailure();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              race.cancel();
              throw refusedValue();
            });
    when(lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, 0)).thenReturn(false);
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              if (race.status().get() == JobStatus.CANCELED) {
                throw new IllegalStateException("store down");
              }
              return false;
            });
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(invocation -> Optional.of(storedRow(race.status().get())));

    jobTask.call();

    verify(lifecycleFacade).completeFailure(job, JobStatus.RUNNING, false, 0);
    Assertions.assertTrue(attempt.isTimeoutHandedBack());
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED), race.saved());
    doReturn(true).when(jobStore).wasCanceledUnderClaim(JOB_UUID, 7L);
    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
  }

  @Test
  void forcedFailureMissAfterWatchdogPassed_workerRechecksCancel() throws Exception {
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    retryAfterAnOrdinaryFailure();
    AtomicReference<Boolean> watchdogClaimed = new AtomicReference<>();
    when(jobStore.retryClaim(retryRequest(7L, 0)))
        .thenAnswer(
            invocation -> {
              boolean claimed = attempt.claimTimeoutForWatchdog();
              watchdogClaimed.set(claimed);
              Assertions.assertFalse(claimed);
              race.cancel();
              throw refusedValue();
            });
    when(lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, 0)).thenReturn(false);
    AtomicInteger cancelReads = new AtomicInteger();
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              if (race.status().get() != JobStatus.CANCELED) return false;
              if (cancelReads.getAndIncrement() == 0) throw new IllegalStateException("store down");
              return true;
            });
    recordSaves(race, status -> {});

    jobTask.call();

    Assertions.assertEquals(Boolean.FALSE, watchdogClaimed.get());
    Assertions.assertEquals(2, cancelReads.get());
    verify(lifecycleFacade).completeFailure(job, JobStatus.RUNNING, false, 0);
    Assertions.assertEquals(
        List.of(ExecutionStatus.FAILED, ExecutionStatus.CANCELED), race.saved());
    verify(observabilityFacade).recordJobCancellation(job);
    Assertions.assertFalse(attempt.isTimeoutHandedBack());
    verify(lifecycleFacade, never())
        .completeTimeoutFailure(any(), any(), anyBoolean(), any(), any());
  }

  @Test
  void supersededFailureHandlingErrorWithUnconfirmedCancel_handsTimeoutBack() throws Exception {
    JobEntity job = cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    failBody(() -> new IllegalStateException("body failed"));
    when(lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, 0))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return false;
            });
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              if (race.status().get() == JobStatus.CANCELED) {
                throw new IllegalStateException("store down");
              }
              return false;
            });
    doThrow(new IllegalStateException("observer failed"))
        .when(observabilityFacade)
        .recordJobFailure(eq(job), any(), eq(1));
    recordSaves(race, status -> {});

    jobTask.call();

    Assertions.assertTrue(attempt.isSuperseded());
    Assertions.assertTrue(attempt.isTimeoutHandedBack());
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED), race.saved());
    verify(observabilityFacade).recordJobFailure(eq(job), any(), eq(1));
    verify(observabilityFacade, never()).recordJobCancellation(any());
    verify(lifecycleFacade).completeFailure(job, JobStatus.RUNNING, false, 0);
  }

  @Test
  void retryWrittenAndThenCanceledFromPending_keepsTheExecutionFailed() throws Exception {
    // The worker's retry write commits, so this attempt failed. A later cancel of the PENDING job
    // is not this attempt's cancel. The worker keeps the timeout, so the watchdog skips the store.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    cancelScenario(true);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    retryAfterAnOrdinaryFailure();
    when(jobStore.retryClaim(retryRequest(7L, 0))).thenReturn(ClaimRetryResult.SCHEDULED);
    recordSaves(race, status -> {});

    jobTask.call();
    Assertions.assertFalse(attempt.isTimeoutHandedBack());
    race.status().set(JobStatus.CANCELED);
    // Even an exact answer must stay unread: the worker kept the timeout, so the watchdog
    // skips the store.
    lenient().doReturn(true).when(jobStore).wasCanceledUnderClaim(JOB_UUID, 7L);
    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    verify(jobStore, never()).findById(JOB_UUID);
    Assertions.assertEquals(List.of(ExecutionStatus.FAILED), race.saved());
    verify(observabilityFacade, never()).recordJobCancellation(any());
  }

  private enum NoChargeReleaseSite {
    TRANSIENT_PERMIT,
    SUPERSEDED_PERMIT,
    OPEN_CIRCUIT,
    UPGRADE,
    BATCH_CHECK
  }

  @ParameterizedTest
  @EnumSource(NoChargeReleaseSite.class)
  void noChargeReleaseWrittenAndThenCanceledFromPending_recordsNoCancel(NoChargeReleaseSite site)
      throws Exception {
    assertNoChargeReleaseThenCanceled(site, true);
  }

  @Test
  void noChargeReleaseAfterUncertainPermitAcquireThenCanceled_recordsNothing() throws Exception {
    assertNoChargeReleaseThenCanceled(NoChargeReleaseSite.TRANSIENT_PERMIT, false);
  }

  private void assertNoChargeReleaseThenCanceled(NoChargeReleaseSite site, boolean released)
      throws Exception {
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true, 2);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    if (site == NoChargeReleaseSite.UPGRADE || site == NoChargeReleaseSite.BATCH_CHECK) {
      // These gates return before service availability is checked.
      lenient().when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    }
    switch (site) {
      case TRANSIENT_PERMIT, SUPERSEDED_PERMIT -> {
        job.setResourceName("gpu");
        if (site == NoChargeReleaseSite.TRANSIENT_PERMIT) {
          when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
              .thenThrow(new RatchetTransientStoreException("acquire deadlock"));
        } else {
          when(resourcePermitService.tryAcquire("gpu", JOB_UUID, 7L, "node-1"))
              .thenReturn(AcquireResult.SUPERSEDED);
        }
        when(resourcePermitService.getRetryDelay("gpu")).thenReturn(250);
      }
      case OPEN_CIRCUIT -> {
        failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
        when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofSeconds(1));
      }
      case UPGRADE -> {
        job = spy(job);
        jobTask.init(job);
        UnsupportedEnvelopeVersionException skew = new UnsupportedEnvelopeVersionException(2, 1);
        doThrow(skew).when(job).getSignalPayload();
        when(errorSanitizer.sanitize(skew)).thenReturn("sanitized skew");
      }
      case BATCH_CHECK -> {
        UUID parentId = UUID.randomUUID();
        job.setJobType(JobExecutionType.BATCH_CHILD);
        job.setDependsOn(parentId);
        IllegalStateException unavailable = new IllegalStateException("parent unavailable");
        when(jobStore.getJobStatus(parentId)).thenThrow(unavailable);
        when(errorSanitizer.sanitize(unavailable)).thenReturn("sanitized parent failure");
      }
    }
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), anyInt(), eq(7L)))
        .thenReturn(released);
    recordSaves(race, status -> {});
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(invocation -> Optional.of(storedRow(race.status().get())));

    jobTask.call();
    race.status().set(JobStatus.CANCELED);
    runWatchdog(handler, attempt, new FutureTask<>(() -> null));

    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L));
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    if (released || site == NoChargeReleaseSite.TRANSIENT_PERMIT) {
      verify(observabilityFacade, never()).recordJobCancellation(any());
      Assertions.assertFalse(race.saved().contains(ExecutionStatus.CANCELED));
    } else {
      verify(observabilityFacade).recordJobCancellation(job);
    }
    Assertions.assertEquals(
        site == NoChargeReleaseSite.OPEN_CIRCUIT ? List.of(ExecutionStatus.FAILED) : List.of(),
        race.saved());
  }

  @Test
  void watchdogInterruptOfARunningBody_endsTheCancelOnceEndToEnd() throws Exception {
    // A real FutureTask runs the worker, and a cancel commits while the body runs. The watchdog
    // cancels the future, which interrupts the body, and reads CANCELED. Whichever side ends
    // last finishes the cancel, once.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = cancelScenario(true);
    job.setPayload(
        new JobPayload(
            JobTaskTest.class.getName(),
            "waitForTheWatchdog",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    succeedBody();
    // The watchdog reads only after the worker saved, so its interrupt marker is still set.
    CountDownLatch workerSaved = new CountDownLatch(1);
    recordSaves(race, status -> workerSaved.countDown());
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              awaitLatch(workerSaved);
              return Optional.of(storedRow(race.status().get()));
            });
    CountDownLatch entered = new CountDownLatch(1);
    BODY_ENTERED.set(entered);
    FutureTask<Void> future = new FutureTask<>(jobTask);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      worker.execute(future);
      awaitLatch(entered);
      race.cancel();

      runWatchdog(handler, attempt, future);

      Assertions.assertTrue(future.isCancelled());
    } finally {
      worker.shutdown();
      Assertions.assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
      BODY_ENTERED.set(null);
    }

    Assertions.assertEquals(ExecutionStatus.CANCELED, race.saved().get(race.saved().size() - 1));
    Assertions.assertEquals(1, Collections.frequency(race.saved(), ExecutionStatus.CANCELED));
    verify(observabilityFacade).recordJobCancellation(job);
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    Assertions.assertFalse(race.held().get(), "the key must not stay held");
  }

  @Test
  @SuppressWarnings("unchecked")
  void watchdogThatReleasedBeforeTheWorkerStarted_leavesTheLateWorkerToEndCanceled()
      throws Exception {
    // The watchdog finds the cancel before any worker starts, so it releases the hold. A late
    // worker can no longer start the body, reads CANCELED, and records the cancel once.
    JobTimeoutHandler handler = realTimeoutHandler();
    jobTask = newJobTaskWithTimeoutHandler(handler);
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setBusinessKey("held");
    initJobTaskWithDefaultStubs(job);
    CancelRace race = cancelRace();
    Attempt attempt = cancelAttempt();
    jobTask.attach(attempt);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(invocation -> Optional.of(storedRow(race.status().get())));
    race.cancel();

    runWatchdog(handler, attempt, new FutureTask<>(() -> null));
    Assertions.assertFalse(race.held().get(), "the watchdog releases the hold");
    Assertions.assertFalse(attempt.markBodyStarted(), "no body may start after the release");

    jobTask.call();

    verify(resilienceStrategy, never()).execute(anyString(), any(), any(Callable.class));
    verify(observabilityFacade, times(1)).recordJobCancellation(job);
    verify(observabilityFacade, never()).saveExecution(any());
  }

  /** The body fails with an ordinary error, and its first retry is allowed. */
  private void retryAfterAnOrdinaryFailure() throws Exception {
    failBody(() -> new IllegalStateException("boom"));
    when(retryPolicy.shouldRetry(eq(1), any())).thenReturn(true);
    when(retryPolicy.getDelay(1)).thenReturn(Duration.ofSeconds(5));
  }

  /**
   * The store side of a cancel race: the job's status, the key hold that a running cancel takes and
   * a release with claim sequence 7 removes, and the status of each saved execution.
   */
  private record CancelRace(
      AtomicReference<JobStatus> status,
      AtomicBoolean held,
      AtomicBoolean exactCancel,
      List<ExecutionStatus> saved) {
    void cancel() {
      exactCancel.set(status.get() == JobStatus.RUNNING);
      // Take the hold before a worker can see the cancel and release it.
      held.set(exactCancel.get());
      status.set(JobStatus.CANCELED);
    }
  }

  private CancelRace cancelRace() {
    CancelRace race =
        new CancelRace(
            new AtomicReference<>(JobStatus.RUNNING),
            new AtomicBoolean(),
            new AtomicBoolean(),
            new ArrayList<>());
    lenient().when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> race.status().get());
    lenient()
        .when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> race.status().get() == JobStatus.CANCELED && race.exactCancel().get());
    lenient()
        .when(jobStore.releaseBusinessKeyHold(JOB_UUID, 7L))
        .thenAnswer(invocation -> race.held().getAndSet(false));
    return race;
  }

  private void recordSaves(CancelRace race, Consumer<ExecutionStatus> onSave) {
    // Pre-execution releases legitimately save no execution; still capture an unexpected save.
    lenient()
        .when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              race.saved().add(execution.getStatus());
              onSave.accept(execution.getStatus());
              return execution;
            });
  }

  /** The body throws the interrupt that the watchdog gives a running body. */
  @SuppressWarnings("unchecked")
  private void interruptBody() throws Exception {
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            invocation -> {
              throw new InterruptedException("watchdog interrupt");
            });
  }

  private static void runWatchdog(JobTimeoutHandler handler, Attempt attempt, Future<?> future)
      throws Exception {
    runWatchdog(handler, attempt, future, null);
  }

  private static void runWatchdog(
      JobTimeoutHandler handler, Attempt attempt, Future<?> future, AttemptWrites writes)
      throws Exception {
    Method hardTimeout =
        JobTimeoutHandler.class.getDeclaredMethod(
            "handleHardTimeoutById", Attempt.class, Future.class, AttemptWrites.class);
    hardTimeout.setAccessible(true);
    hardTimeout.invoke(handler, attempt, future, writes);
  }

  /** Waits like a store call that ignores interrupts, and keeps the caller's interrupt. */
  private static void awaitLatch(CountDownLatch latch) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    boolean interrupted = false;
    try {
      while (true) {
        try {
          Assertions.assertTrue(
              latch.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS),
              "timed out waiting for the race");
          return;
        } catch (InterruptedException ignored) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  /** A real timeout handler over the store mock, whose transition wrapper runs the transition. */
  private JobTimeoutHandler realTimeoutHandler() {
    return realTimeoutHandler(new DefaultRetryPolicy(), null);
  }

  private JobTimeoutHandler realTimeoutHandler(RetryPolicy policy, InternalEventPublisher events) {
    return realTimeoutHandler(policy, events, jobStore);
  }

  @SuppressWarnings("unchecked")
  private JobTimeoutHandler realTimeoutHandler(
      RetryPolicy policy, InternalEventPublisher events, JobStore timeoutRetries) {
    lenient()
        .when(lifecycleFacade.handleTimeoutTransition(any(), anyBoolean(), any(Supplier.class)))
        .thenAnswer(
            invocation ->
                ((Optional<?>) invocation.getArgument(2, Supplier.class).get()).isPresent());
    return new JobTimeoutHandler(
        action -> AfterCommitRegistrar.Result.NO_ACTIVE_TRANSACTION,
        jobStore,
        timeoutRetries,
        jobStore,
        lifecycleFacade,
        80,
        60L,
        FIXED_CLOCK,
        events,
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

  /** Records each saved execution's status at the moment it is saved. */
  private List<ExecutionStatus> savedExecutionStatuses() {
    List<ExecutionStatus> statuses = new ArrayList<>();
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              statuses.add(execution.getStatus());
              return execution;
            });
    return statuses;
  }

  private JobEntity storedRow(JobStatus status) {
    JobEntity row = createTestJob();
    row.setStatus(status);
    row.setClaimSeq(7L);
    row.setBusinessKey("held");
    return row;
  }

  private Attempt cancelAttempt() {
    return new Attempt(
        JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW.minusSeconds(10), 0, 7L, "node-1");
  }

  private JobEntity cancelScenario(boolean keyed) {
    return cancelScenario(keyed, 0);
  }

  private JobEntity cancelScenario(boolean keyed, int attempts) {
    JobEntity job = createTestJob();
    job.setClaimSeq(7L);
    job.setAttempts(attempts);
    if (keyed) job.setBusinessKey("held");
    initJobTaskWithDefaultStubs(job);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING, JobStatus.CANCELED);
    lenient().when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    return job;
  }

  @SuppressWarnings("unchecked")
  private void failBody(Supplier<RuntimeException> failure) throws Exception {
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(
            inv -> {
              throw failure.get();
            });
  }

  @SuppressWarnings("unchecked")
  private void succeedBody() throws Exception {
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(inv -> inv.<Callable<?>>getArgument(2).call());
  }

  private void verifyCanceledExecution(JobEntity job) {
    ArgumentCaptor<JobExecutionEntity> execution =
        ArgumentCaptor.forClass(JobExecutionEntity.class);
    verify(observabilityFacade).saveExecution(execution.capture());
    Assertions.assertEquals(ExecutionStatus.CANCELED, execution.getValue().getStatus());
    verify(observabilityFacade).recordJobCancellation(job);
  }

  // ---- Claims of jobs that fail before their body starts ----

  /** Its first use fails with ExceptionInInitializerError, every later one with a linkage error. */
  public static class BrokenInitializer {
    static final int PORT = Integer.parseInt("not a number");

    public static void run() {}
  }

  private enum LoadFailure {
    TRANSIENT,
    OTHER,
    MISSING_ROW,
    LINKAGE_ERROR,
    MEMORY,
    WRAPPED_MEMORY
  }

  /**
   * Binds the worker to a claim only, so it has to load the row. The attempt count read with the
   * claim is 2 and the job has no retries left to spend.
   */
  private JobEntity bindClaimedRow(JobLoggerFactory loggerFactory) {
    JobEntity job = createTestJob();
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("node-1");
    job.setClaimSeq(7L);
    job.setAttempts(2);
    job.setMaxRetries(0);
    jobTask = newJobTaskWithTimeoutHandler(null, jobStore, loggerFactory);
    jobTask.initFromClaim(attemptFenceClaim());
    jobTask.attach(
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1"));
    lenient().when(jobStore.findById(JOB_UUID)).thenReturn(Optional.of(job));
    lenient().when(nodeIdProvider.getNodeId()).thenReturn("node-1");
    lenient()
        .when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong()))
        .thenReturn(true);
    return job;
  }

  private JobEntity bindClaimedRow() {
    return bindClaimedRow(context -> noopLogger());
  }

  /** Runs refused claim releases and outcome writes through the real background drain. */
  private void useBackgroundRetries() {
    lenient()
        .doCallRealMethod()
        .when(writes)
        .handOffClaim(any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any());
    recordOutcomeRetries();
  }

  private void verifyClaimGivenBackUncharged(String reason) {
    verify(jobStore).releaseClaim(JOB_UUID, reason, FIXED_NOW.plusSeconds(30), 2, 7L);
    verifyNoChargedOutcome();
    verifyNoAttemptRecorded();
    Assertions.assertNull(JobContext.currentOrNull());
  }

  private void verifyNoChargedOutcome() {
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verify(lifecycleFacade, never())
        .moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unreadableClaimKeepsFirstDatabaseTimeEvenAfterWatchdogTakeover(boolean later) {
    JobEntity row = bindClaimedRow();
    Instant first = later ? STORE_NOW.minusSeconds(50) : STORE_NOW;
    if (later) row.setTargetMissingSince(first);
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            call -> {
              if (later) attempt.claimTimeoutForWatchdog();
              throw new IllegalArgumentException("bad payload");
            });
    when(jobStore.findMetadataById(JOB_UUID)).thenReturn(Optional.of(JobMetadata.copyOf(row)));
    when(jobStore.getDatabaseTime()).thenReturn(STORE_NOW);
    when(jobStore.releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any()))
        .thenReturn(true);
    when(errorSanitizer.sanitize(any(IllegalStateException.class)))
        .thenAnswer(call -> call.getArgument(0, Throwable.class).getMessage());

    jobTask.call();

    Assertions.assertEquals(later, attempt.isRevoked());
    verify(jobStore)
        .releaseClaimForMissingTarget(
            eq(JOB_UUID),
            eq("The stored data of this job cannot be read"),
            argThat(
                next ->
                    !next.isBefore(FIXED_NOW.plusSeconds(30))
                        && !next.isAfter(FIXED_NOW.plusSeconds(40))),
            eq(2),
            eq(7L),
            eq(first));
    verifyNoChargedOutcome();
    verifyNoAttemptRecorded();
  }

  @ParameterizedTest
  @ValueSource(longs = {3600, 0})
  void unreadableClaimEndsWithMasterAndReadableFailure(long grace) {
    options =
        RatchetOptions.builder()
            .execution(execution -> execution.missingTargetGraceSeconds(grace))
            .build();
    JobEntity row = bindClaimedRow();
    UUID master = UUID.randomUUID();
    row.setRecurringMasterId(master);
    if (grace > 0) {
      row.setTargetMissingSince(STORE_NOW.minusSeconds(grace));
      when(jobStore.getDatabaseTime()).thenReturn(STORE_NOW);
    }
    var cause = new IllegalArgumentException("bad payload");
    when(jobStore.findById(JOB_UUID)).thenThrow(cause);
    when(jobStore.findMetadataById(JOB_UUID)).thenReturn(Optional.of(JobMetadata.copyOf(row)));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), eq(2))).thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            argThat(job -> master.equals(job.getRecurringMasterId()) && job.getClaimSeq() == 7L),
            argThat(
                error ->
                    error instanceof IllegalStateException
                        && error.getCause() == cause
                        && "The stored data of this job cannot be read".equals(error.getMessage())),
            eq(2));
    verifyNotHandedBack();
  }

  @Test
  void unreadableMetadataEndsTheClaimWithoutWaiting() {
    bindClaimedRow();
    when(jobStore.findById(JOB_UUID)).thenThrow(new IllegalArgumentException("bad payload"));
    when(jobStore.findMetadataById(JOB_UUID)).thenThrow(new IllegalArgumentException("bad status"));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), eq(2))).thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(any(), any(IllegalStateException.class), eq(2));
    verifyNotHandedBack();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void transientMetadataOrClockFailureGivesBackPlainClaim(boolean clock) {
    JobEntity row = bindClaimedRow();
    when(jobStore.findById(JOB_UUID)).thenThrow(new IllegalArgumentException("bad payload"));
    var failure = new RatchetTransientStoreException("down");
    if (clock) {
      when(jobStore.findMetadataById(JOB_UUID)).thenReturn(Optional.of(JobMetadata.copyOf(row)));
      when(jobStore.getDatabaseTime()).thenThrow(failure);
    } else {
      when(jobStore.findMetadataById(JOB_UUID)).thenThrow(failure);
    }

    jobTask.call();

    verifyClaimGivenBackUncharged(failure.getClass().getName());
  }

  @Test
  void memoryErrorDuringMetadataReadPropagatesAfterGivingBackClaim() {
    bindClaimedRow();
    when(jobStore.findById(JOB_UUID)).thenThrow(new IllegalArgumentException("bad payload"));
    var memory = new OutOfMemoryError("heap");
    when(jobStore.findMetadataById(JOB_UUID)).thenThrow(memory);

    Assertions.assertSame(memory, Assertions.assertThrows(OutOfMemoryError.class, jobTask::call));
    verifyClaimGivenBackUncharged(OutOfMemoryError.class.getName());
  }

  @Test
  void keyOutageDuringLoadGivesBackPlainClaim() {
    bindClaimedRow();
    when(jobStore.findById(JOB_UUID)).thenThrow(new KeyProviderUnavailableException("down"));

    jobTask.call();

    verifyClaimGivenBackUncharged(KeyProviderUnavailableException.class.getName());
    verify(jobStore, never()).findMetadataById(any());
  }

  @ParameterizedTest
  @EnumSource(LoadFailure.class)
  void failedLoadGivesTheClaimBackUncharged(LoadFailure kind) {
    bindClaimedRow();
    var memory = new OutOfMemoryError("heap");
    Throwable failure =
        switch (kind) {
          case TRANSIENT -> new RatchetTransientStoreException("connection reset");
          case OTHER, MISSING_ROW -> new IllegalStateException("cannot map the row");
          case LINKAGE_ERROR -> new NoClassDefFoundError("driver/Type");
          case MEMORY -> memory;
          case WRAPPED_MEMORY -> new IllegalStateException("read failed", memory);
        };
    var load = when(jobStore.findById(JOB_UUID));
    if (kind == LoadFailure.MISSING_ROW) load.thenReturn(Optional.empty());
    else load.thenThrow(failure);

    if (kind == LoadFailure.MEMORY || kind == LoadFailure.WRAPPED_MEMORY) {
      Assertions.assertSame(
          memory, Assertions.assertThrows(OutOfMemoryError.class, () -> jobTask.call()));
    } else {
      Assertions.assertDoesNotThrow(() -> jobTask.call());
    }

    verifyClaimGivenBackUncharged(failure.getClass().getName());
  }

  @Test
  void memoryErrorWhileLoadingIsReportedEvenWhenTheReleaseFails() {
    bindClaimedRow();
    useBackgroundRetries();
    var memory = new OutOfMemoryError("heap");
    when(jobStore.findById(JOB_UUID)).thenThrow(memory);
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong()))
        .thenThrow(new NoClassDefFoundError("driver/Type"));

    Assertions.assertSame(
        memory, Assertions.assertThrows(OutOfMemoryError.class, () -> jobTask.call()));

    verify(jobStore, times(JobTask.TRANSIENT_STORE_TRIES))
        .releaseClaim(JOB_UUID, OutOfMemoryError.class.getName(), FIXED_NOW.plusSeconds(30), 2, 7L);
    Assertions.assertEquals(1, outcomePending.size(), "The release is retried in the background");
    verifyNoChargedOutcome();
  }

  @ParameterizedTest
  @ValueSource(classes = {IllegalStateException.class, NoClassDefFoundError.class})
  @Timeout(10)
  void claimIsGivenBackInTheBackgroundWhenTheStoreRejectsEveryRelease(
      Class<? extends Throwable> failure) throws Exception {
    bindClaimedRow();
    useBackgroundRetries();
    when(jobStore.findById(JOB_UUID)).thenThrow(new RatchetTransientStoreException("down"));
    AtomicInteger releases = new AtomicInteger();
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong()))
        .thenAnswer(
            invocation -> {
              // Three quick tries on the worker and two background tries fail.
              if (releases.incrementAndGet() <= JobTask.TRANSIENT_STORE_TRIES + 2) {
                throw failure.getConstructor(String.class).newInstance("store write failed");
              }
              return true;
            });

    jobTask.call();

    for (int retry = 1; retry <= 3; retry++) {
      Assertions.assertEquals(1, outcomePending.size(), "before background try " + retry);
      runOutcomeRetryOffWorker();
    }
    Assertions.assertTrue(outcomePending.isEmpty());
    verify(jobStore, times(JobTask.TRANSIENT_STORE_TRIES + 3))
        .releaseClaim(
            JOB_UUID,
            RatchetTransientStoreException.class.getName(),
            FIXED_NOW.plusSeconds(30),
            2,
            7L);
    verifyNoChargedOutcome();
  }

  private enum StepBeforeHistory {
    LOGGER,
    PERMIT_TRACKING,
    STATUS_READ
  }

  private void failStep(StepBeforeHistory step, RuntimeException failure) {
    JobEntity job =
        bindClaimedRow(
            context -> {
              if (step == StepBeforeHistory.LOGGER) throw failure;
              return noopLogger();
            });
    if (step == StepBeforeHistory.PERMIT_TRACKING) {
      job.setResourceName("gpu");
      when(resourcePermitService.trackPermitUse("gpu", JOB_UUID, 7L)).thenThrow(failure);
    } else if (step == StepBeforeHistory.STATUS_READ) {
      when(jobStore.getJobStatus(JOB_UUID)).thenThrow(failure);
    }
  }

  @ParameterizedTest
  @EnumSource(StepBeforeHistory.class)
  void transientFailureBeforeHistoryGivesTheClaimBackUncharged(StepBeforeHistory step) {
    failStep(step, new RatchetTransientStoreException("connection reset"));

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    verifyClaimGivenBackUncharged(RatchetTransientStoreException.class.getName());
  }

  @ParameterizedTest
  @EnumSource(StepBeforeHistory.class)
  void otherFailureBeforeHistoryUsesTheRetryPolicy(StepBeforeHistory step) {
    var failure = new IllegalStateException("broken step");
    failStep(step, failure);
    verifyRetryPolicyDecides(failure);
  }

  @Test
  void brokenTargetClassUsesTheRetryPolicy() {
    bindClaimedRow()
        .setPayload(
            new JobPayload(BrokenInitializer.class.getName(), "run", "()V", true, List.of(), null));
    verifyRetryPolicyDecides(null);
  }

  private void verifyRetryPolicyDecides(@Nullable Throwable failure) {
    jobStore.findById(JOB_UUID).orElseThrow().setMaxRetries(3);
    when(retryPolicy.shouldRetry(eq(3), failure == null ? any(LinkageError.class) : same(failure)))
        .thenReturn(true);
    when(retryPolicy.getDelay(anyInt())).thenReturn(Duration.ofSeconds(1));
    when(jobStore.retryClaim(any(ClaimRetry.class))).thenReturn(ClaimRetryResult.SCHEDULED);

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    ArgumentCaptor<ClaimRetry> retry = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobStore).retryClaim(retry.capture());
    Assertions.assertEquals(7L, retry.getValue().claimSeq());
    Assertions.assertEquals(2, retry.getValue().expectedAttempts());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verifyNoAttemptRecorded();
    Assertions.assertNull(JobContext.currentOrNull());
  }

  private ClaimExecutionAuditStore trackHistory() {
    return trackHistory(call -> true);
  }

  private ClaimExecutionAuditStore trackHistory(Answer<Boolean> start) {
    var audit = mock(ClaimExecutionAuditStore.class);
    lenient()
        .when(jobStore.capability(ClaimExecutionAuditStore.class))
        .thenReturn(Optional.of(audit));
    when(audit.beginClaimExecution(any(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW)))
        .thenAnswer(start);
    return audit;
  }

  @ParameterizedTest(name = "trackedHistory={0}")
  @ValueSource(booleans = {false, true})
  void transientHistoryStartFailureGivesTheClaimBackUncharged(boolean trackedHistory)
      throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    continuationScenario(() -> bodyRan.set(true), 2);
    var failure = new RatchetTransientStoreException("the database is read-only");
    String error = failure.getClass().getName();
    Instant due = FIXED_NOW.plusSeconds(30);
    Answer<Boolean> refused =
        call -> {
          throw failure;
        };
    var audit = trackedHistory ? trackHistory(refused) : null;
    if (trackedHistory) {
      when(audit.releaseClaimWithFailedExecution(any(), any(), any(), anyInt(), anyLong()))
          .thenReturn(true);
    } else {
      when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
          .thenThrow(failure);
      when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong())).thenReturn(true);
    }

    jobTask.call();

    Assertions.assertFalse(bodyRan.get());
    if (trackedHistory) {
      // The refusal could be a lost reply, so an existing row is closed with the release.
      var ids = ArgumentCaptor.forClass(UUID.class);
      verify(audit, times(JobTask.TRANSIENT_STORE_TRIES))
          .beginClaimExecution(
              ids.capture(), eq(JOB_UUID), eq(7L), eq("node-1"), eq(1), eq(FIXED_NOW));
      Assertions.assertEquals(1, ids.getAllValues().stream().distinct().count());
      var history = ArgumentCaptor.forClass(FailedExecution.class);
      verify(audit)
          .releaseClaimWithFailedExecution(history.capture(), eq(error), eq(due), eq(0), eq(7L));
      assertExistingClaimFailure(history.getValue(), ids.getValue());
      Assertions.assertEquals(error, history.getValue().errorClass());
      verifyNoMoreInteractions(audit);
    } else {
      verify(jobStore).releaseClaim(JOB_UUID, error, due, 0, 7L);
    }
    verifyNoChargedOutcome();
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(observabilityFacade, never()).publishEvent(any());
  }

  @Test
  void interruptedHistoryStartGivesTheClaimBackUnchargedAndRestoresTheInterrupt() throws Exception {
    continuationScenario(() -> {}, 2);
    var audit =
        trackHistory(
            call -> {
              Thread.currentThread().interrupt();
              throw new RatchetTransientStoreException("the database is read-only");
            });
    AtomicBoolean interruptedWrite = new AtomicBoolean();
    when(audit.releaseClaimWithFailedExecution(any(), any(), any(), anyInt(), anyLong()))
        .thenAnswer(
            call -> {
              interruptedWrite.set(Thread.currentThread().isInterrupted());
              return true;
            });

    try {
      jobTask.call();
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }

    verify(audit)
        .releaseClaimWithFailedExecution(
            any(), any(), eq(FIXED_NOW.plusSeconds(30)), eq(0), eq(7L));
    Assertions.assertFalse(interruptedWrite.get());
    verifyNoChargedOutcome();
  }

  @ParameterizedTest(name = "shutdown={0}")
  @ValueSource(booleans = {false, true})
  void historyStartFailureReleasesNothingAfterTheWatchdogOrShutdownTookTheJob(boolean shutdown)
      throws Exception {
    var scenario = continuationScenario(() -> {}, 2);
    var gate = new FinalizationAdmission();
    scenario.attempt().bindFinalizationAdmission(gate);
    var audit =
        trackHistory(
            call -> {
              if (shutdown) gate.close();
              else scenario.attempt().claimTimeoutForWatchdog();
              throw new RatchetTransientStoreException("the database is read-only");
            });

    jobTask.call();

    // The watchdog writes the timeout, and a release that lands first would hide it. Shutdown
    // resets the claims of the node itself.
    verify(audit, never())
        .releaseClaimWithFailedExecution(any(), any(), any(), anyInt(), anyLong());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verifyNoChargedOutcome();
  }

  @ParameterizedTest(name = "trackedHistory={0}")
  @ValueSource(booleans = {false, true})
  @Timeout(10)
  void openCircuitReleaseThatThrowsIsRetriedUntilItLands(boolean trackedHistory) throws Exception {
    continuationScenario(() -> {}, 2);
    failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    useBackgroundRetries();
    AtomicInteger releases = new AtomicInteger();
    Answer<Boolean> release =
        invocation -> {
          if (releases.incrementAndGet() <= JobTask.TRANSIENT_STORE_TRIES + 1) {
            throw new IllegalStateException("release rejected");
          }
          return true;
        };
    Instant due = FIXED_NOW.plusMillis(250);
    var audit = trackedHistory ? trackHistory() : null;
    if (trackedHistory) {
      when(audit.releaseClaimWithFailedExecution(any(), anyString(), eq(due), eq(0), eq(7L)))
          .thenAnswer(release);
    } else {
      when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), eq(due), eq(0), eq(7L)))
          .thenAnswer(release);
    }

    jobTask.call();
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertEquals(JobTask.TRANSIENT_STORE_TRIES + 2, releases.get());
    if (trackedHistory) {
      // The history row and the release stay one write, so neither is written alone.
      verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
      verify(audit, never()).finishFailedExecution(any(), anyLong());
    }
    verifyNoChargedOutcome();
  }

  /** The circuit rejects the job either at the check before its body or when the body is called. */
  private ContinuationScenario openCircuit(boolean beforeBody) throws Exception {
    var scenario = continuationScenario(() -> {}, 2);
    if (beforeBody) {
      when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(false);
    } else {
      failBody(() -> new CircuitBreakerOpenException("Circuit breaker OPEN"));
    }
    return scenario;
  }

  private enum BrokenRetryDelay {
    THROWS,
    LINKAGE_ERROR,
    NULL,
    TOO_LONG
  }

  @ParameterizedTest
  @CsvSource({
    "true, THROWS",
    "true, LINKAGE_ERROR",
    "true, NULL",
    "true, TOO_LONG",
    "false, THROWS",
    "false, LINKAGE_ERROR",
    "false, NULL",
    "false, TOO_LONG"
  })
  void openCircuitWithoutUsableRetryDelayReleasesForThirtySeconds(
      boolean beforeBody, BrokenRetryDelay kind) throws Exception {
    openCircuit(beforeBody);
    var delay = when(resilienceStrategy.getRetryDelay(anyString()));
    switch (kind) {
      case THROWS -> delay.thenThrow(new IllegalStateException("no delay"));
      case LINKAGE_ERROR -> delay.thenThrow(new NoClassDefFoundError("strategy/Type"));
      case NULL -> delay.thenReturn(null);
      case TOO_LONG -> delay.thenReturn(Duration.ofSeconds(Long.MAX_VALUE));
    }
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong())).thenReturn(true);

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), anyString(), eq(FIXED_NOW.plusSeconds(30)), eq(0), eq(7L));
    verifyNoChargedOutcome();
  }

  @Test
  void openCircuitReleasesAndRetriesItsHistorySaveWhenTheStoreIsDown() throws Exception {
    openCircuit(false);
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong())).thenReturn(true);
    recordOutcomeRetries();
    // The worker's save and its quick second try fail. The background try saves the row.
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenThrow(new RatchetTransientStoreException("down"))
        .thenThrow(new RatchetTransientStoreException("still down"))
        .thenAnswer(invocation -> invocation.getArgument(0));

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), anyString(), eq(FIXED_NOW.plusMillis(250)), eq(0), eq(7L));
    runOutcomeRetryOffWorker();
    Assertions.assertTrue(outcomePending.isEmpty());
    verify(observabilityFacade, times(3))
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.FAILED));
    verifyNoChargedOutcome();
  }

  @ParameterizedTest(name = "error={0}")
  @ValueSource(booleans = {false, true})
  void openCircuitReleasesWhenItsHistoryCannotBeSaved(boolean error) throws Exception {
    openCircuit(false);
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong())).thenReturn(true);
    when(observabilityFacade.saveExecution(any(JobExecutionEntity.class)))
        .thenThrow(
            error ? new NoClassDefFoundError("driver/Type") : new IllegalStateException("broken"));

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    verify(jobStore)
        .releaseClaim(eq(JOB_UUID), anyString(), eq(FIXED_NOW.plusMillis(250)), eq(0), eq(7L));
    verifyNoChargedOutcome();
  }

  @ParameterizedTest(name = "beforeBody={0}")
  @ValueSource(booleans = {true, false})
  void openCircuitCallbackThatThrowsDoesNotFailTheJob(boolean beforeBody) throws Exception {
    var scenario = openCircuit(beforeBody);
    when(resilienceStrategy.getRetryDelay(anyString())).thenReturn(Duration.ofMillis(250));
    CancelRace race = cancelRace();
    when(jobStore.releaseClaim(any(), any(), any(), anyInt(), anyLong()))
        .thenAnswer(
            invocation -> {
              race.cancel();
              return false;
            });
    doThrow(new IllegalStateException("metrics down"))
        .when(observabilityFacade)
        .recordJobCancellation(scenario.job());

    Assertions.assertDoesNotThrow(() -> jobTask.call());

    verify(observabilityFacade).recordJobCancellation(scenario.job());
    verify(jobStore).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(validationFacade, never()).shouldNotRetry(any());
    verifyNoChargedOutcome();
  }

  private static void leaveArgumentUnbound(JobEntity job) {
    JobPayload original = job.getPayload();
    job.setPayload(
        new JobPayload(
            original.target(),
            original.method(),
            original.methodDescriptor(),
            original.isStatic(),
            Arrays.asList((Object) null),
            List.of(0)));
  }

  @ParameterizedTest(name = "trackedHistory={0}")
  @ValueSource(booleans = {false, true})
  void unboundArgumentRetriesOnlyItsDeadLetterWrite(boolean trackedHistory) throws Exception {
    AtomicBoolean bodyRan = new AtomicBoolean();
    var scenario = continuationScenario(() -> bodyRan.set(true), 2);
    leaveArgumentUnbound(scenario.job());
    if (trackedHistory) trackHistory();
    recordOutcomeRetries();
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(0)))
        .thenThrow(new NoClassDefFoundError("driver/Type"))
        .thenThrow(new RatchetTransientStoreException("still down"))
        .thenReturn(true);

    jobTask.call();
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertFalse(bodyRan.get());
    verify(lifecycleFacade, times(3))
        .moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(0));
    verify(observabilityFacade)
        .saveExecution(argThat(execution -> execution.getStatus() == ExecutionStatus.FAILED));
    verify(observabilityFacade, never()).recordJobFailure(any(), any(), anyInt());
    verify(jobStore, never()).retryClaim(any(ClaimRetry.class));
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @Test
  void unboundArgumentIsDeadLetteredWhenItsHistoryCannotBeSaved() throws Exception {
    var scenario = continuationScenario(() -> {}, 2);
    leaveArgumentUnbound(scenario.job());
    doThrow(new IllegalStateException("history unavailable"))
        .when(observabilityFacade)
        .saveExecution(any());
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(0)))
        .thenReturn(true);

    jobTask.call();

    verify(lifecycleFacade).moveToDlqAndHandlePermanentFailure(eq(scenario.job()), any(), eq(0));
  }

  private Attempt bindUndecryptableClaim(String businessKey) {
    bindClaimedRow();
    jobTask.initFromClaim(attemptFenceClaim(businessKey));
    var attempt = new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1");
    jobTask.attach(attempt);
    when(jobStore.findById(JOB_UUID))
        .thenThrow(new PayloadDecryptionException("ciphertext failed authentication"));
    recordOutcomeRetries();
    return attempt;
  }

  @ParameterizedTest(name = "undecryptable={0}")
  @ValueSource(booleans = {false, true})
  void deadLetterWriteWhoseReplyWasLostIsConfirmedAndNotRepeated(boolean undecryptable)
      throws Exception {
    if (undecryptable) {
      bindUndecryptableClaim(null);
    } else {
      leaveArgumentUnbound(continuationScenario(() -> {}, 2).job());
      recordOutcomeRetries();
    }
    var lost = new RatchetTransientStoreException("reply lost");
    AtomicInteger confirmations = new AtomicInteger();
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), any()))
        .thenThrow(
            new AttemptOutcome.UnconfirmedCompletion(
                "unknown",
                lost,
                () -> {
                  if (confirmations.incrementAndGet() == 1) throw lost;
                  return true;
                }));

    jobTask.call();
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertEquals(2, confirmations.get());
    verify(lifecycleFacade).moveToDlqAndHandlePermanentFailure(any(), any(), any());
  }

  @Test
  void undecryptableJobCanceledBeforeItsDeadLetterRetryReleasesTheHold() throws Exception {
    Attempt attempt = bindUndecryptableClaim("held");
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), eq(2)))
        .thenThrow(new IllegalStateException("dead-letter write failed"))
        .thenReturn(false);

    jobTask.call();
    verify(jobStore, never()).releaseBusinessKeyHold(any(), anyLong());
    when(jobStore.wasCanceledUnderClaim(JOB_UUID, 7L)).thenReturn(true);
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    Assertions.assertTrue(attempt.isSuperseded());
    verify(jobStore).releaseBusinessKeyHold(JOB_UUID, 7L);
  }

  @Test
  void refusedDeadLetterWriteStaysWithTheWorkerUntilTheDrainTakesIt() {
    var outcome = new AttemptOutcome();
    var drain = mock(AttemptWrites.class);
    var accepted = mock(Runnable.class);
    var tries = new AtomicInteger();
    when(drain.deferGuardedOutcome(eq("dead-letter write"), any()))
        .thenReturn(ReleaseRetries.Result.LIVE_REFUSED, ReleaseRetries.Result.ACCEPTED);

    var settlement =
        outcome.settleUntilLanded(
            "dead-letter write",
            drain,
            () -> {
              if (tries.incrementAndGet() <= 2) throw new IllegalStateException("write failed");
              return true;
            },
            delivery -> accepted.run(),
            delivery -> Assertions.fail("unexpected rejection"));

    Assertions.assertEquals(AttemptOutcome.TerminalSettlement.PENDING, settlement);
    verifyNoInteractions(accepted);
    var handoff = ArgumentCaptor.forClass(Runnable.class);
    verify(drain, times(2)).deferGuardedOutcome(eq("dead-letter write"), handoff.capture());
    handoff.getValue().run();
    Assertions.assertEquals(3, tries.get());
    verify(accepted).run();
  }

  // ---- Jobs whose code this node does not have ----

  private static final String NEW_CLASS = "com.example.OnlyInTheNewVersion";

  /** The database clock runs hours ahead of this node's clock, so mixing them up shows. */
  private static final Instant STORE_NOW = FIXED_NOW.plus(Duration.ofHours(5));

  private static final AtomicInteger KNOWN_RUNS = new AtomicInteger();

  public static class KnownCode {
    public static void run() {
      KNOWN_RUNS.incrementAndGet();
    }

    static void hidden() {}

    public void tick() {}
  }

  private enum MissingCode {
    CLASS,
    METHOD,
    SIGNATURE,
    ON_SUCCESS,
    ON_FAILURE,
    RECURRING_CLASS,
    RECURRING_METHOD,
    CHAIN_STEP
  }

  private static JobPayload staticCall(String target, String method) {
    return new JobPayload(target, method, "()V", true, List.of(), null);
  }

  private static JobPayload recurringCall(String bean, String method) {
    return new JobPayload(
        RecurringMethodInvoker.class.getName(),
        "invoke",
        "(Ljava/lang/String;Ljava/lang/String;Z)V",
        false,
        List.of(bean, method, false),
        null);
  }

  private JobEntity bindRowToRun(JobPayload payload) {
    validationFacade =
        new PreExecutionValidator(
            new JobSecurityValidator(className -> !className.startsWith("com.denied.")),
            new DoNotRetryPolicy());
    KNOWN_RUNS.set(0);
    JobEntity row = bindClaimedRow();
    row.setPayload(payload);
    lenient().when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.RUNNING);
    lenient().when(jobStore.getDatabaseTime()).thenReturn(STORE_NOW);
    lenient()
        .when(
            jobStore.releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any()))
        .thenReturn(true);
    return row;
  }

  /** Lets everything after the check succeed, so a job that gets past it runs its body. */
  private void allowStart() throws Exception {
    lenient().when(resilienceStrategy.isServiceAvailable(anyString())).thenReturn(true);
    lenient()
        .when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(invocation -> ((Callable<?>) invocation.getArgument(2)).call());
    lenient()
        .when(observabilityFacade.startExecution(any(UUID.class), anyInt(), anyString()))
        .thenReturn(JobExecutionEntity.start(JOB_UUID, 3, "node-1"));
    lenient()
        .when(observabilityFacade.startExecutionScope(any(JobEntity.class)))
        .thenReturn(TracingCollector.NoOpExecutionScope.INSTANCE);
    lenient()
        .when(
            lifecycleFacade.completeSuccess(
                any(), any(), any(), any(), any(), anyLong(), anyLong(), any()))
        .thenReturn(true);
  }

  private JobEntity bindRowWithMissing(MissingCode missing) {
    JobEntity row =
        bindRowToRun(
            switch (missing) {
              case CLASS, CHAIN_STEP -> staticCall(NEW_CLASS, "run");
              case METHOD -> staticCall(KnownCode.class.getName(), "addedLater");
              case SIGNATURE ->
                  new JobPayload(
                      KnownCode.class.getName(),
                      "run",
                      "(Ljava/lang/String;)V",
                      true,
                      List.of("x"),
                      null);
              case ON_SUCCESS, ON_FAILURE -> staticCall(KnownCode.class.getName(), "run");
              case RECURRING_CLASS -> recurringCall(NEW_CLASS, "tick");
              case RECURRING_METHOD -> recurringCall(KnownCode.class.getName(), "addedLater");
            });
    if (missing == MissingCode.ON_SUCCESS) row.setOnSuccessPayload(staticCall(NEW_CLASS, "done"));
    if (missing == MissingCode.ON_FAILURE) row.setOnFailurePayload(staticCall(NEW_CLASS, "broke"));
    if (missing == MissingCode.CHAIN_STEP) row.setJobType(JobExecutionType.CHAIN_STEP);
    return row;
  }

  private JobEntity bindMissingCondition() {
    JobEntity row = bindRowToRun(staticCall(KnownCode.class.getName(), "run"));
    when(lifecycleFacade.findMissingConditionTarget(row))
        .thenReturn(
            Optional.of(
                new TargetLookup(
                    TargetLookup.Status.MISSING_CLASS, new SecurityException(NEW_CLASS))));
    return row;
  }

  @Test
  void missingConditionHandsBackBeforePermitAndForgetsRows() {
    JobEntity row = bindRowToRun(staticCall(KnownCode.class.getName(), "run"));
    row.setResourceName("gpu");
    var conditions = mock(WorkflowConditionStore.class);
    var evaluator = mock(WorkflowConditionEvaluator.class);
    var condition = new WorkflowConditionEntity();
    when(conditions.findConditionsByParentJobId(JOB_UUID))
        .thenReturn(List.of(condition))
        .thenReturn(List.of());
    when(evaluator.findMissingTarget(condition, JOB_UUID))
        .thenReturn(
            Optional.of(
                new TargetLookup(
                    TargetLookup.Status.MISSING_CLASS, new SecurityException(NEW_CLASS))));
    var workflow =
        new WorkflowScheduler(
            jobStore,
            jobStore,
            jobStore,
            options,
            conditions,
            evaluator,
            Clock.systemUTC(),
            null,
            null);
    when(lifecycleFacade.findMissingConditionTarget(row))
        .thenAnswer(call -> workflow.findMissingConditionTarget(JOB_UUID));

    jobTask.call();

    verifyHandedBackWithoutTrace(STORE_NOW);
    verify(observabilityFacade).recordTargetMissing(row);
    workflow.planCompletion(row, false);
    verify(conditions, times(2)).findConditionsByParentJobId(JOB_UUID);
  }

  @Test
  void missingConditionAtLimitRunsBodyWithoutClearingTime() throws Exception {
    JobEntity row = bindMissingCondition();
    row.setTargetMissingSince(STORE_NOW.minusSeconds(3600));
    allowStart();
    jobTask.call();
    verifyNotHandedBack();
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
    Assertions.assertEquals(1, KNOWN_RUNS.get());
  }

  @Test
  void conditionKeyOutageReleasesWithoutCharging() {
    JobEntity row = bindRowToRun(staticCall(KnownCode.class.getName(), "run"));
    row.setResourceName("gpu");
    when(lifecycleFacade.findMissingConditionTarget(row))
        .thenThrow(new KeyProviderUnavailableException("offline"));
    when(jobStore.releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L))).thenReturn(true);
    jobTask.call();
    verify(jobStore).releaseClaim(eq(JOB_UUID), anyString(), any(), eq(2), eq(7L));
    verifyNoChargedOutcome();
    verifyNoAttemptRecorded();
    verify(resourcePermitService, never()).tryAcquire(any(), any(), anyLong(), any());
    Assertions.assertEquals(0, KNOWN_RUNS.get());
  }

  private void verifyHandedBackWithoutTrace(Instant missingSince) {
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(jobStore)
        .releaseClaimForMissingTarget(
            eq(JOB_UUID),
            eq(SecurityException.class.getName()),
            next.capture(),
            eq(2),
            eq(7L),
            eq(missingSince));
    Duration delay = Duration.between(FIXED_NOW, next.getValue());
    Assertions.assertTrue(
        delay.compareTo(Duration.ofSeconds(30)) >= 0
            && delay.compareTo(Duration.ofSeconds(40)) <= 0,
        "handed back for " + delay);
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
    verifyNoChargedOutcome();
    verifyNoAttemptRecorded();
    verifyNoInteractions(resilienceStrategy);
    verify(resourcePermitService, never()).tryAcquire(any(), any(), anyLong(), any());
    Assertions.assertEquals(0, KNOWN_RUNS.get());
    Assertions.assertNull(JobContext.currentOrNull());
  }

  private void verifyNotHandedBack() {
    verify(jobStore, never())
        .releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
  }

  @ParameterizedTest
  @EnumSource(MissingCode.class)
  void jobWithMissingCodeIsHandedBackWithoutTrace(MissingCode missing) {
    JobEntity row = bindRowWithMissing(missing);
    row.setResourceName("gpu");

    jobTask.call();

    verifyHandedBackWithoutTrace(STORE_NOW);
    verify(observabilityFacade).recordTargetMissing(row);
  }

  @Test
  void jobHandedBackByAnOldNodeRunsOnANewNode() throws Exception {
    JobEntity row = bindRowToRun(staticCall(KnownCode.class.getName(), "run"));
    ClassLoader newVersion = KnownCode.class.getClassLoader();
    ClassLoader oldVersion =
        new ClassLoader(newVersion) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.equals(KnownCode.class.getName())) throw new ClassNotFoundException(name);
            return super.loadClass(name, resolve);
          }
        };
    Thread worker = Thread.currentThread();
    ClassLoader before = worker.getContextClassLoader();
    try {
      worker.setContextClassLoader(oldVersion);
      jobTask.call();
      verifyHandedBackWithoutTrace(STORE_NOW);

      row = bindRowToRun(row.getPayload());
      row.setTargetMissingSince(STORE_NOW);
      allowStart();
      worker.setContextClassLoader(newVersion);
      jobTask.call();
    } finally {
      worker.setContextClassLoader(before);
    }

    Assertions.assertEquals(1, KNOWN_RUNS.get());
    verify(jobStore).clearMissingTarget(JOB_UUID, 7L);
  }

  @Test
  void laterHandBackKeepsTheFirstTimeUntilTheLimit() {
    Instant first = STORE_NOW.minusSeconds(3599);
    bindRowWithMissing(MissingCode.CLASS).setTargetMissingSince(first);

    jobTask.call();

    verifyHandedBackWithoutTrace(first);
  }

  @ParameterizedTest(name = "graceSeconds={0}")
  @ValueSource(longs = {3600, 0})
  void jobFailsAsBeforeOnceTheLimitIsReached(long graceSeconds) throws Exception {
    options =
        RatchetOptions.builder()
            .execution(execution -> execution.missingTargetGraceSeconds(graceSeconds))
            .build();
    JobEntity row = bindRowWithMissing(MissingCode.CLASS);
    if (graceSeconds > 0) row.setTargetMissingSince(STORE_NOW.minusSeconds(graceSeconds));
    allowStart();

    jobTask.call();

    verifyNotHandedBack();
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
    ArgumentCaptor<JobEntity> failed = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .completeFailure(
            failed.capture(), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
    Assertions.assertEquals(SecurityException.class.getName(), failed.getValue().getLastError());
  }

  private enum NotMissing {
    DENIED_CLASS,
    DENIED_RECURRING_BEAN,
    NON_PUBLIC_METHOD,
    NON_PUBLIC_RECURRING_METHOD,
    MALFORMED_RECURRING_CALL,
    DENIED_WITH_MISSING_CALLBACK
  }

  @ParameterizedTest
  @EnumSource(NotMissing.class)
  void refusedJobIsNotHandedBack(NotMissing kind) throws Exception {
    JobPayload payload =
        switch (kind) {
          case DENIED_CLASS, DENIED_WITH_MISSING_CALLBACK -> staticCall("com.denied.Job", "run");
          case DENIED_RECURRING_BEAN -> recurringCall("com.denied.Job", "run");
          case NON_PUBLIC_METHOD -> staticCall(KnownCode.class.getName(), "hidden");
          case NON_PUBLIC_RECURRING_METHOD -> recurringCall(KnownCode.class.getName(), "hidden");
          case MALFORMED_RECURRING_CALL ->
              new JobPayload(
                  RecurringMethodInvoker.class.getName(),
                  "invoke",
                  "(Ljava/lang/String;Ljava/lang/String;Z)V",
                  false,
                  List.of(NEW_CLASS),
                  null);
        };
    JobEntity row = bindRowToRun(payload);
    if (kind == NotMissing.DENIED_WITH_MISSING_CALLBACK) {
      row.setOnFailurePayload(staticCall(NEW_CLASS, "broke"));
    }
    allowStart();

    jobTask.call();

    verifyNotHandedBack();
    verify(lifecycleFacade)
        .completeFailure(any(), eq(JobStatus.RUNNING), eq(false), nullable(Integer.class));
  }

  @Test
  void recurringMethodThatReturnsAValueIsNotMissing() {
    validationFacade =
        new PreExecutionValidator(new JobSecurityValidator(name -> true), new DoNotRetryPolicy());
    JobEntity row = createTestJob();
    row.setPayload(recurringCall(JobTaskTest.class.getName(), "testJobMethod"));

    Assertions.assertTrue(validationFacade.findMissingTarget(row).isEmpty());
  }

  @Test
  void startingTheBodyForgetsTheMissingTimeFirst() throws Exception {
    bindRowToRun(staticCall(KnownCode.class.getName(), "run"))
        .setTargetMissingSince(STORE_NOW.minusSeconds(7200));
    allowStart();
    when(jobStore.clearMissingTarget(JOB_UUID, 7L))
        .thenAnswer(
            invocation -> {
              Assertions.assertEquals(0, KNOWN_RUNS.get(), "cleared before the body");
              return true;
            });

    jobTask.call();

    Assertions.assertEquals(1, KNOWN_RUNS.get());
    verify(jobStore).clearMissingTarget(JOB_UUID, 7L);
    verifyNotHandedBack();
  }

  @Test
  void jobThatNeverMissedItsCodeWritesNothingExtra() throws Exception {
    bindRowToRun(staticCall(KnownCode.class.getName(), "run"));
    allowStart();

    jobTask.call();

    Assertions.assertEquals(1, KNOWN_RUNS.get());
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
    verify(jobStore, never()).getDatabaseTime();
  }

  @Test
  void failedClearDoesNotStopTheBody() throws Exception {
    bindRowToRun(staticCall(KnownCode.class.getName(), "run")).setTargetMissingSince(STORE_NOW);
    allowStart();
    when(jobStore.clearMissingTarget(JOB_UUID, 7L)).thenThrow(new IllegalStateException("down"));

    jobTask.call();

    Assertions.assertEquals(1, KNOWN_RUNS.get());
    verifyNoChargedOutcome();
  }

  @Test
  void circuitThatOpensBeforeTheBodyKeepsTheMissingTime() throws Exception {
    bindRowToRun(staticCall(KnownCode.class.getName(), "run")).setTargetMissingSince(STORE_NOW);
    allowStart();
    when(resilienceStrategy.execute(anyString(), any(), any(Callable.class)))
        .thenThrow(new CircuitBreakerOpenException("half-open trial taken"));

    jobTask.call();

    Assertions.assertEquals(0, KNOWN_RUNS.get());
    verify(jobStore).releaseClaim(eq(JOB_UUID), any(), any(), eq(2), eq(7L));
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
  }

  private enum Takeover {
    WHILE_LOADING,
    WHILE_LOOKING_UP_THE_CODE,
    WHILE_READING_THE_CLOCK
  }

  @ParameterizedTest
  @EnumSource(Takeover.class)
  void watchdogThatTakesAJobWithMissingCodeEndsItAsOneTimeout(Takeover moment) throws Exception {
    JobEntity stored = bindRowWithMissing(MissingCode.CLASS);
    stored.setMaxRetries(5);
    Attempt attempt =
        new Attempt(JOB_UUID, FIXED_NOW.plusSeconds(30), 30, FIXED_NOW, 2, 7L, "node-1");
    AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.RUNNING);
    when(jobStore.getJobStatus(JOB_UUID)).thenAnswer(invocation -> status.get());
    when(jobStore.retryClaim(any(ClaimRetry.class)))
        .thenAnswer(
            invocation -> {
              if (!status.compareAndSet(JobStatus.RUNNING, JobStatus.PENDING)) {
                return ClaimRetryResult.SUPERSEDED;
              }
              stored.setAttempts(3);
              return ClaimRetryResult.SCHEDULED;
            });
    lenient()
        .when(
            jobStore.releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any()))
        .thenAnswer(invocation -> status.compareAndSet(JobStatus.RUNNING, JobStatus.PENDING));
    JobTimeoutHandler handler = realTimeoutHandler();
    // The watchdog queues its write, so the worker goes on while the job is still RUNNING.
    Queue<Runnable> queued = new ArrayDeque<>();
    AttemptWrites timeoutWrites = mock(AttemptWrites.class);
    when(timeoutWrites.executeTimeout(anyString(), any()))
        .thenAnswer(invocation -> queued.add(invocation.getArgument(1)));
    when(timeoutWrites.retryOutcome(anyString(), any()))
        .thenAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(1).run();
              return true;
            });
    AtomicBoolean fired = new AtomicBoolean();
    Consumer<Takeover> watchdog =
        reached -> {
          if (reached != moment || !fired.compareAndSet(false, true)) return;
          try {
            runWatchdog(handler, attempt, new FutureTask<>(() -> null), timeoutWrites);
          } catch (Exception failure) {
            throw new AssertionError(failure);
          }
        };
    validationFacade =
        new PreExecutionValidator(
            new JobSecurityValidator(
                className -> {
                  watchdog.accept(Takeover.WHILE_LOOKING_UP_THE_CODE);
                  return true;
                }),
            new DoNotRetryPolicy());
    jobTask = newJobTaskWithTimeoutHandler(handler);
    jobTask.initFromClaim(attemptFenceClaim());
    jobTask.attach(attempt);
    when(jobStore.findById(JOB_UUID))
        .thenAnswer(
            invocation -> {
              watchdog.accept(Takeover.WHILE_LOADING);
              return Optional.of(stored);
            });
    lenient()
        .when(jobStore.getDatabaseTime())
        .thenAnswer(
            invocation -> {
              watchdog.accept(Takeover.WHILE_READING_THE_CLOCK);
              return STORE_NOW;
            });

    jobTask.call();

    Assertions.assertEquals(JobStatus.RUNNING, status.get());
    Assertions.assertEquals(1, queued.size());
    queued.remove().run();
    ArgumentCaptor<ClaimRetry> charge = ArgumentCaptor.forClass(ClaimRetry.class);
    verify(jobStore).retryClaim(charge.capture());
    Assertions.assertEquals(3, charge.getValue().attemptsToStore());
    Assertions.assertEquals(3, stored.getAttempts());
    verify(jobStore, never())
        .releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
    verify(lifecycleFacade, never())
        .completeFailure(any(), any(), anyBoolean(), nullable(Integer.class));
    verifyNoAttemptRecorded();
    verifyNoInteractions(resilienceStrategy);
  }

  @Test
  void missingCallbackAfterTheLimitFailsAloneAndTheBodyRuns() throws Exception {
    JobEntity row = bindRowWithMissing(MissingCode.ON_SUCCESS);
    row.setTargetMissingSince(STORE_NOW.minusSeconds(3600));
    allowStart();

    jobTask.call();

    Assertions.assertEquals(1, KNOWN_RUNS.get());
    verifyNotHandedBack();
    verifyNoChargedOutcome();
    verify(observabilityFacade).recordCallbackFailure(eq(row), any(SecurityException.class), eq(1));
    // The callback is still missing, so a retry of this job must not start a new wait.
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
  }

  @Test
  void missingRecurringMethodAfterTheLimitFailsInTheBodyWithoutStartingANewWait() throws Exception {
    JobEntity row = bindRowWithMissing(MissingCode.RECURRING_CLASS);
    row.setTargetMissingSince(STORE_NOW.minusSeconds(3600));
    row.setMaxRetries(5);
    allowStart();
    BeanResolver.ManagedBean bean = mock(BeanResolver.ManagedBean.class);
    when(bean.instance()).thenReturn(new RecurringMethodInvoker(beanResolver, name -> true));
    when(beanResolver.acquire(RecurringMethodInvoker.class)).thenReturn(bean);
    when(retryPolicy.shouldRetry(anyInt(), any(ClassNotFoundException.class))).thenReturn(true);
    when(retryPolicy.getDelay(anyInt())).thenReturn(Duration.ofSeconds(1));
    when(jobStore.retryClaim(any(ClaimRetry.class))).thenReturn(ClaimRetryResult.SCHEDULED);

    jobTask.call();

    verify(jobStore).retryClaim(any(ClaimRetry.class));
    verifyNotHandedBack();
    verify(jobStore, never()).clearMissingTarget(any(), anyLong());
  }

  @Test
  void canceledJobWithMissingCodeIsNotHandedBack() {
    bindRowWithMissing(MissingCode.CLASS);
    when(jobStore.getJobStatus(JOB_UUID)).thenReturn(JobStatus.CANCELED);

    jobTask.call();

    verifyNotHandedBack();
    verify(jobStore, never()).getDatabaseTime();
    verify(observabilityFacade, never()).recordTargetMissing(any());
  }

  @Test
  void unreadableDatabaseTimeGivesTheClaimBackUncharged() {
    bindRowWithMissing(MissingCode.CLASS);
    when(jobStore.getDatabaseTime()).thenThrow(new RatchetTransientStoreException("down"));

    jobTask.call();

    verifyClaimGivenBackUncharged(RatchetTransientStoreException.class.getName());
  }

  @Test
  @Timeout(10)
  void handBackThatFailsIsRetriedWithTheSameTime() throws Exception {
    bindRowWithMissing(MissingCode.CLASS);
    useBackgroundRetries();
    lenient()
        .doCallRealMethod()
        .when(writes)
        .handOffClaim(
            any(), anyLong(), any(), any(), anyInt(), any(), any(), any(), any(), any(), any());
    AtomicInteger tries = new AtomicInteger();
    when(jobStore.releaseClaimForMissingTarget(any(), any(), any(), anyInt(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              if (tries.incrementAndGet() <= JobTask.TRANSIENT_STORE_TRIES + 1) {
                throw new IllegalStateException("read-only database");
              }
              return true;
            });

    jobTask.call();
    runOutcomeRetryOffWorker();
    runOutcomeRetryOffWorker();

    Assertions.assertTrue(outcomePending.isEmpty());
    ArgumentCaptor<Instant> next = ArgumentCaptor.forClass(Instant.class);
    verify(jobStore, times(JobTask.TRANSIENT_STORE_TRIES + 2))
        .releaseClaimForMissingTarget(
            eq(JOB_UUID), any(), next.capture(), eq(2), eq(7L), eq(STORE_NOW));
    Assertions.assertEquals(1, next.getAllValues().stream().distinct().count());
    verify(jobStore, never()).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    verifyNoChargedOutcome();
  }
}
