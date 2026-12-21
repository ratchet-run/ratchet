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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static run.ratchet.ri.core.internal.StateFlusherMocks.mockStateFlusher;

import jakarta.json.Json;
import jakarta.persistence.PersistenceException;
import java.io.StringReader;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.SerializableBiConsumer;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.event.JobCompletedEvent;
import run.ratchet.api.event.JobDlqEvent;
import run.ratchet.api.event.JobExecutionTimedOutEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobStartedEvent;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DefaultJobLoggerFactory;
import run.ratchet.ri.core.DefaultResultPersistenceStrategy;
import run.ratchet.ri.core.ExecutionResult;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.ResilienceStrategy;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.tck.api.ManualScheduler;
import run.ratchet.tck.store.clocked.InMemoryJobStore;

/**
 * Exercises the executor from its claimed-row entry point. Advancing time runs the watchdog and
 * release queue while the explicit worker boundary lets tests place a competing store write.
 */
public class ExecutorOutcomeContractTest {
  private static final String RESOURCE = "report-export";
  private static final int PERMIT_RETRY_MS = 700;
  private static final ThreadLocal<Runnable> CALLBACK = new ThreadLocal<>();
  private final AtomicInteger callbacks = new AtomicInteger();
  private static final ThreadLocal<Consumer<String>> RECEIVER = new ThreadLocal<>();
  private static final AtomicInteger FAILURE_CALLBACKS = new AtomicInteger();
  private DefaultResultPersistenceStrategy results;
  private static final ThreadLocal<Runnable> BODY = new ThreadLocal<>();
  private final ManualScheduler scheduler =
      new ManualScheduler(Instant.parse("2026-11-01T00:00:00Z"));
  private final Clock clock = scheduler.clock();
  private final InMemoryJobStore store = spy(new InMemoryJobStore(clock));
  private final AtomicReference<Runnable> queued = new AtomicReference<>();
  private final List<Object> events = new ArrayList<>();
  private final InternalEventPublisher publisher = new InternalEventPublisher();
  private final ResilienceStrategy resilience = mock(ResilienceStrategy.class);
  private final MetricsCollector metrics = mock(MetricsCollector.class);
  private final RetryPolicy retries = mock(RetryPolicy.class);
  private final ScriptedPermits permits = new ScriptedPermits();
  private final ExecutorProvider provider = mock(ExecutorProvider.class);
  private final PoolRegistry registry = mock(PoolRegistry.class);
  private final ExecutorService workers = mock(ExecutorService.class);
  private final PollerFixture fixture = new PollerFixture(new DefaultDrainController(), store);
  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final WorkflowConditionEvaluator evaluator = mock(WorkflowConditionEvaluator.class);
  private DefaultJobExecutorService service;
  private JobTimeoutHandler watchdog;

  private UUID id;
  private JobClaimDto claim;

  public static String runBody() {
    BODY.get().run();
    return "done";
  }

  public static void onSuccess(JobContext context) {
    CALLBACK.get().run();
  }

  public static void onFailure(JobContext context, Throwable failure) {
    FAILURE_CALLBACKS.incrementAndGet();
  }

  @SuppressWarnings("unchecked")
  @BeforeEach
  void setUp() throws Exception {
    FAILURE_CALLBACKS.set(0);
    CALLBACK.set(callbacks::incrementAndGet);
    RatchetOptions options = RatchetOptions.defaults();
    publisher.addListener(events::add);
    when(provider.getReleaseExecutor()).thenReturn(scheduler);
    when(provider.getScheduledExecutor()).thenReturn(scheduler);
    var pool = mock(ThreadPoolManager.class);
    when(registry.pool("platform")).thenReturn(pool);
    when(pool.getExecutor()).thenReturn(workers);
    doAnswer(
            i -> {
              queued.set(i.getArgument(0));
              return null;
            })
        .when(workers)
        .execute(any());
    var audit = mock(JobAuditStore.class);
    when(audit.saveExecution(any())).thenAnswer(i -> store.saveExecution(i.getArgument(0)));
    var observer = new ExecutionObserver(metrics, null, publisher, audit, provider, null);
    var afterCommit =
        (AfterCommitRegistrar) action -> AfterCommitRegistrar.Result.NO_ACTIVE_TRANSACTION;
    var workflow =
        new WorkflowScheduler(
            store, store, store, options, conditions, evaluator, clock, publisher, afterCommit);
    var sanitizer = new DefaultErrorSanitizer();
    var dlq = new DeadLetterService(store, store, null, publisher, sanitizer, clock, afterCommit);
    var poller = new DefaultPollerScheduler(new PollerCycleExecutor(fixture.poller));
    var timing =
        new ExecutionTiming(clock, scheduler::nanoTime, scheduler::sleep, scheduler::await);
    var lifecycle =
        new PostExecutionHandler(
            mock(BatchService.class),
            workflow,
            dlq,
            poller,
            store,
            afterCommit,
            null,
            null,
            timing.sleeper());
    watchdog =
        spy(
            new JobTimeoutHandler(
                afterCommit,
                store,
                store,
                store,
                lifecycle,
                50,
                30,
                clock,
                publisher,
                null,
                metrics,
                10,
                5,
                null,
                sanitizer,
                null,
                120,
                false,
                retries,
                failure -> false));
    var serializer = new JsonbTestPayloadSerializer();
    results = spy(new DefaultResultPersistenceStrategy(options, serializer, store));
    var finalizer = new AttemptCompletions(lifecycle, observer, scheduler::sleep, () -> 0L);
    when(retries.shouldRetry(anyInt(), any())).thenReturn(true);
    when(retries.getDelay(anyInt())).thenReturn(Duration.ofSeconds(1));
    when(resilience.isServiceAvailable(anyString())).thenReturn(true);
    when(resilience.execute(anyString(), any(), any(Callable.class)))
        .thenAnswer(i -> ((Callable<?>) i.getArgument(2)).call());
    service =
        new DefaultJobExecutorService(
            new AttemptRunner(
                timing,
                null,
                null,
                registry,
                watchdog,
                provider,
                store,
                permits,
                lifecycle,
                () -> "node-a",
                observer,
                mock(PreExecutionValidator.class),
                new JobPayloadInvoker(
                    mock(BeanResolver.class),
                    name -> name.startsWith(ExecutorOutcomeContractTest.class.getName())),
                new JobTransaction(),
                finalizer,
                retries,
                resilience,
                sanitizer,
                new DefaultJobLoggerFactory(publisher, clock),
                results,
                null,
                serializer,
                afterCommit,
                mockStateFlusher(),
                options),
            poller);
  }

  private ExecutionResult submit(int maxRetries, Runnable body) {
    return submit(maxRetries, null, body);
  }

  private ExecutionResult submit(int maxRetries, String resource, Runnable body) {
    var job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(clock.instant());
    job.setTimeoutSec(30);
    job.setMaxRetries(maxRetries);
    job.setResourceName(resource);
    job.setPayload(
        new JobPayload(
            ExecutorOutcomeContractTest.class.getName(),
            "runBody",
            "()Ljava/lang/String;",
            true,
            List.of(),
            null));
    SerializableConsumer<JobContext> callback = ExecutorOutcomeContractTest::onSuccess;
    job.setOnSuccessPayload(JobPayloadFactory.fromLambda(callback));
    SerializableBiConsumer<JobContext, Throwable> failureCallback =
        ExecutorOutcomeContractTest::onFailure;
    job.setOnFailurePayload(JobPayloadFactory.fromLambda(failureCallback));
    id = store.create(job).getId();
    claim = store.claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-a").get(0);
    BODY.set(body);
    ExecutionResult result = service.execute(claim, "platform");
    assertFalse(result.isRejected());
    return result;
  }

  private Attempt activeAttempt() {
    var attempts = watchdog.localAttemptsStartedBefore(clock.instant().plusNanos(1));
    assertEquals(1, attempts.size());
    var active = attempts.get(0);
    assertEquals(id, active.jobId());
    return active;
  }

  private void runWorker() {
    queued.getAndSet(null).run();
  }

  @AfterEach
  void cleanUp() {
    CALLBACK.remove();
    BODY.remove();
    RECEIVER.remove();
    Thread.interrupted();
  }

  private void assertOutcome(
      JobStatus status,
      int attempts,
      JobExecutionEntity.ExecutionStatus history,
      String error,
      Class<?>... expectedEvents) {
    JobEntity row = store.findById(id).orElseThrow();
    assertEquals(status, row.getStatus());
    assertEquals(attempts, row.getAttempts());
    var entries = store.findExecutionsByJobId(id, 10, 0);
    assertEquals(1, entries.size());
    assertEquals(1, entries.get(0).getAttempt());
    assertEquals(history, entries.get(0).getStatus());
    assertEquals(error, entries.get(0).getErrorMessage());
    assertEquals(List.of(expectedEvents), events.stream().map(Object::getClass).toList());
  }

  private enum ExecutorFailure {
    LINKAGE_ERROR,
    MEMORY,
    ERROR_CAUSED_BY_MEMORY,
    EXCEPTION_CAUSED_BY_MEMORY
  }

  @ParameterizedTest
  @CsvSource({
    "false, LINKAGE_ERROR",
    "true, LINKAGE_ERROR",
    "false, MEMORY",
    "true, MEMORY",
    "false, ERROR_CAUSED_BY_MEMORY",
    "true, ERROR_CAUSED_BY_MEMORY",
    "false, EXCEPTION_CAUSED_BY_MEMORY",
    "true, EXCEPTION_CAUSED_BY_MEMORY"
  })
  void executorErrorPreservesSingleExecutionAndPermits(boolean started, ExecutorFailure kind) {
    boolean memory = kind != ExecutorFailure.LINKAGE_ERROR;
    Error reported =
        memory ? new OutOfMemoryError("executor") : new NoClassDefFoundError("executor");
    Throwable failure =
        switch (kind) {
          case LINKAGE_ERROR, MEMORY -> reported;
          case ERROR_CAUSED_BY_MEMORY -> new AssertionError(reported);
          case EXCEPTION_CAUSED_BY_MEMORY -> new RejectedExecutionException(reported);
        };
    fixture.poller.init(new EngineScheduler(scheduler, fixture.poller));
    var type = JobExecutionType.SINGLE;
    var pool =
        spy(
            new ThreadPoolManager(
                "platform",
                provider,
                null,
                ThreadPoolManager.AccountingMode.SEMAPHORE,
                Map.of(type, 1)));
    when(registry.pool("platform")).thenReturn(pool);
    when(provider.getJobExecutor("platform")).thenReturn(Optional.of(workers));
    doAnswer(
            invocation -> {
              queued.set(invocation.getArgument(0));
              if (started) runWorker();
              throw failure;
            })
        .doAnswer(
            invocation -> {
              queued.set(invocation.getArgument(0));
              return null;
            })
        .when(workers)
        .execute(any());
    var executions = new AtomicInteger();
    assertTrue(pool.tryAcquirePermit(type));
    if (started) {
      assertTrue(submit(0, executions::incrementAndGet).future().isDone());
      clearInvocations(store);
      fixture.assertClaims(memory ? 0 : 1);
    } else {
      assertSame(
          reported,
          assertThrows(reported.getClass(), () -> submit(0, executions::incrementAndGet)));
      assertEquals(1, pool.getAvailableCapacity(type));
      assertTrue(watchdog.localAttemptsStartedBefore(clock.instant().plusNanos(1)).isEmpty());
      runWorker();
      assertEquals(0, executions.get());
      assertTrue(pool.tryAcquirePermit(type));
      assertFalse(service.execute(claim, "platform").isRejected());
      runWorker();
    }
    assertEquals(1, executions.get());
    verify(pool, times(started ? 1 : 2)).releasePermit(type);
    assertEquals(1, pool.getAvailableCapacity(type));
  }

  @Test
  void jobMemoryFailureFollowsNormalFailurePathAndLeavesClaimingEnabled() {
    fixture.poller.init(new EngineScheduler(scheduler, fixture.poller));
    submit(
        0,
        () -> {
          throw new OutOfMemoryError("fixture failure");
        });
    runWorker();
    assertOutcome(
        JobStatus.FAILED,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.OutOfMemoryError: fixture failure",
        JobStartedEvent.class,
        JobFailedEvent.class,
        JobDlqEvent.class);
    var next = new JobEntity();
    next.setJobType(JobExecutionType.SINGLE);
    next.setStatus(JobStatus.PENDING);
    next.setScheduledTime(clock.instant());
    var nextId = store.create(next).getId();
    fixture.poller.tick();
    assertEquals(JobStatus.RUNNING, store.findById(nextId).orElseThrow().getStatus());
  }

  public static void receive(String value) {
    RECEIVER.get().accept(value);
  }

  public static void receiveList(List<Long> values, String suffix) {
    receive(values.get(0).longValue() + suffix);
  }

  @Test
  void selectedBranchRestoresGenericListAlongsideCapturedArgument() {
    submit(2, () -> {});
    doReturn(new SerializedJobResult("[42]", List.class.getName()))
        .when(results)
        .serialize(id, "done");
    var branch = new JobEntity();
    branch.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    branch.setDependsOn(id);
    branch.setStatus(JobStatus.PENDING);
    branch.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    branch.setTimeoutSec(30);
    branch.setPayload(
        new JobPayload(
            ExecutorOutcomeContractTest.class.getName(),
            "receiveList",
            "(Ljava/util/List;Ljava/lang/String;)V",
            true,
            Arrays.asList(null, " items"),
            Arrays.asList(0, null)));
    UUID child = store.create(branch).getId();
    registerBranch(child, ConditionType.SUCCESS);
    when(evaluator.evaluate(any(), any())).thenReturn(true);
    List<String> received = new ArrayList<>();
    RECEIVER.set(received::add);
    runWorker();
    var next = store.claimNextBatchOptimized(JobExecutionType.WORKFLOW_BRANCH, 1, "node-a").get(0);
    assertFalse(service.execute(next, "platform").isRejected());
    runWorker();
    assertEquals(List.of("42 items"), received);
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(child));
  }

  public static void receiveInt(int value) {
    receive(Integer.toString(value));
  }

  private UUID addStep(UUID parent, String method, String descriptor) {
    var step = new JobEntity();
    step.setJobType(JobExecutionType.CHAIN_STEP);
    step.setDependsOn(parent);
    step.setStatus(JobStatus.PENDING);
    step.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    step.setTimeoutSec(30);
    step.setMaxRetries(3);
    step.setPayload(
        new JobPayload(
            ExecutorOutcomeContractTest.class.getName(),
            method,
            descriptor,
            true,
            Collections.singletonList(null),
            List.of(0)));
    return store.create(step).getId();
  }

  private UUID addStep(UUID parent) {
    return addStep(parent, "receive", "(Ljava/lang/String;)V");
  }

  private void runStep() {
    var next = store.claimNextBatchOptimized(JobExecutionType.CHAIN_STEP, 1, "node-a").get(0);
    assertFalse(service.execute(next, "platform").isRejected());
    runWorker();
  }

  @Test
  void retryReadsTheSameArgumentAfterParentDeletion() {
    submit(2, () -> {});
    UUID step = addStep(id);
    List<String> received = new ArrayList<>();
    RECEIVER.set(
        value -> {
          received.add(value);
          if (received.size() == 1) throw new IllegalStateException("try again");
        });
    runWorker();
    runStep();
    assertEquals(JobStatus.PENDING, store.getJobStatus(step));
    store.delete(id);
    assertTrue(store.findById(id).isEmpty());
    scheduler.advance(Duration.ofSeconds(2));
    runStep();
    assertEquals(List.of("done", "done"), received);
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(step));
  }

  @Test
  void successAfterFiveFailedWritesKeepsTheResultForTheChain() {
    submit(2, () -> {});
    UUID step = addStep(id);
    var commits = new AtomicInteger();
    doAnswer(
            call -> {
              if (commits.incrementAndGet() <= 5) throw new RatchetTransientStoreException("busy");
              return call.callRealMethod();
            })
        .when(store)
        .commitCompletion(any());
    runWorker();
    assertEquals(6, commits.get());
    assertEquals("\"done\"", store.findById(id).orElseThrow().getJobResult());
    assertEquals(List.of("done"), store.findById(step).orElseThrow().getPayload().args());
  }

  public static class Report {
    public String title;
    public long total;
    public List<String> lines;
  }

  public static void receiveReport(Report report) {
    receive(report.title + " " + report.total + " " + report.lines);
  }

  @Test
  void objectResultIsRestoredAsTheDeclaredType() {
    submit(2, () -> {});
    UUID step =
        addStep(id, "receiveReport", "(L" + Report.class.getName().replace('.', '/') + ";)V");
    doReturn(
            new SerializedJobResult(
                "{\"title\":\"Sales\",\"total\":9007199254740993,\"lines\":[\"a\",\"b\"]}",
                Report.class.getName()))
        .when(results)
        .serialize(id, "done");
    List<String> received = new ArrayList<>();
    RECEIVER.set(received::add);
    runWorker();
    runStep();
    assertEquals(List.of("Sales 9007199254740993 [a, b]"), received);
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(step));
  }

  @Test
  void plainResultThatLooksEncryptedIsPassedAsText() {
    submit(2, () -> {});
    UUID step = addStep(id);
    String stored =
        PayloadEncryptor.encryptJsonColumn(
            "\"rcph:e:_w==\"", false, EncryptionTarget.rowBound(ProtectedSurface.RESULT, id));
    doReturn(new SerializedJobResult(stored, String.class.getName()))
        .when(results)
        .serialize(id, "done");
    List<String> received = new ArrayList<>();
    RECEIVER.set(received::add);
    runWorker();
    runStep();
    assertEquals(List.of("rcph:e:_w=="), received);
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(step));
  }

  @Test
  void nullResultBindsAndRuns() {
    submit(2, () -> {});
    UUID step = addStep(id);
    doReturn(SerializedJobResult.empty()).when(results).serialize(id, "done");
    List<String> received = new ArrayList<>();
    RECEIVER.set(received::add);
    runWorker();
    runStep();
    assertEquals(Collections.singletonList(null), received);
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(step));
  }

  @ParameterizedTest
  @ValueSource(strings = {"truncated", "oversized", "undecryptable", "primitive"})
  void unavailableArgumentDeadLettersWithoutRetryAndCancelsRemainingChain(String reason) {
    submit(2, () -> {});
    boolean primitive = reason.equals("primitive");
    UUID step = primitive ? addStep(id, "receiveInt", "(I)V") : addStep(id);
    UUID last = addStep(step);
    var calls = new AtomicInteger();
    RECEIVER.set(value -> calls.incrementAndGet());
    EncryptionTestKit.install(reason.equals("undecryptable"));
    try {
      SerializedJobResult result =
          switch (reason) {
            case "primitive" -> SerializedJobResult.empty();
            case "truncated" -> SerializedJobResult.truncated("{}");
            case "oversized" ->
                new SerializedJobResult("\"" + "x".repeat(110_000) + "\"", String.class.getName());
            case "undecryptable" ->
                new SerializedJobResult(
                    PayloadEncryptor.encryptJsonColumn(
                        "\"done\"", true, EncryptionTarget.rowBound(ProtectedSurface.RESULT, step)),
                    String.class.getName());
            default -> throw new AssertionError(reason);
          };
      doReturn(result).when(results).serialize(id, "done");
      runWorker();
      assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(id));
      var payload = store.findById(step).orElseThrow().getPayload();
      assertEquals(primitive ? null : List.of(0), payload.runtimeArgIndexes());
      runStep();
      assertEquals(0, calls.get());
      assertEquals(JobStatus.FAILED, store.getJobStatus(step));
      assertEquals(JobStatus.CANCELED, store.getJobStatus(last));
      assertTrue(events.stream().anyMatch(JobDlqEvent.class::isInstance));
      verify(store, never()).retryClaim(any());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void keyOutageDuringResultBindingRetriesCompletionOnly() {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID step = addStep(id);
    var provider = mock(KeyProvider.class);
    var key = new EncryptionTestKit.Provider().currentKey();
    when(provider.currentKey()).thenReturn(key);
    when(provider.keyById(key.keyId()))
        .thenThrow(new KeyProviderUnavailableException("provider down"))
        .thenReturn(key);
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()),
        EncryptionTestKit.ALGORITHM_ID,
        provider,
        true);
    try {
      runWorker();
      assertEquals(1, bodies.get());
      assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(id));
      verify(provider, atLeast(2)).keyById(key.keyId());
      var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
      verify(store).commitCompletion(plan.capture());
      String stored = plan.getValue().dependencies().get(0).payload();
      assertFalse(stored.contains("done"));
      assertEquals(List.of("done"), store.findById(step).orElseThrow().getPayload().args());
    } finally {
      EncryptionHolder.disable();
    }
  }

  private UUID addBranch(ConditionType type) {
    var child = new JobEntity();
    child.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    child.setStatus(JobStatus.PENDING);
    child.setScheduledTime(Instant.parse("9999-12-31T00:00:00Z"));
    child.setPayload(store.findById(id).orElseThrow().getPayload());
    var childId = store.create(child).getId();
    registerBranch(childId, type);
    return childId;
  }

  private void registerBranch(UUID childId, ConditionType type) {
    var condition = new WorkflowConditionEntity();
    condition.setId(UUID.randomUUID());
    condition.setChildJobId(childId);
    condition.setConditionType(type);
    when(conditions.findConditionsByParentJobId(id)).thenReturn(List.of(condition));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 7})
  void keyOutageRetriesOnlyBranchSelection(int failures) {
    assertBranchRecovery(new KeyProviderUnavailableException("provider down"), failures);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void keyOutageLoadingABranchKeepsTheResultEvenIfNoConditionReadsIt(boolean wrapped) {
    var outage = new KeyProviderUnavailableException("provider down");
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID child = addBranch(ConditionType.SUCCESS);
    when(evaluator.evaluate(any(), any())).thenReturn(true);
    var reads = new AtomicInteger();
    doAnswer(
            call -> {
              if (reads.incrementAndGet() <= 7) {
                throw wrapped ? new IllegalStateException(outage) : outage;
              }
              return call.callRealMethod();
            })
        .when(store)
        .findStoredJob(child);

    runWorker();

    assertEquals(1, bodies.get());
    assertEquals(8, reads.get());
    var row = store.findById(id).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, row.getStatus());
    assertEquals("\"done\"", row.getJobResult());
    assertEquals(clock.instant(), store.findById(child).orElseThrow().getScheduledTime());
    verify(metrics, never()).successFinalizationMinimal(id, row.getPublicJobType());
  }

  @Test
  void unsupportedEnvelopeRetriesOnlyBranchSelection() {
    assertBranchRecovery(new UnsupportedEnvelopeVersionException(2, 1), 1);
  }

  private void assertBranchRecovery(RuntimeException failure, int failures) {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID child = addBranch(ConditionType.CUSTOM);
    var evaluations = new AtomicInteger();
    when(evaluator.evaluate(any(), any()))
        .thenAnswer(
            call -> {
              if (evaluations.incrementAndGet() <= failures) throw failure;
              return call.getArgument(1, JobEntity.class).getJobResult() != null;
            });

    runWorker();

    assertEquals(1, bodies.get());
    assertEquals(failures + 1, evaluations.get());
    var row = store.findById(id).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, row.getStatus());
    assertEquals(0, row.getAttempts());
    assertNotNull(row.getJobResult());
    assertEquals(clock.instant(), store.findById(child).orElseThrow().getScheduledTime());
    assertFalse(events.stream().anyMatch(JobRetryingEvent.class::isInstance));
    if (failures > 5) verify(metrics).successFinalizationStuck(id, row.getPublicJobType());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 7})
  void revocationStopsBranchRetriesDuringKeyOutage(int revokeAt) {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID child = addBranch(ConditionType.CUSTOM);
    var attempt = activeAttempt();
    var evaluations = new AtomicInteger();
    when(evaluator.evaluate(any(), any()))
        .thenAnswer(
            call -> {
              int count = evaluations.incrementAndGet();
              assertTrue(count <= revokeAt);
              if (count == revokeAt) attempt.revoke();
              throw new KeyProviderUnavailableException("provider down");
            });

    runWorker();

    assertEquals(1, bodies.get());
    assertEquals(revokeAt, evaluations.get());
    assertEquals(JobStatus.RUNNING, store.findById(id).orElseThrow().getStatus());
    assertEquals(JobStatus.PENDING, store.findById(child).orElseThrow().getStatus());
    verify(store, never()).commitCompletion(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void resultBranchKeepsTheReturnedValueAfterFullWriteRetries(boolean failFallbackLookup) {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID child = addBranch(ConditionType.RESULT_VALUE);
    when(evaluator.evaluate(any(), any()))
        .thenAnswer(call -> call.getArgument(1, JobEntity.class).getJobResult() != null);
    if (failFallbackLookup) {
      var branches = conditions.findConditionsByParentJobId(id);
      var reads = new AtomicInteger();
      when(conditions.findConditionsByParentJobId(id))
          .thenAnswer(
              call -> {
                if (reads.incrementAndGet() == 6) throw new IllegalStateException("read failed");
                return branches;
              });
    }
    var commits = new AtomicInteger();
    doAnswer(
            call -> {
              if (commits.incrementAndGet() <= 5) {
                throw new RatchetTransientStoreException("commit unavailable");
              }
              return call.callRealMethod();
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertEquals(1, bodies.get());
    assertEquals(6, commits.get());
    var row = store.findById(id).orElseThrow();
    assertEquals("\"done\"", row.getJobResult());
    verify(metrics, never()).successFinalizationMinimal(id, row.getPublicJobType());
    if (failFallbackLookup) verify(metrics).successFinalizationStuck(id, row.getPublicJobType());
    assertEquals(clock.instant(), store.findById(child).orElseThrow().getScheduledTime());
  }

  @Test
  void successPersistsOneOutcome() {
    submit(2, () -> {});
    runWorker();
    assertOutcome(
        JobStatus.SUCCEEDED,
        0,
        JobExecutionEntity.ExecutionStatus.SUCCEEDED,
        null,
        JobStartedEvent.class,
        JobCompletedEvent.class);
    assertEquals(1, callbacks.get());
  }

  private void takeOver() {
    assertTrue(store.resetRunningJob(id, "node-a", claim.claimSeq()));
    assertTrue(store.tryPickUpJob(id, "node-b"));
  }

  @Test
  void successAfterTakeoverCannotCommit() {
    submit(2, this::takeOver);
    var attempt = activeAttempt();
    runWorker();
    assertTrue(attempt.isSuperseded());
    assertFalse(attempt.isRevoked());
    assertOutcome(
        JobStatus.RUNNING,
        0,
        JobExecutionEntity.ExecutionStatus.FAILED,
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
        JobStartedEvent.class);
    assertEquals("node-b", store.findById(id).orElseThrow().getPickedBy());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cancellationIsRecordedExactlyOnce(boolean duringBody) {
    submit(
        2,
        () -> {
          if (duringBody) assertTrue(store.cancelJob(id));
        });
    if (!duringBody)
      doAnswer(
              i -> {
                assertTrue(store.cancelJob(id));
                return i.callRealMethod();
              })
          .when(store)
          .commitCompletion(any());
    runWorker();
    assertOutcome(
        JobStatus.CANCELED,
        0,
        JobExecutionEntity.ExecutionStatus.CANCELED,
        "Job was canceled during execution - result discarded",
        JobStartedEvent.class);
    assertEquals(0, callbacks.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void failedBodyChargesOneAttempt(boolean canRetry) {
    submit(
        canRetry ? 2 : 0,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    runWorker();
    assertOutcome(
        canRetry ? JobStatus.PENDING : JobStatus.FAILED,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.IllegalStateException: fixture failure",
        canRetry
            ? new Class<?>[] {JobStartedEvent.class, JobRetryingEvent.class}
            : new Class<?>[] {JobStartedEvent.class, JobFailedEvent.class, JobDlqEvent.class});
    verify(store, times(canRetry ? 1 : 0)).retryClaim(firstClaimRetry());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void lostSuccessReplyChecksItsOwnCommitToken(boolean takeoverWins) {
    submit(2, () -> {});
    doAnswer(
            i -> {
              if (takeoverWins) takeOver();
              i.callRealMethod();
              throw new RatchetTransientStoreException("lost reply");
            })
        .doCallRealMethod()
        .when(store)
        .commitCompletion(any());
    var failedRead = new RatchetTransientStoreException("confirmation unavailable");
    doThrow(failedRead, failedRead, failedRead)
        .doCallRealMethod()
        .when(store)
        .wasCompletionCommitted(eq(id), eq(JobStatus.SUCCEEDED), eq(claim.claimSeq()), any());
    runWorker();
    // Two confirmation backoffs (25 and 50 ms) and one finalizer retry (25 ms).
    assertEquals(Duration.ofMillis(100).toNanos(), scheduler.nanoTime());
    var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(store, atLeastOnce()).commitCompletion(plan.capture());
    UUID originalToken = plan.getAllValues().get(0).commitToken();
    assertNotNull(originalToken);
    var confirmationTokens = ArgumentCaptor.forClass(UUID.class);
    // All confirmation reads, including the three that throw, address the original claim.
    verify(store, times(4)).wasCompletionCommitted(any(), any(), anyLong(), any());
    verify(store, times(4))
        .wasCompletionCommitted(
            eq(id), eq(JobStatus.SUCCEEDED), eq(claim.claimSeq()), confirmationTokens.capture());
    assertEquals(Collections.nCopies(4, originalToken), confirmationTokens.getAllValues());
    if (takeoverWins) {
      assertEquals(0, callbacks.get());
      assertOutcome(
          JobStatus.RUNNING,
          0,
          JobExecutionEntity.ExecutionStatus.FAILED,
          JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
          JobStartedEvent.class);
    } else {
      assertEquals(1, callbacks.get());
      verify(store, times(2)).saveExecution(any());
      verify(store).commitCompletion(any());
      assertOutcome(
          JobStatus.SUCCEEDED,
          0,
          JobExecutionEntity.ExecutionStatus.SUCCEEDED,
          null,
          JobStartedEvent.class,
          JobCompletedEvent.class);
    }
  }

  @Test
  void lateConfirmationOfMinimalSuccessKeepsTheMinimalOutcome() {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    var minimalToken = new AtomicReference<UUID>();
    doAnswer(
            call -> {
              JobCompletionPlan plan = call.getArgument(0);
              if ("\"done\"".equals(plan.resultJson())) throw refusedText();
              minimalToken.set(plan.commitToken());
              call.callRealMethod();
              throw new RatchetTransientStoreException("minimal commit reply lost");
            })
        .when(store)
        .commitCompletion(any());
    var minimalReads = new AtomicInteger();
    doAnswer(
            call -> {
              UUID token = call.getArgument(3);
              if (token.equals(minimalToken.get()) && minimalReads.incrementAndGet() <= 3) {
                throw new RatchetTransientStoreException("confirmation unavailable");
              }
              return call.callRealMethod();
            })
        .when(store)
        .wasCompletionCommitted(eq(id), eq(JobStatus.SUCCEEDED), eq(claim.claimSeq()), any());

    runWorker();

    assertEquals(1, bodies.get());
    assertNotNull(minimalToken.get());
    verify(store, times(4))
        .wasCompletionCommitted(id, JobStatus.SUCCEEDED, claim.claimSeq(), minimalToken.get());
    verify(store).commitCompletion(argThat(plan -> "\"done\"".equals(plan.resultJson())));
    verify(store, times(2)).commitCompletion(any());
    var row = store.findById(id).orElseThrow();
    assertEquals(SerializedJobResult.TRUNCATED_RESULT_TYPE, row.getResultType());
    verify(metrics, never()).successFinalizationStuck(any(), any());
    verify(metrics).successFinalizationMinimal(id, row.getPublicJobType());
    assertEquals(1, callbacks.get());
    assertOutcome(
        JobStatus.SUCCEEDED,
        0,
        JobExecutionEntity.ExecutionStatus.SUCCEEDED,
        null,
        JobStartedEvent.class,
        JobCompletedEvent.class);
  }

  @Test
  void openCircuitReleasesWithoutCharging() {
    when(resilience.isServiceAvailable(anyString())).thenReturn(false);
    submit(1, () -> fail("The body must not run after the circuit opens"));
    runWorker();
    var row = store.findById(id).orElseThrow();
    assertEquals(JobStatus.PENDING, row.getStatus());
    assertEquals(0, row.getAttempts());
    assertTrue(store.findExecutionsByJobId(id, 1, 0).isEmpty());
    assertTrue(events.isEmpty());
    verify(store, never()).retryClaim(any());
  }

  @Test
  void continuationPersistsCounterAndReleasesWithoutCharging() {
    record StateKey(UUID jobId, String namespace) {}

    String namespace = "ratchet.continuation";
    var rows = new HashMap<StateKey, JobStateStore.VersionedState>();
    var state = mock(JobStateStore.class);
    doReturn(Optional.of(state)).when(store).capability(JobStateStore.class);
    when(state.getState(any(), anyString()))
        .thenAnswer(
            i -> Optional.ofNullable(rows.get(new StateKey(i.getArgument(0), i.getArgument(1)))));
    when(state.initState(any(), anyString(), anyString(), anyLong()))
        .thenAnswer(
            i -> {
              var key = new StateKey(i.getArgument(0), i.getArgument(1));
              var row = new JobStateStore.VersionedState(i.getArgument(2), 0);
              return rows.putIfAbsent(key, row) == null
                  ? JobStateStore.StateWriteResult.UPDATED
                  : JobStateStore.StateWriteResult.VERSION_CONFLICT;
            });
    submit(2, () -> JobContext.current().requestContinuation(Duration.ofSeconds(4)));
    runWorker();
    assertOutcome(
        JobStatus.PENDING,
        0,
        JobExecutionEntity.ExecutionStatus.SUCCEEDED,
        null,
        JobStartedEvent.class);
    assertEquals(
        clock.instant().plusSeconds(4), store.findById(id).orElseThrow().getScheduledTime());
    verify(state).initState(eq(id), eq(namespace), anyString(), eq(claim.claimSeq()));
    var counter = state.getState(id, namespace).orElseThrow();
    assertEquals(0, counter.version());
    try (var reader = Json.createReader(new StringReader(counter.json()))) {
      var stamp = reader.readObject();
      assertEquals(1L, stamp.getJsonNumber("count").longValueExact());
      assertEquals(claim.claimSeq(), stamp.getJsonNumber("claimSeq").longValueExact());
    }
    assertEquals(0, callbacks.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rescheduleFailureRecoversWithoutASecondCharge(boolean writeLanded) {
    submit(
        2,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    doAnswer(
            i -> {
              if (writeLanded) i.callRealMethod();
              throw new RatchetTransientStoreException("lost retry acknowledgement");
            })
        .doCallRealMethod()
        .when(store)
        .retryClaim(firstClaimRetry());
    runWorker();
    scheduler.advance(Duration.ofSeconds(15));
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.IllegalStateException: fixture failure",
        writeLanded
            ? new Class<?>[] {JobStartedEvent.class}
            : new Class<?>[] {JobStartedEvent.class, JobRetryingEvent.class});
    verify(store, times(2)).retryClaim(firstClaimRetry());
  }

  @Test
  void watchdogWinsWhenTheBodyOutlivesItsTimeout() {
    submit(2, () -> scheduler.advance(Duration.ofSeconds(30)));
    runWorker();
    scheduler.advance(Duration.ZERO);
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
        JobStartedEvent.class,
        JobExecutionTimedOutEvent.class,
        JobRetryingEvent.class);
    assertEquals(0, callbacks.get());
  }

  /** The timeout covers the body. A slow success write does not turn the job into a timeout. */
  @Test
  void workerKeepsTheAttemptWhenOnlyItsSuccessWriteOutlivesTheTimeout() {
    submit(2, () -> {});
    doAnswer(
            i -> {
              scheduler.advance(Duration.ofSeconds(30));
              return i.callRealMethod();
            })
        .doCallRealMethod()
        .when(store)
        .commitCompletion(any());
    runWorker();
    scheduler.advance(Duration.ZERO);
    assertOutcome(
        JobStatus.SUCCEEDED,
        0,
        JobExecutionEntity.ExecutionStatus.SUCCEEDED,
        null,
        JobStartedEvent.class,
        JobCompletedEvent.class);
    assertEquals(1, callbacks.get());
  }

  /**
   * The worker already owns the timeout here. It must end the attempt, not wait for the watchdog.
   */
  @Test
  void cooperativeStopWhileTheResultIsPreparedEndsTheAttempt() {
    submit(2, () -> scheduler.advance(Duration.ofSeconds(25)));
    doAnswer(
            i -> {
              JobContext.current().throwIfCancellationRequested();
              return i.callRealMethod();
            })
        .when(results)
        .serialize(any(), any());
    runWorker();
    // The clock has not reached the hard timeout, so only the worker can have done this.
    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=PENDING attempts=1",
        "status=%s attempts=%s".formatted(row.getStatus(), row.getAttempts()));
  }

  @Test
  void cooperativeStopBeforeHardTimeoutChargesOnlyOnce() {
    submit(
        2,
        () -> {
          scheduler.advance(Duration.ofSeconds(25));
          JobContext.current().throwIfCancellationRequested();
        });
    runWorker();
    scheduler.advance(Duration.ofSeconds(5));
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "run.ratchet.api.exception.CancellationRequestedException: Cancellation requested for job "
            + id,
        JobStartedEvent.class,
        JobExecutionTimedOutEvent.class,
        JobRetryingEvent.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cooperativeStopFinishesAfterWorkerExit(boolean cancelWins) {
    submit(
        2,
        () -> {
          scheduler.advance(Duration.ofSeconds(25));
          JobContext.current().throwIfCancellationRequested();
        });
    var unavailable = new AtomicBoolean(true);
    doAnswer(
            i -> {
              if (unavailable.get()) throw new RatchetTransientStoreException("retry unavailable");
              return i.callRealMethod();
            })
        .when(store)
        .retryClaim(firstClaimRetry());
    runWorker();
    assertEquals(JobStatus.RUNNING, store.getJobStatus(id));
    assertEquals(0, store.currentClaim(id).orElseThrow().attempts());
    if (cancelWins) assertTrue(store.cancelJob(id));
    unavailable.set(false);
    scheduler.advance(Duration.ofSeconds(10));
    assertOutcome(
        cancelWins ? JobStatus.CANCELED : JobStatus.PENDING,
        cancelWins ? 0 : 1,
        cancelWins
            ? JobExecutionEntity.ExecutionStatus.CANCELED
            : JobExecutionEntity.ExecutionStatus.FAILED,
        cancelWins
            ? "Job was canceled during execution - result discarded"
            : "run.ratchet.api.exception.CancellationRequestedException: Cancellation requested for"
                + " job "
                + id,
        cancelWins
            ? new Class<?>[] {JobStartedEvent.class}
            : new Class<?>[] {
              JobStartedEvent.class, JobExecutionTimedOutEvent.class, JobRetryingEvent.class
            });
    verify(store, atLeastOnce()).retryClaim(firstClaimRetry());
  }

  @Test
  void owedRetryWaitsForTheStoreAfterWorkerExit() {
    submit(
        2,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    var unavailable = new AtomicBoolean(true);
    var writeCalls = new AtomicInteger();
    doAnswer(
            i -> {
              writeCalls.incrementAndGet();
              if (unavailable.get()) throw new RatchetTransientStoreException("write unavailable");
              return i.callRealMethod();
            })
        .when(store)
        .retryClaim(firstClaimRetry());
    runWorker();
    assertEquals(JobStatus.RUNNING, store.getJobStatus(id));
    assertEquals(0, store.currentClaim(id).orElseThrow().attempts());
    int writesBeforeDrain = writeCalls.get();
    scheduler.advance(AttemptWrites.FIRST_RETRY_DELAY);
    assertEquals(writesBeforeDrain + 1, writeCalls.get());
    assertEquals(JobStatus.RUNNING, store.getJobStatus(id));
    unavailable.set(false);
    scheduler.advance(Duration.ofSeconds(20));
    assertEquals(writesBeforeDrain + 2, writeCalls.get());
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.IllegalStateException: fixture failure",
        JobStartedEvent.class,
        JobRetryingEvent.class);
    verify(store, times(writesBeforeDrain + 2)).retryClaim(firstClaimRetry());
  }

  @Test
  void observerSavesFailedHistoryAfterTheRetriedWorkerExits() {
    submit(
        2,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    var available = new AtomicBoolean(false);
    var firstEnd = new AtomicReference<Instant>();
    var successfulSaves = new AtomicInteger();
    doAnswer(
            invocation -> {
              JobExecutionEntity execution = invocation.getArgument(0);
              firstEnd.compareAndSet(null, execution.getEndedAt());
              if (!available.get()) throw new RatchetTransientStoreException("audit unavailable");
              successfulSaves.incrementAndGet();
              return invocation.callRealMethod();
            })
        .when(store)
        .saveExecution(
            argThat(
                execution -> execution.getStatus() == JobExecutionEntity.ExecutionStatus.FAILED));

    runWorker();
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.RUNNING,
        null,
        JobStartedEvent.class,
        JobRetryingEvent.class);
    UUID executionId = store.findLatestExecution(id).orElseThrow().getId();
    assertNotNull(firstEnd.get());
    available.set(true);
    scheduler.advance(AttemptWrites.FIRST_RETRY_DELAY);

    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.IllegalStateException: fixture failure",
        JobStartedEvent.class,
        JobRetryingEvent.class);
    var saved = store.findLatestExecution(id).orElseThrow();
    assertEquals(executionId, saved.getId());
    assertEquals(firstEnd.get(), saved.getEndedAt());
    assertEquals(1, successfulSaves.get());
    verify(store).retryClaim(firstClaimRetry());
  }

  @Test
  void shutdownRevokesWorkerAfterResettingItsClaim() throws Exception {
    var manager = new JobStateManager(store, () -> "node-a");
    var coordinator =
        new JobExecutionCoordinator(
            null, manager, mock(RetryBufferDrainer.class), service, mock(JobStateFlusher.class));
    var revokedAtCancellation = new AtomicBoolean();
    doAnswer(
            invocation -> {
              var handles = (JobTimeoutHandler.TimeoutHandles) invocation.callRealMethod();
              return new JobTimeoutHandler.TimeoutHandles(
                  handles.soft(),
                  handles.cancellationRequest(),
                  handles.hard(),
                  handles.attempt(),
                  () -> {
                    // FutureTask.done cancels its timeout handles synchronously.
                    revokedAtCancellation.set(handles.attempt().isRevoked());
                    handles.untrack().run();
                  });
            })
        .when(watchdog)
        .scheduleTimeoutMonitoring(any(), any(), eq(scheduler), any(), any());
    var result = submit(1, coordinator::shutdown);
    var attempt = activeAttempt();
    doAnswer(
            invocation -> {
              assertFalse(attempt.isRevoked());
              assertFalse(result.future().isCancelled());
              return invocation.callRealMethod();
            })
        .when(store)
        .resetRunningJobs("node-a");
    runWorker();
    verify(store).resetRunningJobs("node-a");
    assertTrue(revokedAtCancellation.get());
    assertTrue(attempt.isRevoked());
    assertTrue(result.future().isCancelled());
    assertOutcome(
        JobStatus.PENDING,
        0,
        JobExecutionEntity.ExecutionStatus.FAILED,
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
        JobStartedEvent.class);
    assertNull(store.findById(id).orElseThrow().getPickedBy());
    assertTrue(service.awaitIdle(Duration.ZERO));
    assertEquals(0, callbacks.get());
  }

  @Test
  void parkedPermitUsesTheStoresUnchargedClaimTransition() {
    Instant scheduled = clock.instant().plusMillis(PERMIT_RETRY_MS);
    permits.acquire =
        () -> {
          assertTrue(store.releaseClaim(id, "parked for permit", scheduled, 0, claim.claimSeq()));
          return AcquireResult.AT_CAPACITY;
        };
    submit(2, RESOURCE, () -> fail("parked job executed its body"));

    runWorker();

    assertPermitDeferred(JobStatus.PENDING, scheduled);
    assertEquals(1, permits.acquisitions);
    assertEquals(0, permits.releaseAttempts);
    assertFalse(permits.useOpen);
    verify(store, times(1)).releaseClaim(eq(id), anyString(), any(), eq(0), eq(claim.claimSeq()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void supersededPermitCannotRescheduleAClaimItLost(boolean newOwner) {
    permits.acquire =
        () -> {
          if (newOwner) {
            takeOver();
          } else {
            assertTrue(store.cancelJob(id));
            assertTrue(store.currentClaim(id).isEmpty());
          }
          return AcquireResult.SUPERSEDED;
        };
    submit(2, RESOURCE, () -> fail("superseded job executed its body"));
    Instant originalSchedule = clock.instant();
    Instant scheduled = originalSchedule.plusMillis(PERMIT_RETRY_MS);
    String reason = "Waiting for resource: " + RESOURCE;
    doAnswer(
            invocation -> {
              boolean accepted = (boolean) invocation.callRealMethod();
              assertFalse(accepted);
              return accepted;
            })
        .when(store)
        .releaseClaim(id, reason, scheduled, 0, claim.claimSeq());

    runWorker();

    if (newOwner) {
      assertNewOwner(originalSchedule);
    } else {
      var canceled = assertPermitDeferred(JobStatus.CANCELED, originalSchedule);
      assertNull(canceled.getLastError());
      assertTrue(store.wasCanceledUnderClaim(id, claim.claimSeq()));
    }
    assertEquals(1, permits.acquisitions);
    assertEquals(0, permits.releaseAttempts);
    assertFalse(permits.useOpen);
    verify(store).releaseClaim(id, reason, scheduled, 0, claim.claimSeq());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void uncertainPermitAcquireReleasesEvenIfTheClaimWasRevoked(boolean revoked) {
    submit(2, RESOURCE, () -> fail("job executed after a transient permit failure"));
    var attempt = activeAttempt();
    Instant originalSchedule = clock.instant();
    permits.failNextRelease = true;
    permits.acquire =
        () -> {
          if (permits.acquisitions == JobTask.TRANSIENT_STORE_TRIES) {
            // The permit insert committed, but the worker never received its result.
            permits.held = true;
            if (revoked) {
              takeOver();
              attempt.revoke();
            }
          }
          throw new RatchetTransientStoreException("permit acquire reply lost");
        };
    var scheduled = ArgumentCaptor.forClass(Instant.class);

    runWorker();

    assertEquals(revoked, attempt.isRevoked());
    assertEquals(JobTask.TRANSIENT_STORE_TRIES, permits.acquisitions);
    assertEquals(1, permits.releaseAttempts);
    assertEquals(0, permits.releases);
    assertTrue(permits.held);
    assertFalse(permits.useOpen);
    verify(store)
        .releaseClaim(
            eq(id),
            eq("Permit check failed transiently for resource: " + RESOURCE),
            scheduled.capture(),
            eq(0),
            eq(claim.claimSeq()));
    assertEquals(clock.instant().plusMillis(PERMIT_RETRY_MS), scheduled.getValue());
    if (revoked) assertNewOwner(originalSchedule);
    else assertPermitDeferred(JobStatus.PENDING, scheduled.getValue());

    scheduler.advance(PermitReleases.FIRST_RETRY_DELAY);
    assertEquals(2, permits.releaseAttempts);
    assertEquals(1, permits.releases);
    assertFalse(permits.held);
    scheduler.advance(PermitReleases.FIRST_RETRY_DELAY);
    assertEquals(2, permits.releaseAttempts);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void finalizedLiveBodyKeepsPermitUntilExit(boolean canceled) {
    var ranThroughFinalization = new AtomicBoolean();
    permits.acquire = () -> AcquireResult.ACQUIRED;
    submit(
        2,
        RESOURCE,
        () -> {
          assertTrue(permits.held);
          assertTrue(permits.useOpen);
          if (canceled) {
            assertTrue(store.cancelJob(id));
          } else {
            scheduler.advance(Duration.ofSeconds(30));
          }
          assertEquals(canceled ? JobStatus.CANCELED : JobStatus.PENDING, store.getJobStatus(id));
          assertTrue(permits.held);
          assertTrue(permits.useOpen);
          assertEquals(0, permits.releaseAttempts);
          ranThroughFinalization.set(true);
        });

    runWorker();
    scheduler.advance(Duration.ZERO);

    assertTrue(ranThroughFinalization.get());
    assertFalse(permits.useOpen);
    assertFalse(permits.held);
    assertEquals(1, permits.acquisitions);
    assertEquals(1, permits.releaseAttempts);
    assertEquals(1, permits.releases);
    scheduler.advance(PermitReleases.FIRST_RETRY_DELAY);
    assertEquals(1, permits.releaseAttempts);
    if (canceled) {
      assertOutcome(
          JobStatus.CANCELED,
          0,
          JobExecutionEntity.ExecutionStatus.CANCELED,
          "Job was canceled during execution - result discarded",
          JobStartedEvent.class);
    } else {
      assertOutcome(
          JobStatus.PENDING,
          1,
          JobExecutionEntity.ExecutionStatus.FAILED,
          JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
          JobStartedEvent.class,
          JobExecutionTimedOutEvent.class,
          JobRetryingEvent.class);
    }
    assertEquals(0, callbacks.get());
  }

  private void assertNewOwner(Instant originalSchedule) {
    var row = assertPermitDeferred(JobStatus.RUNNING, originalSchedule);
    assertNull(row.getLastError());
    assertTrue(row.getClaimSeq() > claim.claimSeq());
    assertEquals("node-b", row.getPickedBy());
  }

  private JobEntity assertPermitDeferred(JobStatus status, Instant scheduled) {
    var row = store.findById(id).orElseThrow();
    assertEquals(status, row.getStatus());
    assertEquals(scheduled, row.getScheduledTime());
    assertEquals(0, row.getAttempts());
    assertTrue(store.findExecutionsByJobId(id, 1, 0).isEmpty());
    assertTrue(events.isEmpty());
    assertEquals(0, callbacks.get());
    verify(store, never()).retryClaim(any());
    return row;
  }

  @Test
  void releaseHandoffSurvivesWorkerExitWithoutCharging() {
    when(resilience.isServiceAvailable(anyString())).thenReturn(false);
    submit(1, () -> fail("open circuit executed payload"));
    var unavailable = new AtomicBoolean(true);
    doAnswer(
            i -> {
              if (unavailable.get())
                throw new RatchetTransientStoreException("release unavailable");
              return i.callRealMethod();
            })
        .when(store)
        .releaseClaim(eq(id), anyString(), any(), eq(0), eq(claim.claimSeq()));
    runWorker();
    assertEquals(JobStatus.RUNNING, store.getJobStatus(id));
    unavailable.set(false);
    scheduler.advance(Duration.ofSeconds(5));
    assertEquals(JobStatus.PENDING, store.getJobStatus(id));
    assertEquals(0, store.findById(id).orElseThrow().getAttempts());
    assertTrue(events.isEmpty());
    assertTrue(store.findExecutionsByJobId(id, 1, 0).isEmpty());
    verify(store, never()).retryClaim(any());
  }

  @Test
  void watchdogRetriesCancelAttributionAfterReadFailure() {
    submit(2, () -> scheduler.advance(Duration.ofSeconds(30)));
    var waiting = new AtomicBoolean(true);
    var failedReads = new AtomicInteger();
    doAnswer(
            i -> {
              assertTrue(store.cancelJob(id));
              return i.callRealMethod();
            })
        .when(store)
        .retryClaim(firstClaimRetry());
    doAnswer(
            i -> {
              if (waiting.get()) {
                failedReads.incrementAndGet();
                throw new RatchetTransientStoreException("cancel attribution unavailable");
              }
              return i.callRealMethod();
            })
        .when(store)
        .wasCanceledUnderClaim(id, claim.claimSeq());
    runWorker();
    assertTrue(failedReads.get() > 0);
    assertEquals(
        JobExecutionEntity.ExecutionStatus.FAILED,
        store.findLatestExecution(id).orElseThrow().getStatus());
    waiting.set(false);
    scheduler.advance(Duration.ofSeconds(10));
    assertOutcome(
        JobStatus.CANCELED,
        0,
        JobExecutionEntity.ExecutionStatus.CANCELED,
        "Job was canceled during execution - result discarded",
        JobStartedEvent.class);
    verify(store, atLeast(failedReads.get() + 1)).wasCanceledUnderClaim(id, claim.claimSeq());
    assertEquals(0, callbacks.get());
  }

  @Test
  void timeoutRespectsRetryPolicyVeto() {
    when(retries.shouldRetry(eq(1), any(TimeoutException.class))).thenReturn(false);
    submit(2, () -> scheduler.advance(Duration.ofSeconds(30)));
    runWorker();
    scheduler.advance(Duration.ZERO);
    assertOutcome(
        JobStatus.FAILED,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        JobExecutionEntity.RESULT_DISCARDED_ERROR_MESSAGE,
        JobStartedEvent.class,
        JobExecutionTimedOutEvent.class,
        JobFailedEvent.class,
        JobDlqEvent.class);
    verify(retries).shouldRetry(eq(1), any(TimeoutException.class));
    verify(store, never()).retryClaim(any());
    verify(store)
        .commitCompletion(
            argThat(
                plan ->
                    plan.jobId().equals(id)
                        && plan.attempts() == 1
                        && plan.expectedClaimSeq().equals(claim.claimSeq())));
  }

  @Test
  void failureHeldByWorkerExcludesWatchdogCharge() {
    submit(
        2,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    doAnswer(
            i -> {
              scheduler.advance(Duration.ofSeconds(30));
              return i.callRealMethod();
            })
        .when(store)
        .retryClaim(firstClaimRetry());
    runWorker();
    assertOutcome(
        JobStatus.PENDING,
        1,
        JobExecutionEntity.ExecutionStatus.FAILED,
        "java.lang.IllegalStateException: fixture failure",
        JobStartedEvent.class,
        JobRetryingEvent.class);
    verify(store, times(1)).retryClaim(firstClaimRetry());
  }

  /**
   * What the stores throw from a refused write, as seen on real databases. With the first two, the
   * read that confirms the commit works and says "not committed". With the last one it fails too.
   */
  private enum Refusal {
    /** A PostgreSQL restart or failover ended the session. The pool then opens a new one. */
    POSTGRESQL_SESSION_ENDED(
        "57P01", 0, "FATAL: terminating connection due to administrator command"),
    SQLSERVER_READ_ONLY(
        "S0001", 3906, "Failed to update database because the database is read-only."),
    POSTGRESQL_READ_ONLY("25006", 0, "cannot execute UPDATE in a read-only transaction");

    private final String state;
    private final int code;
    private final String message;

    Refusal(String state, int code, String message) {
      this.state = state;
      this.code = code;
      this.message = message;
    }

    RuntimeException error() {
      return new PersistenceException(
          "could not execute statement", new SQLException(message, state, code));
    }
  }

  /** PostgreSQL cannot keep some JSON text, such as a null character. No later try changes that. */
  private static RuntimeException refusedText() {
    return new PersistenceException(
        new SQLException("unsupported Unicode escape sequence", "22P05"));
  }

  /** Every write fails while the flag is set. */
  private void failWritesWhile(AtomicBoolean unavailable, Refusal refusal) {
    Answer<?> answer =
        call -> {
          if (unavailable.get()) throw refusal.error();
          return call.callRealMethod();
        };
    doAnswer(answer).when(store).commitCompletion(any());
    doAnswer(answer).when(store).retryClaim(any());
    doAnswer(answer).when(store).saveExecution(any());
    if (refusal == Refusal.POSTGRESQL_READ_ONLY) {
      doAnswer(answer).when(store).wasCompletionCommitted(any(), any(), anyLong(), any());
    }
  }

  private void assertSucceededAfterOneBody(AtomicInteger bodies) {
    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=SUCCEEDED bodies=1 attempts=0 onSuccess=1 onFailure=0",
        "status=%s bodies=%s attempts=%s onSuccess=%s onFailure=%s"
            .formatted(
                row.getStatus(),
                bodies.get(),
                row.getAttempts(),
                callbacks.get(),
                FAILURE_CALLBACKS.get()),
        () -> "lastError=" + row.getLastError());
  }

  /** The store was away; nothing was wrong with the result, so it must be saved too. */
  private void assertResultSaved() {
    assertEquals("\"done\"", store.findById(id).orElseThrow().getJobResult());
  }

  @ParameterizedTest
  @EnumSource(
      value = Refusal.class,
      names = {"POSTGRESQL_SESSION_ENDED", "SQLSERVER_READ_ONLY"})
  void readOnlyStoreDoesNotFailAJobWhoseBodySucceeded(Refusal refusal) {
    var bodies = new AtomicInteger();
    var readOnly = new AtomicBoolean();
    submit(
        2,
        () -> {
          bodies.incrementAndGet();
          readOnly.set(true);
        });
    failWritesWhile(readOnly, refusal);
    scheduler.schedule(() -> readOnly.set(false), 10, TimeUnit.SECONDS);

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
  }

  @ParameterizedTest
  @EnumSource(
      value = Refusal.class,
      names = {"POSTGRESQL_SESSION_ENDED", "SQLSERVER_READ_ONLY"})
  void storeRecoveringBeforeTheRetryWriteDoesNotRunTheBodyAgain(Refusal refusal) throws Exception {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doThrow(refusal.error()).doCallRealMethod().when(store).commitCompletion(any());

    runWorker();
    scheduler.advance(Duration.ofSeconds(1));
    for (JobClaimDto next : store.claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-a")) {
      assertFalse(service.execute(next, "platform").isRejected());
      runWorker();
    }

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
  }

  @Test
  void readOnlyStoreThatAlsoRefusesTheConfirmReadKeepsTheSuccess() {
    var bodies = new AtomicInteger();
    var readOnly = new AtomicBoolean();
    submit(
        2,
        () -> {
          bodies.incrementAndGet();
          readOnly.set(true);
        });
    failWritesWhile(readOnly, Refusal.POSTGRESQL_READ_ONLY);
    scheduler.schedule(() -> readOnly.set(false), 10, TimeUnit.SECONDS);

    runWorker();

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void successWaitingForTheStoreOutlivesTheJobTimeout(boolean transientFailure) {
    var bodies = new AtomicInteger();
    var readOnly = new AtomicBoolean();
    submit(
        2,
        () -> {
          bodies.incrementAndGet();
          readOnly.set(true);
        });
    Answer<?> unavailable =
        call -> {
          if (!readOnly.get()) return call.callRealMethod();
          throw transientFailure
              ? new RatchetTransientStoreException("store unavailable")
              : Refusal.POSTGRESQL_READ_ONLY.error();
        };
    doAnswer(unavailable).when(store).commitCompletion(any());
    doAnswer(unavailable).when(store).retryClaim(any());
    doAnswer(unavailable).when(store).wasCompletionCommitted(any(), any(), anyLong(), any());
    // The job may run for 30 seconds. The store is away for longer than that.
    scheduler.schedule(() -> readOnly.set(false), 45, TimeUnit.SECONDS);

    runWorker();
    scheduler.advance(Duration.ofMinutes(3));

    assertSucceededAfterOneBody(bodies);
  }

  @ParameterizedTest
  @EnumSource(Refusal.class)
  void readOnlyStoreDoesNotTakeAwayTheRetriesOfAFailedBody(Refusal refusal) {
    var readOnly = new AtomicBoolean();
    Instant failedAt = clock.instant();
    submit(
        2,
        () -> {
          readOnly.set(true);
          throw new IllegalStateException("fixture failure");
        });
    failWritesWhile(readOnly, refusal);
    scheduler.schedule(() -> readOnly.set(false), 10, TimeUnit.SECONDS);

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=PENDING attempts=1 onFailure=0",
        "status=%s attempts=%s onFailure=%s"
            .formatted(row.getStatus(), row.getAttempts(), FAILURE_CALLBACKS.get()));
    // The wait for the store must not move the retry: one second after the body failed.
    assertEquals(failedAt.plusSeconds(1), row.getScheduledTime());
  }

  /** The first store call of the retry can hang for a long time before it fails. */
  @Test
  void aSlowReadOfTheBatchDoesNotMoveTheRetry() {
    Instant failedAt = clock.instant();
    UUID batch = UUID.randomUUID();
    var slow = new AtomicBoolean();
    submit(
        2,
        () -> {
          slow.set(true);
          throw new IllegalStateException("fixture failure");
        });
    doAnswer(
            call -> {
              @SuppressWarnings("unchecked")
              var job = (Optional<JobEntity>) call.callRealMethod();
              job.ifPresent(
                  child -> {
                    child.setJobType(JobExecutionType.BATCH_CHILD);
                    child.setDependsOn(batch);
                  });
              return job;
            })
        .when(store)
        .findById(id);
    doAnswer(
            call -> {
              if (!slow.getAndSet(false)) return JobStatus.PENDING;
              scheduler.advance(Duration.ofSeconds(90));
              throw Refusal.POSTGRESQL_READ_ONLY.error();
            })
        .when(store)
        .getJobStatus(batch);

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    var row = store.findById(id).orElseThrow();
    assertEquals(JobStatus.PENDING, row.getStatus());
    assertEquals(1, row.getAttempts());
    assertEquals(failedAt.plusSeconds(1), row.getScheduledTime());
  }

  @ParameterizedTest
  @EnumSource(Refusal.class)
  void readOnlyStoreDoesNotFailAJobThatNeverStarted(Refusal refusal) {
    var bodies = new AtomicInteger();
    var readOnly = new AtomicBoolean();
    submit(2, bodies::incrementAndGet);
    failWritesWhile(readOnly, refusal);
    readOnly.set(true);
    scheduler.schedule(() -> readOnly.set(false), 10, TimeUnit.SECONDS);

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=PENDING bodies=0 onFailure=0",
        "status=%s bodies=%s onFailure=%s"
            .formatted(row.getStatus(), bodies.get(), FAILURE_CALLBACKS.get()));
  }

  /** The stores report a refused write as transient, so a start that fails costs no attempt. */
  @Test
  void aStartRefusedByAReadOnlyStoreIsNotChargedAndRunsLater() throws Exception {
    var bodies = new AtomicInteger();
    var readOnly = new AtomicBoolean(true);
    submit(2, bodies::incrementAndGet);
    Answer<?> answer =
        call -> {
          if (readOnly.get()) {
            throw new RatchetTransientStoreException(
                "the database is read-only", Refusal.SQLSERVER_READ_ONLY.error());
          }
          return call.callRealMethod();
        };
    doAnswer(answer).when(store).saveExecution(any());
    doAnswer(answer).when(store).releaseClaim(any(), any(), any(), anyInt(), anyLong());
    doAnswer(answer).when(store).retryClaim(any());
    scheduler.schedule(() -> readOnly.set(false), 10, TimeUnit.SECONDS);

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=PENDING bodies=0 attempts=0 onFailure=0",
        "status=%s bodies=%s attempts=%s onFailure=%s"
            .formatted(row.getStatus(), bodies.get(), row.getAttempts(), FAILURE_CALLBACKS.get()));

    scheduler.advance(Duration.ofSeconds(30));
    var next = store.claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-a");
    assertEquals(1, next.size());
    assertFalse(service.execute(next.get(0), "platform").isRejected());
    runWorker();
    assertSucceededAfterOneBody(bodies);
  }

  @Test
  void aResultTheStoreRefusesEndsAsSuccessWithoutTheResult() {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    UUID step = addStep(id);
    List<String> received = new ArrayList<>();
    RECEIVER.set(received::add);
    doAnswer(
            call -> {
              JobCompletionPlan plan = call.getArgument(0);
              if (!"\"done\"".equals(plan.resultJson())) return call.callRealMethod();
              throw refusedText();
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertSucceededAfterOneBody(bodies);
    assertEquals(
        SerializedJobResult.TRUNCATED_RESULT_TYPE,
        store.findById(id).orElseThrow().getResultType());
    // The step needs the value, so it fails without running instead of getting a null.
    runStep();
    assertEquals(List.of(), received);
    assertEquals(JobStatus.FAILED, store.getJobStatus(step));
  }

  @ParameterizedTest
  @ValueSource(strings = {"session ended", "transient", "key", "error"})
  void errorWhilePreparingTheResultDoesNotRunTheBodyAgain(String cause) {
    var bodies = new AtomicInteger();
    var unavailable = new AtomicInteger();
    submit(
        2,
        () -> {
          bodies.incrementAndGet();
          unavailable.set(3);
        });
    Supplier<Throwable> outage =
        switch (cause) {
          case "session ended" -> Refusal.POSTGRESQL_SESSION_ENDED::error;
          case "transient" -> () -> new RatchetTransientStoreException("store unavailable");
          case "error" -> () -> new NoClassDefFoundError("driver/Message");
          default -> () -> new KeyProviderUnavailableException("key service unavailable");
        };
    // The default strategy reads the job row to see whether the result must be encrypted.
    doAnswer(
            call -> {
              if (unavailable.getAndUpdate(left -> Math.max(0, left - 1)) > 0) throw outage.get();
              return call.callRealMethod();
            })
        .when(store)
        .findById(id);

    runWorker();

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
  }

  @Test
  void errorFromTheCancelCheckAfterTheBodyDoesNotRunTheBodyAgain() throws Exception {
    var bodies = new AtomicInteger();
    var unavailable = new AtomicBoolean();
    submit(
        2,
        () -> {
          if (bodies.incrementAndGet() == 1) unavailable.set(true);
        });
    doAnswer(
            call -> {
              if (unavailable.getAndSet(false)) throw Refusal.POSTGRESQL_SESSION_ENDED.error();
              return call.callRealMethod();
            })
        .when(store)
        .getJobStatus(any());

    runWorker();
    scheduler.advance(Duration.ofSeconds(1));
    for (JobClaimDto next : store.claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-a")) {
      assertFalse(service.execute(next, "platform").isRejected());
      runWorker();
    }

    assertSucceededAfterOneBody(bodies);
  }

  /** Every try fails before the fenced write, so the write itself never says the claim is gone. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aClaimThatEndsWhileEveryWriteFailsEndsTheWait(boolean canceled) {
    var bodies = new AtomicInteger();
    var writes = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              if (writes.incrementAndGet() == 8) {
                if (canceled) assertTrue(store.cancelJob(id));
                else takeOver();
              }
              // Only the test gives up. The assertion below then reports the endless wait.
              if (writes.get() == 50) return call.callRealMethod();
              throw new IllegalStateException("Batch not found");
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertEquals(8, writes.get());
    assertEquals(
        "bodies=1 onSuccess=0 onFailure=0",
        "bodies=%s onSuccess=%s onFailure=%s"
            .formatted(bodies.get(), callbacks.get(), FAILURE_CALLBACKS.get()));
    assertEquals(canceled ? JobStatus.CANCELED : JobStatus.RUNNING, store.getJobStatus(id));
  }

  private enum Undecodable {
    FOLLOW_UP,
    FOLLOW_UP_AFTER_AN_OUTAGE,
    CONDITION,
    OWN_ROW,
    CONTINUATION_COUNTER,
    RETRY,
    RETRY_AFTER_AN_OUTAGE
  }

  static Stream<Arguments> undecodableData() {
    return Arrays.stream(Undecodable.values())
        .flatMap(
            where ->
                Stream.of(
                        new KeyNotFoundException("key k1 was removed"),
                        new PayloadDecryptionException("damaged value"),
                        new EncryptionConfigurationException("no encryption on this node"),
                        new IllegalArgumentException("damaged JSON"))
                    .map(failure -> Arguments.of(where, failure)));
  }

  /** Time cannot repair the data, so a few such rows could take every worker of the node. */
  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("undecodableData")
  void dataThatCannotBeDecodedDoesNotHoldTheWorker(Undecodable where, RuntimeException failure)
      throws Exception {
    var bodies = new AtomicInteger();
    var reads = new AtomicInteger();
    var keyIsBack = new AtomicBoolean();
    Answer<Object> read =
        call -> {
          if (keyIsBack.get()) return call.callRealMethod();
          // Lets a worker that waits for this data return, so that the test can end.
          if (reads.incrementAndGet() == 20) store.cancelJob(id);
          throw failure;
        };
    boolean retries = where == Undecodable.RETRY || where == Undecodable.RETRY_AFTER_AN_OUTAGE;
    submit(
        retries ? 2 : 0,
        () -> {
          bodies.incrementAndGet();
          switch (where) {
            case RETRY, RETRY_AFTER_AN_OUTAGE -> throw new IllegalStateException("body failed");
            case CONTINUATION_COUNTER ->
                JobContext.current().requestContinuation(Duration.ofSeconds(4));
            case OWN_ROW -> doAnswer(read).when(store).findById(id);
            default -> {}
          }
        });
    UUID step = addStep(id);
    switch (where) {
      case FOLLOW_UP, FOLLOW_UP_AFTER_AN_OUTAGE -> {
        var unreadable =
            Optional.of(
                new StoredJob.Undecodable(
                    store.findMetadataById(step).orElseThrow(), List.of(), failure));
        if (where == Undecodable.FOLLOW_UP_AFTER_AN_OUTAGE) {
          var outage = new RatchetTransientStoreException("database is away");
          doThrow(outage, outage, outage, outage, outage, outage, outage)
              .doReturn(unreadable)
              .when(store)
              .findStoredJob(step);
        } else doReturn(unreadable).when(store).findStoredJob(step);
      }
      case CONDITION ->
          when(conditions.findConditionsByParentJobId(id))
              .thenAnswer(call -> keyIsBack.get() ? List.of() : read.answer(call));
      case CONTINUATION_COUNTER -> {
        var state = mock(JobStateStore.class);
        doReturn(Optional.of(state)).when(store).capability(JobStateStore.class);
        when(state.getState(any(), anyString())).thenAnswer(read);
      }
      case RETRY -> doAnswer(read).when(store).retryClaim(any());
      case RETRY_AFTER_AN_OUTAGE ->
          doThrow(new RatchetTransientStoreException("database is away"))
              .doAnswer(read)
              .when(store)
              .retryClaim(any());
      case OWN_ROW -> {}
    }

    runWorker();

    if (where == Undecodable.FOLLOW_UP || where == Undecodable.FOLLOW_UP_AFTER_AN_OUTAGE) {
      verify(store, times(where == Undecodable.FOLLOW_UP ? 1 : 8)).findStoredJob(step);
      assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(id));
      assertEquals(clock.instant(), store.findById(step).orElseThrow().getScheduledTime());
      assertEquals(1, bodies.get());
      assertEquals(1, callbacks.get());
      assertEquals(0, FAILURE_CALLBACKS.get());
      return;
    }
    // The worker also reads the conditions once before the body.
    int limit = where == Undecodable.CONDITION ? 5 : 4;
    assertTrue(reads.get() <= limit, () -> "the worker waited: " + reads.get() + " reads");
    if (where == Undecodable.RETRY) assertEquals(JobStatus.FAILED, store.getJobStatus(id));
    // A retry write must end without the key.
    if (!retries) keyIsBack.set(true);
    scheduler.advance(Duration.ofMinutes(1));
    keyIsBack.set(true);
    assertEquals(JobStatus.FAILED, store.getJobStatus(id));
    assertEquals(1, bodies.get());
    assertEquals(0, callbacks.get());
    assertEquals(1, FAILURE_CALLBACKS.get());
  }

  /** The write landed. Its error must not turn the job into a failed one. */
  @Test
  void aDecodeErrorFromACommitThatMayHaveLandedWaitsForTheConfirmation() {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              call.callRealMethod();
              throw new KeyNotFoundException("key k1 was removed");
            })
        .doCallRealMethod()
        .when(store)
        .commitCompletion(any());
    var away = new RatchetTransientStoreException("database is away");
    doThrow(away, away, away, away, away, away, away, away)
        .doCallRealMethod()
        .when(store)
        .wasCompletionCommitted(any(), any(), anyLong(), any());

    runWorker();

    assertSucceededAfterOneBody(bodies);
  }

  /** The job waits for the key service. Its claim ends in the meantime, so nobody may be told. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aClaimThatEndsWhileTheResultIsPreparedEndsTheWait(boolean canceled) {
    var bodies = new AtomicInteger();
    var tries = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              if (tries.incrementAndGet() == 3) {
                if (canceled) assertTrue(store.cancelJob(id));
                else takeOver();
              }
              // A worker that misses the lost claim must reach the assertions, not wait for ever.
              if (tries.get() > 10) return call.callRealMethod();
              throw new KeyProviderUnavailableException("key service unavailable");
            })
        .when(results)
        .serialize(any(), any());

    runWorker();

    assertEquals(3, tries.get());
    verify(store, never()).commitCompletion(any());
    assertEquals(
        "bodies=1 onSuccess=0 onFailure=0",
        "bodies=%s onSuccess=%s onFailure=%s"
            .formatted(bodies.get(), callbacks.get(), FAILURE_CALLBACKS.get()));
    assertEquals(canceled ? JobStatus.CANCELED : JobStatus.RUNNING, store.getJobStatus(id));
  }

  /** An unanswered question about a cancel must not end the attempt as taken over. */
  @Test
  void aCancelIsRecordedWhenItsFirstReadFails() {
    var tries = new AtomicInteger();
    submit(2, () -> {});
    doAnswer(
            call -> {
              if (tries.incrementAndGet() == 1) assertTrue(store.cancelJob(id));
              if (tries.get() > 10) return call.callRealMethod();
              throw new KeyProviderUnavailableException("key service unavailable");
            })
        .when(results)
        .serialize(any(), any());
    doThrow(new RatchetTransientStoreException("database is away"))
        .doCallRealMethod()
        .when(store)
        .wasCanceledUnderClaim(any(), anyLong());

    runWorker();

    assertEquals(2, tries.get());
    assertOutcome(
        JobStatus.CANCELED,
        0,
        JobExecutionEntity.ExecutionStatus.CANCELED,
        "Job was canceled during execution - result discarded",
        JobStartedEvent.class);
  }

  @Test
  void aCancelThatRefusesTheSuccessIsRecordedWhenItsFirstReadFails() {
    submit(2, () -> {});
    doAnswer(
            call -> {
              assertTrue(store.cancelJob(id));
              return call.callRealMethod();
            })
        .when(results)
        .serialize(any(), any());
    doThrow(new RatchetTransientStoreException("database is away"))
        .doCallRealMethod()
        .when(store)
        .wasCanceledUnderClaim(any(), anyLong());

    runWorker();

    assertOutcome(
        JobStatus.CANCELED,
        0,
        JobExecutionEntity.ExecutionStatus.CANCELED,
        "Job was canceled during execution - result discarded",
        JobStartedEvent.class);
  }

  /** A null breaks the contract of the strategy. The attempt must still get an outcome. */
  @Test
  void aNullFromTheResultStrategyFailsTheAttempt() {
    submit(2, () -> {});
    doReturn(null).when(results).serialize(any(), any());

    runWorker();

    var row = store.findById(id).orElseThrow();
    assertEquals(
        "status=PENDING attempts=1 onSuccess=0",
        "status=%s attempts=%s onSuccess=%s"
            .formatted(row.getStatus(), row.getAttempts(), callbacks.get()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"transient", "session ended", "transient twice, then an error"})
  void historyErrorAfterTheSuccessWriteStillReportsSuccess(String cause) {
    var bodies = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    var outage = new RatchetTransientStoreException("store unavailable");
    Throwable[] failures =
        switch (cause) {
          case "transient" -> new Throwable[] {outage};
          case "session ended" -> new Throwable[] {Refusal.POSTGRESQL_SESSION_ENDED.error()};
          default -> new Throwable[] {outage, outage, new NoClassDefFoundError("driver/Message")};
        };
    doThrow(failures)
        .doCallRealMethod()
        .when(store)
        .saveExecution(
            argThat(
                row ->
                    row != null
                        && row.getStatus() == JobExecutionEntity.ExecutionStatus.SUCCEEDED));

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    assertSucceededAfterOneBody(bodies);
    if (failures.length == 1) {
      assertEquals(
          JobExecutionEntity.ExecutionStatus.SUCCEEDED,
          store.findLatestExecution(id).orElseThrow().getStatus());
    }
  }

  /** The success landed, but the reply was lost and the driver cannot answer the question yet. */
  @ParameterizedTest
  @ValueSource(ints = {1, 12})
  void anErrorWhileConfirmingALostReplyKeepsTheSuccess(int failedReads) {
    var bodies = new AtomicInteger();
    var reads = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              call.callRealMethod();
              throw new RatchetTransientStoreException("commit reply lost");
            })
        .doCallRealMethod()
        .when(store)
        .commitCompletion(any());
    doAnswer(
            call -> {
              if (reads.incrementAndGet() <= failedReads) {
                throw new NoClassDefFoundError("driver/Message");
              }
              return call.callRealMethod();
            })
        .when(store)
        .wasCompletionCommitted(any(), any(), anyLong(), any());

    runWorker();

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
    verify(store).commitCompletion(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"callback", "listener"})
  void errorFromUserCodeAfterTheSuccessWriteKeepsTheSuccess(String source) {
    var bodies = new AtomicInteger();
    var thrown = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    if (source.equals("callback")) {
      CALLBACK.set(
          () -> {
            callbacks.incrementAndGet();
            thrown.incrementAndGet();
            throw new IllegalStateException("callback failure");
          });
    } else {
      publisher.addListener(
          event -> {
            if (event instanceof JobCompletedEvent) {
              thrown.incrementAndGet();
              throw new IllegalStateException("listener failure");
            }
          });
    }

    runWorker();
    scheduler.advance(Duration.ofSeconds(25));

    assertSucceededAfterOneBody(bodies);
    assertEquals(1, thrown.get());
  }

  /** The batch row is gone, so the success write never lands. It stops once the claim is lost. */
  @Test
  void aSuccessWriteThatCanNeverLandStopsWhenTheClaimIsLost() {
    var bodies = new AtomicInteger();
    var writes = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              if (writes.incrementAndGet() < 12) throw new IllegalStateException("Batch not found");
              if (writes.get() == 12) takeOver();
              return call.callRealMethod();
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertEquals(12, writes.get());
    assertEquals(
        "bodies=1 onSuccess=0 onFailure=0",
        "bodies=%s onSuccess=%s onFailure=%s"
            .formatted(bodies.get(), callbacks.get(), FAILURE_CALLBACKS.get()));
    assertEquals("node-b", store.findById(id).orElseThrow().getPickedBy());
  }

  @Test
  void aCancelWhileTheSuccessWriteWaitsWins() {
    var bodies = new AtomicInteger();
    var writes = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              if (writes.incrementAndGet() < 8) throw Refusal.SQLSERVER_READ_ONLY.error();
              if (writes.get() == 8) assertTrue(store.cancelJob(id));
              return call.callRealMethod();
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertEquals(8, writes.get());
    assertEquals(JobStatus.CANCELED, store.getJobStatus(id));
    assertEquals(
        "bodies=1 onSuccess=0 onFailure=0",
        "bodies=%s onSuccess=%s onFailure=%s"
            .formatted(bodies.get(), callbacks.get(), FAILURE_CALLBACKS.get()));
  }

  /** An {@code Error}, such as a driver class that cannot be loaded, is a store failure as well. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anErrorFromTheSuccessWriteKeepsTheSuccess(boolean committed) {
    var bodies = new AtomicInteger();
    var writes = new AtomicInteger();
    submit(2, bodies::incrementAndGet);
    doAnswer(
            call -> {
              boolean first = writes.incrementAndGet() == 1;
              Object result = first && !committed ? null : call.callRealMethod();
              if (first) throw new NoClassDefFoundError("driver/Message");
              return result;
            })
        .when(store)
        .commitCompletion(any());

    runWorker();

    assertSucceededAfterOneBody(bodies);
    assertResultSaved();
  }

  /** A retry delay can give a date that the column cannot hold. Waiting does not help then. */
  @Test
  void aRetryDateTheStoreRefusesStillFailsTheJob() {
    submit(
        2,
        () -> {
          throw new IllegalStateException("fixture failure");
        });
    doThrow(new PersistenceException(new SQLException("timestamp out of range", "22008")))
        .when(store)
        .retryClaim(any());

    runWorker();

    assertEquals(JobStatus.FAILED, store.getJobStatus(id));
    assertEquals(1, FAILURE_CALLBACKS.get());
  }

  private ClaimRetry firstClaimRetry() {
    return argThat(
        retry ->
            retry.jobId().equals(id)
                && retry.claimSeq() == claim.claimSeq()
                && retry.expectedAttempts() == 0
                && retry.attemptsToStore() == 1);
  }

  private record PermitKey(String resource, UUID jobId, long claimSeq) {}

  private final class ScriptedPermits implements ResourcePermitService {
    private Supplier<AcquireResult> acquire = () -> fail("unexpected permit acquire");
    private PermitKey tracked;
    private boolean useOpen;
    private boolean held;
    private boolean failNextRelease;
    private int acquisitions;
    private int releaseAttempts;
    private int releases;

    @Override
    public PermitUse trackPermitUse(String resourceName, UUID jobId, long claimSeq) {
      assertNull(tracked);
      tracked = new PermitKey(resourceName, jobId, claimSeq);
      assertEquals(new PermitKey(RESOURCE, id, claim.claimSeq()), tracked);
      useOpen = true;
      return () -> {
        assertTrue(useOpen);
        useOpen = false;
      };
    }

    @Override
    public AcquireResult tryAcquire(String resourceName, UUID jobId, long claimSeq, String nodeId) {
      assertEquals(tracked, new PermitKey(resourceName, jobId, claimSeq));
      assertEquals("node-a", nodeId);
      assertTrue(useOpen);
      acquisitions++;
      AcquireResult result = acquire.get();
      if (result == AcquireResult.ACQUIRED) held = true;
      return result;
    }

    @Override
    public void release(String resourceName, UUID jobId, long claimSeq) {
      releaseAttempts++;
      assertEquals(tracked, new PermitKey(resourceName, jobId, claimSeq));
      assertTrue(held);
      if (failNextRelease) {
        failNextRelease = false;
        throw new RatchetTransientStoreException("permit release unavailable");
      }
      held = false;
      releases++;
    }

    @Override
    public int getRetryDelay(String resourceName) {
      assertEquals(RESOURCE, resourceName);
      return PERMIT_RETRY_MS;
    }

    @Override
    public void configureResource(
        String resourceName, int maxConcurrent, int retryDelayMs, String description) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<ResourceLimit> findResourceLimit(String resourceName) {
      throw new UnsupportedOperationException();
    }

    @Override
    public List<ResourceLimit> listResourceLimits() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void sweepWaiters() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void sweepUnownedPermits(String nodeId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int cleanupOrphanedPermits(List<String> staleNodeIds) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
      throw new UnsupportedOperationException();
    }
  }
}
