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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.event.JobSignalWaitingEvent;
import run.ratchet.api.exception.DuplicateBusinessKeyException;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.JobAuthorizationException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.CallerPrincipalResolver;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

@ExtendWith(MockitoExtension.class)
class DefaultJobCreationServiceAuthorizationTest {

  private static final String CAPTURED_PRINCIPAL = "bob";

  @Mock private BatchService batchService;
  @Mock private JobCrudStore jobCrudStore;
  @Mock private JobBulkStore jobBulkStore;
  @Mock private BatchStore batchStore;
  @Mock private TagStore tagStore;
  @Mock private WorkflowConditionStore workflowConditionStore;
  @Mock private RecurringJobStore recurringJobStore;
  @Mock private RecurringScheduler recurringScheduler;
  @Mock private TracingCollector tracingCollector;
  @Mock private JobAuthorizationPolicy authorizationPolicy;
  @Mock private InternalEventPublisher eventPublisher;
  @Mock private MetricsCollector metricsCollector;
  @Mock private TransactionSynchronizationRegistry txRegistry;
  @Mock private ResourcePermitStore resourcePermitStore;

  private DefaultJobCreationService service;
  private JobWakeupService wakeupService;

  private static class NoopJobWakeupService extends JobWakeupService {
    @Override
    public void notify(JobPriority priority, boolean immediate, String executionTarget) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType jobType, JobPriority priority, Duration delay, String executionTarget) {}
  }

  public static void noopTask() {}

  public static void consumeString(String s) {}

  private static JobEntity savedEntity() {
    JobEntity e = new JobEntity();
    e.setId(UUID.randomUUID());
    e.setJobType(JobExecutionType.SINGLE);
    e.setPriority(JobPriority.NORMAL);
    return e;
  }

  private static CallerPrincipalProvider principalProviderReturning(String principal) {
    return new CallerPrincipalProvider(null) {
      @Override
      public Optional<String> currentPrincipal() {
        return Optional.of(principal);
      }
    };
  }

  private static CallerPrincipalProvider principalProviderReturningEmpty() {
    return new CallerPrincipalProvider(null) {
      @Override
      public Optional<String> currentPrincipal() {
        return Optional.empty();
      }
    };
  }

  private DefaultJobCreationService serviceWith(
      CallerPrincipalProvider principalProvider,
      JobAuthorizationPolicy authorizationPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock) {
    return serviceWith(
        principalProvider,
        authorizationPolicy,
        eventPublisher,
        metricsCollector,
        clock,
        new JakartaAfterCommitRegistrar(txRegistry));
  }

  private DefaultJobCreationService serviceWith(
      CallerPrincipalProvider principalProvider,
      JobAuthorizationPolicy authorizationPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock,
      AfterCommitRegistrar registrar) {
    return new DefaultJobCreationService(
        batchService,
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        wakeupService,
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        principalProvider,
        tracingCollector,
        authorizationPolicy,
        null,
        eventPublisher,
        metricsCollector,
        clock,
        true,
        resourcePermitStore,
        null,
        registrar,
        new DefaultErrorSanitizer());
  }

  private DefaultJobCreationService serviceWithoutResourceCapability(
      CallerPrincipalProvider principalProvider,
      JobAuthorizationPolicy authorizationPolicy,
      InternalEventPublisher eventPublisher,
      MetricsCollector metricsCollector,
      Clock clock) {
    return new DefaultJobCreationService(
        batchService,
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        wakeupService,
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        principalProvider,
        tracingCollector,
        authorizationPolicy,
        null,
        eventPublisher,
        metricsCollector,
        clock,
        true,
        null,
        null,
        new JakartaAfterCommitRegistrar(txRegistry),
        new DefaultErrorSanitizer());
  }

  private DefaultJobCreationService serviceWithResolver(
      CallerPrincipalProvider principalProvider, CallerPrincipalResolver callerPrincipalResolver) {
    return new DefaultJobCreationService(
        batchService,
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        wakeupService,
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        principalProvider,
        tracingCollector,
        authorizationPolicy,
        null,
        eventPublisher,
        metricsCollector,
        Clock.systemUTC(),
        true,
        resourcePermitStore,
        callerPrincipalResolver,
        new JakartaAfterCommitRegistrar(txRegistry),
        new DefaultErrorSanitizer());
  }

  private DefaultJobCreationService serviceWithoutAuthorizationPolicy() {
    // null jobBulkStore reproduces the legacy convenience-ctor behaviour where the bulk store was
    // omitted; batch submissions on this service exercise the "no bulk store" fallback path.
    return new DefaultJobCreationService(
        batchService,
        jobCrudStore,
        null,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        wakeupService,
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        null,
        null,
        null,
        null,
        null,
        null,
        Clock.systemUTC(),
        true,
        resourcePermitStore,
        null,
        new JakartaAfterCommitRegistrar(txRegistry),
        new DefaultErrorSanitizer());
  }

  @BeforeEach
  void setUp() {
    lenient().when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(true);
    lenient()
        .when(jobCrudStore.findByIdLatest(any()))
        .thenAnswer(
            invocation -> {
              JobEntity parent = new JobEntity();
              parent.setId(invocation.getArgument(0));
              parent.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
              return Optional.of(parent);
            });
    lenient().when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);
    // Every resource has a limit unless a test says otherwise.
    lenient()
        .when(resourcePermitStore.findResourceLimit(anyString()))
        .thenAnswer(inv -> Optional.of(ResourceLimit.of(inv.getArgument(0), 1)));
    wakeupService = new NoopJobWakeupService();
    service =
        serviceWith(
            principalProviderReturning(CAPTURED_PRINCIPAL),
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.systemUTC());
  }

  @Test
  void checkCreate_isCalledAfterPrincipalCapture_withCorrectArgs() {
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);

    service.submit(builder);

    ArgumentCaptor<UUID> idCaptor = ArgumentCaptor.forClass(UUID.class);
    ArgumentCaptor<String> principalCaptor = ArgumentCaptor.forClass(String.class);
    verify(authorizationPolicy).checkCreate(idCaptor.capture(), principalCaptor.capture());
    assertNotNull(idCaptor.getValue(), "checkCreate must receive a non-null job ID");
    assertEquals(
        CAPTURED_PRINCIPAL,
        principalCaptor.getValue(),
        "checkCreate must receive the stamped caller principal");
  }

  @Test
  void checkCreate_denial_preventsCreate() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    doThrow(new JobAuthorizationException(null, "create", CAPTURED_PRINCIPAL, "denied"))
        .when(authorizationPolicy)
        .checkCreate(any(), anyString());

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);

    assertThrows(JobAuthorizationException.class, () -> service.submit(builder));
    verify(jobCrudStore, never()).create(any());
  }

  @Test
  void checkCreate_calledBeforeSave() {
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);

    service.submit(builder);

    InOrder order = Mockito.inOrder(authorizationPolicy, jobCrudStore);
    order.verify(authorizationPolicy).checkCreate(any(UUID.class), anyString());
    order.verify(jobCrudStore).create(any(JobEntity.class));
  }

  @Test
  void checkCreate_nullPolicyIsToleratedWithoutException() {
    // Use the 8-param constructor which sets authorizationPolicy = null
    DefaultJobCreationService nullPolicyService = serviceWithoutAuthorizationPolicy();

    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                nullPolicyService,
                DefaultJobCreationServiceAuthorizationTest::noopTask,
                Duration.ZERO);

    JobHandle handle = nullPolicyService.submit(builder);
    assertNotNull(handle, "Null policy must not throw — permit-all by default");
  }

  @Test
  void checkCreate_nullCallerPrincipalProvider_passesNullPrincipal() {
    // No CallerPrincipalProvider is configured.
    DefaultJobCreationService systemService =
        serviceWith(
            null, // no CallerPrincipalProvider
            authorizationPolicy,
            null,
            null,
            Clock.systemUTC());

    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                systemService, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);

    systemService.submit(builder);

    verify(authorizationPolicy).checkCreate(any(UUID.class), isNull());
  }

  @Test
  void checkCreate_emptyPrincipalProvider_passesNullPrincipalAndDoesNotStampEntity() {
    DefaultJobCreationService anonymousService =
        serviceWith(
            principalProviderReturningEmpty(), authorizationPolicy, null, null, Clock.systemUTC());

    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                anonymousService,
                DefaultJobCreationServiceAuthorizationTest::noopTask,
                Duration.ZERO);

    anonymousService.submit(builder);

    ArgumentCaptor<JobEntity> jobCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(jobCaptor.capture());
    verify(authorizationPolicy).checkCreate(any(UUID.class), isNull());
    assertNull(jobCaptor.getValue().getCallerPrincipal());
  }

  @Test
  void checkCreate_configuredResolverTakesPrecedenceOverProvider() {
    DefaultJobCreationService resolverService =
        serviceWithResolver(
            principalProviderReturning("provider-principal"),
            () -> Optional.of("resolver-principal"));

    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                resolverService,
                DefaultJobCreationServiceAuthorizationTest::noopTask,
                Duration.ZERO);

    resolverService.submit(builder);

    ArgumentCaptor<JobEntity> jobCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(jobCaptor.capture());
    assertEquals("resolver-principal", jobCaptor.getValue().getCallerPrincipal());
    verify(authorizationPolicy).checkCreate(any(UUID.class), Mockito.eq("resolver-principal"));
  }

  @Test
  void checkCreate_throwingResolverFallsBackToProvider_doesNotFailSubmission() {
    DefaultJobCreationService resolverService =
        serviceWithResolver(
            principalProviderReturning("provider-principal"),
            () -> {
              throw new IllegalStateException("ContextNotActiveException-like failure");
            });

    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                resolverService,
                DefaultJobCreationServiceAuthorizationTest::noopTask,
                Duration.ZERO);

    JobHandle handle = resolverService.submit(builder);

    assertNotNull(handle, "A throwing resolver must not fail submission");
    ArgumentCaptor<JobEntity> jobCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(jobCaptor.capture());
    assertEquals("provider-principal", jobCaptor.getValue().getCallerPrincipal());
    verify(authorizationPolicy).checkCreate(any(UUID.class), Mockito.eq("provider-principal"));
  }

  // ---- recurring job ----

  @Test
  void signalWaitingJobPublishesMetric() {
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .awaitSignal("approval", Duration.ofSeconds(30));

    service.submit(builder);

    verify(metricsCollector).signalWaiting(saved.getId(), JobType.SINGLE, "approval");
    verify(eventPublisher).publish(any(JobSignalWaitingEvent.class));
  }

  @Test
  void signalWaitingEventPublishesAfterCommit() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronizationCaptor =
        ArgumentCaptor.forClass(Synchronization.class);
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .awaitSignal("approval", Duration.ofSeconds(30));

    service.submit(builder);

    verify(txRegistry).registerInterposedSynchronization(synchronizationCaptor.capture());
    verify(eventPublisher, never()).publish(any(JobSignalWaitingEvent.class));

    synchronizationCaptor.getValue().afterCompletion(Status.STATUS_COMMITTED);

    verify(eventPublisher).publish(any(JobSignalWaitingEvent.class));
  }

  @Test
  void signalWaitingSubmissionRegistersEventAfterTagsChainStepsAndBranches() {
    AfterCommitRegistrar registrar = Mockito.mock(AfterCommitRegistrar.class);
    when(registrar.registerAfterCommit(any()))
        .thenReturn(AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    service =
        serviceWith(
            null,
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.systemUTC(),
            registrar);
    DefaultJobBuilder builder = signalWaitingBuilder();
    builder
        .withTags("approval")
        .then(DefaultJobCreationServiceAuthorizationTest::noopTask)
        .thenOnSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask);

    assertThrows(IllegalStateException.class, () -> service.submit(builder));

    InOrder inOrder = Mockito.inOrder(tagStore, jobCrudStore, workflowConditionStore, registrar);
    inOrder.verify(tagStore).insertTags(any(UUID.class), eq(List.of("approval")));
    inOrder
        .verify(jobCrudStore)
        .create(argThat(job -> job.getJobType() == JobExecutionType.CHAIN_STEP));
    inOrder
        .verify(jobCrudStore)
        .create(argThat(job -> job.getJobType() == JobExecutionType.WORKFLOW_BRANCH));
    inOrder.verify(workflowConditionStore).saveCondition(any());
    inOrder.verify(registrar).registerAfterCommit(any());
    verify(eventPublisher, never()).publish(any(JobSignalWaitingEvent.class));
  }

  @Test
  void signalWaitingEventIsSuppressedWhenTransactionRollsBack() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    ArgumentCaptor<Synchronization> synchronizationCaptor =
        ArgumentCaptor.forClass(Synchronization.class);
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .awaitSignal("approval", Duration.ofSeconds(30));

    service.submit(builder);
    verify(txRegistry).registerInterposedSynchronization(synchronizationCaptor.capture());

    synchronizationCaptor.getValue().afterCompletion(Status.STATUS_ROLLEDBACK);

    verify(eventPublisher, never()).publish(any(JobSignalWaitingEvent.class));
  }

  @Test
  void signalWaitingSubmissionFailsWhenAfterCommitRegistrationFails() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doThrow(new IllegalStateException("boom"))
        .when(txRegistry)
        .registerInterposedSynchronization(any());

    assertThrows(IllegalStateException.class, () -> service.submit(signalWaitingBuilder()));

    verify(eventPublisher, never()).publish(any(JobSignalWaitingEvent.class));
  }

  @Test
  void signalWaitingEventIsSuppressedWhenTransactionIsRollbackOnly() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_MARKED_ROLLBACK);

    service.submit(signalWaitingBuilder());

    verify(eventPublisher, never()).publish(any(JobSignalWaitingEvent.class));
  }

  private DefaultJobBuilder signalWaitingBuilder() {
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);
    return (DefaultJobBuilder)
        DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
            .awaitSignal("approval", Duration.ofSeconds(30));
  }

  // ---- streaming batch parent ----

  @Test
  void signalDeadlineIsComputedAtSubmitTimeWithInjectedClock() {
    Instant fixedNow = Instant.parse("2026-05-06T10:15:30Z");
    DefaultJobCreationService fixedClockService =
        serviceWith(
            null,
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.fixed(fixedNow, ZoneOffset.UTC));
    JobEntity saved = savedEntity();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(saved);
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    fixedClockService,
                    DefaultJobCreationServiceAuthorizationTest::noopTask,
                    Duration.ZERO)
                .awaitSignal("approval", Duration.ofSeconds(30));
    ArgumentCaptor<JobEntity> jobCaptor = ArgumentCaptor.forClass(JobEntity.class);

    fixedClockService.submit(builder);

    verify(jobCrudStore).create(jobCaptor.capture());
    assertEquals(fixedNow.plusSeconds(30), jobCaptor.getValue().getSignalTimeout());
  }

  // ---- chain steps ----

  @Test
  void checkCreate_calledForRecurringJob() {
    when(recurringJobStore.createRecurring(any(), any())).thenAnswer(inv -> UUID.randomUUID());

    DefaultRecurringJobBuilder builder =
        new DefaultRecurringJobBuilder(
            "0 0 * * * ?",
            ZoneId.of("UTC"),
            DefaultJobCreationServiceAuthorizationTest::noopTask,
            service);

    service.submit(builder);

    verify(authorizationPolicy).checkCreate(any(UUID.class), anyString());
  }

  // ---- workflow branch ----

  @Test
  void checkCreate_calledForStreamingBatchParent() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("test-batch", service);
    builder.fromStream(Stream.of("item"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    service.submit(builder);

    verify(authorizationPolicy, times(2)).checkCreate(any(UUID.class), anyString());
  }

  @Test
  void checkCreate_calledForEachBatchChild() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(
        List.of("one", "two", "three"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    service.submit(builder);

    // 1 batch parent + 3 child jobs
    verify(authorizationPolicy, times(4)).checkCreate(any(UUID.class), anyString());
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_bulkInsertsChildren() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(
        List.of("one", "two", "three"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(3, childrenCaptor.getValue().size());
    verify(jobCrudStore, times(1)).create(any(JobEntity.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_resolvesCallerPrincipalOnceForParentAndChildren() {
    AtomicInteger resolves = new AtomicInteger();
    DefaultJobCreationService resolverService =
        serviceWithResolver(
            principalProviderReturning("provider-principal"),
            () -> Optional.of("caller-" + resolves.incrementAndGet()));
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", resolverService);
    builder.forEach(
        List.of("one", "two", "three"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    resolverService.submit(builder);

    ArgumentCaptor<JobEntity> parentCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(parentCaptor.capture());
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());

    assertEquals(1, resolves.get(), "A single batch submission must resolve its principal once");
    assertEquals("caller-1", parentCaptor.getValue().getCallerPrincipal());
    for (JobEntity child : childrenCaptor.getValue()) {
      assertEquals("caller-1", child.getCallerPrincipal());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_persistsChildRetryOptionsConfiguredAfterForEach() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(
        List.of("one", "two"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withMaxRetries(3).withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(2));
    builder.withResource("  gateway  ");

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(2, childrenCaptor.getValue().size());
    childrenCaptor.getValue().forEach(child -> assertEquals("gateway", child.getResourceName()));
    JobEntity child = childrenCaptor.getValue().get(0);
    assertEquals(3, child.getMaxRetries());
    assertEquals(BackoffPolicy.EXPONENTIAL, child.getBackoffPolicy());
    assertEquals(2_000, child.getBackoffParamMs());
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_persistsChildTimeoutConfiguredAfterForEach() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(
        List.of("one", "two"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withTimeout(Duration.ofMinutes(45));

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(2, childrenCaptor.getValue().size());
    childrenCaptor.getValue().forEach(child -> assertEquals(2700, child.getTimeoutSec()));
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_nullTimeoutClearsChildTimeout() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(
        List.of("one", "two"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withTimeout(Duration.ofMinutes(45));
    builder.withTimeout(null);

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(2, childrenCaptor.getValue().size());
    childrenCaptor.getValue().forEach(child -> assertEquals(0, child.getTimeoutSec()));
  }

  @Test
  void batchWithTimeout_rejectsInvalidDurationsWhenCalled() {
    DefaultBatchBuilder batch = new DefaultBatchBuilder("test-batch", service);
    DefaultStreamingBatchBuilder<String> streaming =
        new DefaultStreamingBatchBuilder<>("test-batch", service);

    for (Duration invalid :
        List.of(
            Duration.ofSeconds(-1),
            Duration.ofMillis(500),
            Duration.ofSeconds(Integer.MAX_VALUE + 1L))) {
      assertThrows(IllegalArgumentException.class, () -> batch.withTimeout(invalid));
      assertThrows(IllegalArgumentException.class, () -> streaming.withTimeout(invalid));
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_doesNotApplyChildRetriesToParentOrBranches() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder
        .withResource("gateway")
        .withMaxRetries(3)
        .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(1))
        .withTimeout(Duration.ofMinutes(45))
        .thenOnBatchSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask);

    service.submit(builder);

    ArgumentCaptor<JobEntity> createdCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, times(2)).create(createdCaptor.capture());
    List<JobEntity> created = createdCaptor.getAllValues();
    created.forEach(job -> assertNull(job.getResourceName()));
    created.forEach(job -> assertEquals(0, job.getTimeoutSec()));
    created.forEach(job -> assertEquals(JobPriority.NORMAL, job.getPriority()));
    assertEquals(BackoffPolicy.NONE, created.get(1).getBackoffPolicy());
    assertEquals(0, created.get(0).getMaxRetries(), "batch parent must not inherit child retries");
    assertEquals(
        0, created.get(1).getMaxRetries(), "workflow branch must not inherit child retries");

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(3, childrenCaptor.getValue().get(0).getMaxRetries());
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_defaultsChildrenToNoRetries() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder defaults = new DefaultBatchBuilder("default-batch", service);
    defaults.forEach(List.of("two"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    service.submit(defaults);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    assertEquals(0, childrenCaptor.getValue().get(0).getMaxRetries());
  }

  @Test
  void batchSubmit_withoutBulkStoreThrowsClearException() {
    DefaultJobCreationService serviceWithoutBulkStore = serviceWithoutAuthorizationPolicy();
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultBatchBuilder builder = new DefaultBatchBuilder("test-batch", serviceWithoutBulkStore);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> serviceWithoutBulkStore.submit(builder));

    assertEquals(
        "Batch submission requires a JobBulkStore; use the CDI constructor or pass a store that"
            + " implements JobBulkStore.",
        exception.getMessage());
  }

  @Test
  @SuppressWarnings("unchecked")
  void streamingBatchSubmit_bulkInsertsEachChunk() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("test-batch", service);
    builder.fromStream(Stream.of("one", "two", "three"));
    builder.withChunkSize(2);
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore, times(2)).bulkInsert(childrenCaptor.capture());
    assertEquals(2, childrenCaptor.getAllValues().get(0).size());
    assertEquals(1, childrenCaptor.getAllValues().get(1).size());
  }

  @Test
  @SuppressWarnings("unchecked")
  void streamingBatchSubmit_persistsChildRetryOptionsConfiguredAfterProcess() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("test-batch", service);
    builder.withChunkSize(2);
    builder.fromStream(Stream.of("one", "two", "three"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withMaxRetries(2).withBackoff(BackoffPolicy.FIXED, Duration.ofMillis(750));
    builder.withTimeout(Duration.ofMinutes(45));
    builder.withResource("  gateway  ");

    service.submit(builder);

    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore, times(2)).bulkInsert(childrenCaptor.capture());
    childrenCaptor
        .getAllValues()
        .forEach(chunk -> chunk.forEach(child -> assertEquals("gateway", child.getResourceName())));
    JobEntity child = childrenCaptor.getValue().get(0);
    assertEquals("gateway", child.getResourceName());
    assertEquals(2, child.getMaxRetries());
    assertEquals(BackoffPolicy.FIXED, child.getBackoffPolicy());
    assertEquals(750, child.getBackoffParamMs());
    childrenCaptor
        .getAllValues()
        .forEach(chunk -> chunk.forEach(item -> assertEquals(2700, item.getTimeoutSec())));
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_blankResourceClearsChildResource() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("blank-resource", service);
    builder.withResource("gateway");
    builder.forEach(
        List.of("one", "two"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("   ");

    builder.submit();

    ArgumentCaptor<List<JobEntity>> captor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(captor.capture());
    captor.getValue().forEach(child -> assertNull(child.getResourceName()));
  }

  @Test
  void batchSubmit_resourceWithoutCapabilityRejectsBeforeWritesEvenWhenEmpty() {
    DefaultJobCreationService limited =
        serviceWithoutResourceCapability(
            principalProviderReturning(CAPTURED_PRINCIPAL),
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.systemUTC());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("resource", limited);
    builder.withResource("gateway");

    UnsupportedOperationException exception =
        assertThrows(UnsupportedOperationException.class, builder::submit);
    assertEquals(
        "Batch declares child resource 'gateway' but the store does not advertise the"
            + " ResourcePermitStore capability; resource concurrency gating cannot be enforced",
        exception.getMessage());
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void streamingBatchSubmit_resourceWithoutCapabilityRejectsBeforeWrites() {
    DefaultJobCreationService limited =
        serviceWithoutResourceCapability(
            principalProviderReturning(CAPTURED_PRINCIPAL),
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.systemUTC());
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", limited);
    builder.fromStream(Stream.of("one"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("gateway");

    assertThrows(UnsupportedOperationException.class, builder::start);
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void submit_resourceWithNoLimitThrowsBeforeAnyWrite() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(resourcePermitStore.findResourceLimit("missing")).thenReturn(Optional.empty());
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);
    builder.withResource(" missing ");

    ResourceNotConfiguredException exception =
        assertThrows(ResourceNotConfiguredException.class, () -> service.submit(builder));

    assertEquals("missing", exception.resourceName());
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
  }

  private static Stream<RuntimeException> nestedDuplicateKeys() {
    return Stream.of(
        new DuplicateBusinessKeyException("nested", "held"),
        new DuplicateIdempotencyKeyException("nested"));
  }

  @ParameterizedTest
  @MethodSource("nestedDuplicateKeys")
  void submit_nestedDuplicateForChainStepRollsBack(RuntimeException nested) {
    when(jobCrudStore.create(any())).thenReturn(savedEntity());
    doNothing().doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());
    var builder =
        DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
            .then(DefaultJobCreationServiceAuthorizationTest::noopTask);

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> service.submit(builder));

    assertSame(nested, exception.getCause());
    verify(jobCrudStore).create(any());
    verify(authorizationPolicy, times(2)).checkCreate(any(), any());
  }

  @Test
  void submit_nestedSubmitOfKeyHeldByCanceledJobRollsBack() {
    // A key held by a canceled running job is the nested submit's own duplicate, so it reaches
    // the outer submission as a nested duplicate and rolls the outer transaction back.
    UUID holderId = UUID.randomUUID();
    when(jobCrudStore.findBusinessKeyHolder("held"))
        .thenReturn(
            Optional.of(new BusinessKeyHolder(holderId, JobType.SINGLE, JobStatus.CANCELED)));
    when(jobCrudStore.create(any())).thenReturn(savedEntity());
    var nested =
        DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
            .withBusinessKey("held");
    doNothing()
        .doAnswer(invocation -> service.submit(nested))
        .doNothing()
        .when(authorizationPolicy)
        .checkCreate(any(), any());
    var builder =
        DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
            .then(DefaultJobCreationServiceAuthorizationTest::noopTask);

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> service.submit(builder));

    DuplicateBusinessKeyException held =
        assertInstanceOf(DuplicateBusinessKeyException.class, exception.getCause());
    assertTrue(held.getMessage().contains("held by canceled job " + holderId));
    verify(jobCrudStore).create(any());
  }

  @ParameterizedTest
  @MethodSource("nestedDuplicateKeys")
  void batchSubmit_nestedDuplicateForChildRollsBack(RuntimeException nested) {
    doNothing().doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("duplicate", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::submit);

    assertSame(nested, exception.getCause());
    verify(jobCrudStore, never()).create(any());
    verifyNoInteractions(batchStore, jobBulkStore);
    verify(authorizationPolicy, times(2)).checkCreate(any(), any());
  }

  @ParameterizedTest
  @MethodSource("nestedDuplicateKeys")
  void streamingBatchSubmit_nestedDuplicateDuringReadRollsBack(RuntimeException nested) {
    when(jobCrudStore.create(any())).thenReturn(savedEntity());
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("duplicate", service);
    builder.fromStream(
        Stream.of("one", "two")
            .peek(
                item -> {
                  if (item.equals("two")) {
                    throw nested;
                  }
                }));
    builder.withChunkSize(2);
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::start);

    assertSame(nested, exception.getCause());
    verify(jobCrudStore).create(any());
    verify(batchStore).saveBatch(any());
  }

  @ParameterizedTest
  @MethodSource("nestedDuplicateKeys")
  void streamingBatchSubmit_nestedDuplicateForChildRollsBack(RuntimeException nested) {
    when(jobCrudStore.create(any())).thenReturn(savedEntity());
    doNothing().doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("duplicate", service);
    builder.fromStream(Stream.of("one"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::start);

    assertSame(nested, exception.getCause());
    verify(jobCrudStore).create(any());
    verify(authorizationPolicy, times(2)).checkCreate(any(), any());
  }

  @Test
  void submit_nestedMissingLimitBeforeAnyWriteRollsBack() {
    ResourceNotConfiguredException nested = new ResourceNotConfiguredException("nested");
    doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());

    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class,
            () ->
                service.submit(
                    DefaultJobBuilder.create(
                        service,
                        DefaultJobCreationServiceAuthorizationTest::noopTask,
                        Duration.ZERO)));

    assertSame(nested, exception.getCause());
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
  }

  @Test
  void recurringSubmit_nestedMissingLimitBeforeAnyWriteRollsBack() {
    ResourceNotConfiguredException nested = new ResourceNotConfiguredException("nested");
    doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());
    DefaultRecurringJobBuilder builder =
        new DefaultRecurringJobBuilder(
            "0 * * * * ?",
            ZoneOffset.UTC,
            DefaultJobCreationServiceAuthorizationTest::noopTask,
            service);

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> service.submit(builder));

    assertSame(nested, exception.getCause());
    verifyNoInteractions(recurringJobStore);
  }

  @Test
  void submit_resourceWithALimitReadsItOnceAndKeepsTheResourceOnTheJob() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(savedEntity());
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);
    builder.withResource("gpu");

    service.submit(builder);

    verify(resourcePermitStore).findResourceLimit("gpu");
    ArgumentCaptor<JobEntity> created = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(created.capture());
    assertEquals("gpu", created.getValue().getResourceName());
  }

  @Test
  void submit_withoutResourceReadsNoLimit() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any(JobEntity.class))).thenReturn(savedEntity());

    service.submit(
        DefaultJobBuilder.create(
            service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO));

    verifyNoInteractions(resourcePermitStore);
  }

  @Test
  void submit_duplicateIdempotencyKeyReturnsTheExistingJobWithoutReadingTheLimit() {
    // A retried submission must still get its handle back, even if the limit was removed since.
    UUID existing = UUID.randomUUID();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey("order-1"))
        .thenReturn(Optional.of(existing));
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);
    builder.withIdempotencyKey("order-1").withResource("missing");

    assertEquals(existing, service.submit(builder).id());
    verifyNoInteractions(resourcePermitStore);
  }

  @Test
  void submit_resourceWithoutCapabilityStillThrowsUnsupportedOperation() {
    DefaultJobCreationService limited =
        serviceWithoutResourceCapability(
            principalProviderReturning(CAPTURED_PRINCIPAL),
            authorizationPolicy,
            eventPublisher,
            metricsCollector,
            Clock.systemUTC());
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                limited, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);
    builder.withResource("gpu");

    assertThrows(UnsupportedOperationException.class, () -> limited.submit(builder));
    verify(jobCrudStore, never()).create(any());
  }

  @Test
  void batchSubmit_childResourceWithNoLimitThrowsBeforeAnyWrite() {
    when(resourcePermitStore.findResourceLimit("missing")).thenReturn(Optional.empty());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("resource", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing");

    ResourceNotConfiguredException exception =
        assertThrows(ResourceNotConfiguredException.class, builder::submit);

    assertEquals("missing", exception.resourceName());
    verify(resourcePermitStore).findResourceLimit("missing");
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void batchSubmit_nestedMissingLimitForChildRollsBack() {
    ResourceNotConfiguredException nested = new ResourceNotConfiguredException("nested");
    doNothing().doThrow(nested).when(authorizationPolicy).checkCreate(any(), any());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("resource", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::submit);

    assertSame(nested, exception.getCause());
    verify(jobCrudStore, never()).create(any());
    verifyNoInteractions(batchStore, jobBulkStore);
    verify(authorizationPolicy, times(2)).checkCreate(any(), any());
  }

  @Test
  void batchSubmit_duplicateIdempotencyKeyReturnsTheExistingBatchWithoutReadingTheLimit() {
    UUID existing = UUID.randomUUID();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey("batch-1"))
        .thenReturn(Optional.of(existing));
    DefaultBatchBuilder builder = new DefaultBatchBuilder("resource", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing").withIdempotencyKey("batch-1");

    assertEquals(existing, builder.submit().id());
    verifyNoInteractions(resourcePermitStore);
  }

  @Test
  void streamingBatchSubmit_childResourceWithNoLimitThrowsBeforeAnyWriteAndClosesTheStream() {
    when(resourcePermitStore.findResourceLimit("missing")).thenReturn(Optional.empty());
    AtomicBoolean closed = new AtomicBoolean();
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", service);
    builder.fromStream(Stream.of("one").onClose(() -> closed.set(true)));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing");

    ResourceNotConfiguredException exception =
        assertThrows(ResourceNotConfiguredException.class, builder::start);

    assertEquals(ResourceNotConfiguredException.class, exception.getClass());
    assertEquals("missing", exception.resourceName());
    assertEquals(0, exception.getSuppressed().length);
    assertTrue(closed.get(), "start() closes the caller's stream on a failed check");
    verify(jobCrudStore, never()).create(any());
    verify(jobCrudStore, never()).save(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void streamingBatchSubmit_nestedMissingLimitAfterParentWriteRollsBack() {
    when(jobCrudStore.create(any())).thenReturn(savedEntity());
    ResourceNotConfiguredException nested = new ResourceNotConfiguredException("nested");
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", service);
    builder.fromStream(
        Stream.of("one", "two")
            .peek(
                item -> {
                  if (item.equals("two")) {
                    throw nested;
                  }
                }));
    builder.withChunkSize(2);
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::start);

    assertSame(nested, exception.getCause());
    verify(jobCrudStore).create(any());
    verify(batchStore).saveBatch(any());
  }

  @Test
  void streamingBatchSubmit_ownMissingLimitWithFailingCloseRollsBack() {
    when(resourcePermitStore.findResourceLimit("missing")).thenReturn(Optional.empty());
    IllegalStateException closeFailure = new IllegalStateException("close failed");
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", service);
    builder.fromStream(
        Stream.of("one")
            .onClose(
                () -> {
                  throw closeFailure;
                }));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing");

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::start);

    assertNotSame(closeFailure, exception);
    assertEquals(ResourceNotConfiguredException.class, exception.getCause().getClass());
    ResourceNotConfiguredException cause = (ResourceNotConfiguredException) exception.getCause();
    assertEquals("missing", cause.resourceName());
    assertEquals(1, cause.getSuppressed().length);
    assertSame(closeFailure, cause.getSuppressed()[0]);
    verify(jobCrudStore, never()).create(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void streamingBatchSubmit_ownMissingLimitThenNestedMissingLimitInCloseRollsBack() {
    when(resourcePermitStore.findResourceLimit("missing")).thenReturn(Optional.empty());
    ResourceNotConfiguredException nested = new ResourceNotConfiguredException("nested");
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", service);
    builder.fromStream(
        Stream.of("one")
            .onClose(
                () -> {
                  throw nested;
                }));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing");

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::start);

    assertNotSame(nested, exception.getCause());
    assertEquals(ResourceNotConfiguredException.class, exception.getCause().getClass());
    ResourceNotConfiguredException cause = (ResourceNotConfiguredException) exception.getCause();
    assertEquals("missing", cause.resourceName());
    assertEquals(1, cause.getSuppressed().length);
    assertSame(nested, cause.getSuppressed()[0]);
    verify(jobCrudStore, never()).create(any());
    verify(batchStore, never()).saveBatch(any());
    verify(jobBulkStore, never()).bulkInsert(any());
  }

  @Test
  void streamingBatchSubmit_duplicateIdempotencyKeyReturnsWithoutReadingTheLimit() {
    UUID existing = UUID.randomUUID();
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey("stream-1"))
        .thenReturn(Optional.of(existing));
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("resource", service);
    builder.fromStream(Stream.of("one"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder.withResource("missing").withIdempotencyKey("stream-1");

    assertEquals(existing, builder.start().id());
    verifyNoInteractions(resourcePermitStore);
  }

  @Test
  void batchBuilders_reuseJobOptionsValidationForChildRetries() {
    DefaultJobBuilder job =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);
    DefaultBatchBuilder batch = new DefaultBatchBuilder("batch", service);
    DefaultStreamingBatchBuilder<String> streaming =
        new DefaultStreamingBatchBuilder<>("streaming", service);

    IllegalArgumentException retriesError =
        assertThrows(IllegalArgumentException.class, () -> job.withMaxRetries(-1));
    assertEquals(
        retriesError.getMessage(),
        assertThrows(IllegalArgumentException.class, () -> batch.withMaxRetries(-1)).getMessage());
    assertEquals(
        retriesError.getMessage(),
        assertThrows(IllegalArgumentException.class, () -> streaming.withMaxRetries(-1))
            .getMessage());

    NullPointerException policyError =
        assertThrows(NullPointerException.class, () -> job.withBackoff(null, Duration.ZERO));
    assertEquals(
        policyError.getMessage(),
        assertThrows(NullPointerException.class, () -> batch.withBackoff(null, Duration.ZERO))
            .getMessage());

    NullPointerException paramError =
        assertThrows(NullPointerException.class, () -> job.withBackoff(BackoffPolicy.FIXED, null));
    assertEquals(
        paramError.getMessage(),
        assertThrows(
                NullPointerException.class, () -> streaming.withBackoff(BackoffPolicy.FIXED, null))
            .getMessage());
  }

  @Test
  void streamingBatchSubmit_savesBatchBeforeChildrenAndUpdatesFinalTotal() {
    when(jobCrudStore.create(any())).thenAnswer(invocation -> invocation.getArgument(0));

    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("test-batch", service);
    builder.fromStream(Stream.of("one", "two", "three"));
    builder.withChunkSize(2);
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);

    var handle = service.submit(builder);

    InOrder inOrder = Mockito.inOrder(batchStore, jobBulkStore);
    inOrder.verify(batchStore).saveBatch(any());
    inOrder.verify(jobBulkStore, times(2)).bulkInsert(any());
    inOrder.verify(batchStore).updateBatchTotalItems(handle.id(), 3);
  }

  @Test
  void emptyBatchSubmit_delegatesCompletionToBatchService() {
    when(jobCrudStore.create(any())).thenAnswer(invocation -> invocation.getArgument(0));

    DefaultBatchBuilder builder = new DefaultBatchBuilder("empty-batch", service);

    var handle = service.submit(builder);

    verify(batchService).completeEmptyBatch(eq(handle.id()), any());
    verify(batchStore, never()).markBatchCompleteIfReady(handle.id());
  }

  @Test
  void checkCreate_skippedForDuplicateIdempotencyKey() {
    UUID existingId = UUID.randomUUID();
    JobEntity existing = savedEntity();
    existing.setId(existingId);
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString()))
        .thenReturn(Optional.of(existing.getId()));

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO);

    JobHandle handle = service.submit(builder);

    assertEquals(existingId, handle.id());
    verify(authorizationPolicy, never()).checkCreate(any(), any());
    verify(jobCrudStore, never()).create(any());
  }

  @Test
  void checkCreate_calledForEachChainStep() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .then(DefaultJobCreationServiceAuthorizationTest::noopTask)
                .then(DefaultJobCreationServiceAuthorizationTest::noopTask);

    service.submit(builder);

    // 1 parent + 2 chain steps
    verify(authorizationPolicy, times(3)).checkCreate(any(UUID.class), anyString());
  }

  @Test
  void singleJob_branchesInheritRootOptions() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());
    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .withMaxRetries(3)
                .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(2))
                .withTimeout(Duration.ofMinutes(5))
                .withPriority(JobPriority.HIGH)
                .thenOnSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask)
                .thenOnFailure(DefaultJobCreationServiceAuthorizationTest::noopTask);

    service.submit(builder);

    ArgumentCaptor<JobEntity> captor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, times(3)).create(captor.capture());
    for (JobEntity branch : captor.getAllValues().subList(1, 3)) {
      assertEquals(3, branch.getMaxRetries());
      assertEquals(BackoffPolicy.FIXED, branch.getBackoffPolicy());
      assertEquals(2000, branch.getBackoffParamMs());
      assertEquals(300, branch.getTimeoutSec());
      assertEquals(JobPriority.HIGH, branch.getPriority());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void batchSubmit_appliesSeparateCallbackOptions() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());
    DefaultBatchBuilder builder = new DefaultBatchBuilder("callbacks", service);
    builder.forEach(List.of("one"), DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder
        .withMaxRetries(3)
        .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(1))
        .withTimeout(Duration.ofMinutes(45))
        .thenOnBatchSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask)
        .withCallbackOptions(
            JobOptions.defaults()
                .withMaxRetries(2)
                .withTimeout(Duration.ofHours(1))
                .withPriority(JobPriority.HIGH));

    service.submit(builder);

    ArgumentCaptor<JobEntity> createdCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, times(2)).create(createdCaptor.capture());
    JobEntity parent = createdCaptor.getAllValues().get(0);
    assertEquals(JobPriority.NORMAL, parent.getPriority());
    assertEquals(0, parent.getMaxRetries());
    assertEquals(0, parent.getTimeoutSec());
    JobEntity callback = createdCaptor.getAllValues().get(1);
    assertEquals(2, callback.getMaxRetries());
    assertEquals(3600, callback.getTimeoutSec());
    assertEquals(JobPriority.HIGH, callback.getPriority());
    assertEquals(BackoffPolicy.NONE, callback.getBackoffPolicy());
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    JobEntity child = childrenCaptor.getValue().get(0);
    assertEquals(3, child.getMaxRetries());
    assertEquals(2700, child.getTimeoutSec());
    assertEquals(JobPriority.NORMAL, child.getPriority());
    assertEquals(BackoffPolicy.FIXED, child.getBackoffPolicy());
    assertEquals(1000, child.getBackoffParamMs());
  }

  @Test
  @SuppressWarnings("unchecked")
  void streamingBatchSubmit_appliesSeparateCallbackOptions() {
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());
    DefaultStreamingBatchBuilder<String> builder =
        new DefaultStreamingBatchBuilder<>("callbacks", service);
    builder.fromStream(Stream.of("one"));
    builder.process(DefaultJobCreationServiceAuthorizationTest::consumeString);
    builder
        .withMaxRetries(3)
        .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(1))
        .withTimeout(Duration.ofMinutes(45))
        .thenOnBatchSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask)
        .withCallbackOptions(
            JobOptions.defaults()
                .withMaxRetries(2)
                .withTimeout(Duration.ofHours(1))
                .withPriority(JobPriority.HIGH));

    service.submit(builder);

    ArgumentCaptor<JobEntity> createdCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, times(2)).create(createdCaptor.capture());
    JobEntity parent = createdCaptor.getAllValues().get(0);
    assertEquals(JobPriority.NORMAL, parent.getPriority());
    assertEquals(0, parent.getMaxRetries());
    assertEquals(0, parent.getTimeoutSec());
    JobEntity callback = createdCaptor.getAllValues().get(1);
    assertEquals(2, callback.getMaxRetries());
    assertEquals(3600, callback.getTimeoutSec());
    assertEquals(JobPriority.HIGH, callback.getPriority());
    assertEquals(BackoffPolicy.NONE, callback.getBackoffPolicy());
    ArgumentCaptor<List<JobEntity>> childrenCaptor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(childrenCaptor.capture());
    JobEntity child = childrenCaptor.getValue().get(0);
    assertEquals(3, child.getMaxRetries());
    assertEquals(2700, child.getTimeoutSec());
    assertEquals(JobPriority.NORMAL, child.getPriority());
    assertEquals(BackoffPolicy.FIXED, child.getBackoffPolicy());
    assertEquals(1000, child.getBackoffParamMs());
  }

  @Test
  void checkCreate_calledForWorkflowBranch() {
    when(jobCrudStore.findOriginalJobIdByIdempotencyKey(anyString())).thenReturn(Optional.empty());
    when(jobCrudStore.create(any())).thenAnswer(inv -> savedEntity());

    DefaultJobBuilder builder =
        (DefaultJobBuilder)
            DefaultJobBuilder.create(
                    service, DefaultJobCreationServiceAuthorizationTest::noopTask, Duration.ZERO)
                .thenOnSuccess(DefaultJobCreationServiceAuthorizationTest::noopTask);

    service.submit(builder);

    // 1 parent + 1 workflow branch
    verify(authorizationPolicy, times(2)).checkCreate(any(UUID.class), anyString());
  }
}
