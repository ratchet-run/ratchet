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
package run.ratchet.micronaut;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.BusinessKeyLookup;
import run.ratchet.api.ClusterQueryService;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.IdempotencyKeyLookup;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.micronaut.internal.CircuitBreakerProtectedInterceptor;
import run.ratchet.micronaut.internal.NoTransactionOperations;
import run.ratchet.micronaut.internal.RatchetTransactionBoundary;
import run.ratchet.micronaut.internal.tx.MicronautCancelStatusReader;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.core.BatchCompletionTransaction;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DefaultJobCreationService;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.JobTypeRateLimiter;
import run.ratchet.ri.core.PartitionService;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RatchetRuntime;
import run.ratchet.ri.core.RecurringJobExecutor;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.RetryBufferManager;
import run.ratchet.ri.core.SubmissionFailureHandler;
import run.ratchet.ri.core.SubmissionGateChecker;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.core.internal.AttemptCompletions;
import run.ratchet.ri.core.internal.BatchRecoveryTimer;
import run.ratchet.ri.core.internal.CancelRequestRelay;
import run.ratchet.ri.core.internal.CancelStatusReader;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DoNotRetryPolicy;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.DynamicHeartbeatCalculator;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.ExecutionTargetRouter;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobArchivePass;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.JobTimeoutHandler;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.LogPurgeTimer;
import run.ratchet.ri.core.internal.NodeLiveness;
import run.ratchet.ri.core.internal.OrphanRecoveryTimer;
import run.ratchet.ri.core.internal.OutboxDeleter;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerCycleExecutor;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.ri.core.internal.PoolRegistry;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.PreExecutionValidator;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.core.internal.TerminalEventRelay;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.resilience.CircuitBreakerRegistry;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.security.JobSecurityValidator;
import run.ratchet.ri.security.PackagePrefixClassPolicy;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.CircuitBreakerConfigProvider;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutionTuningProvider;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.JobInvocationResolver;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.NodeTagAffinityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.PollingStrategyProvider;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.ResilienceStrategy;
import run.ratchet.spi.ResultPersistenceStrategy;
import run.ratchet.spi.RetryPolicy;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.PartitionSetEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.PartitionStore;

class RatchetEngineWiringTest {

  @Test
  void logSettingsReachEngine() {
    try (var context =
        TestContexts.engine(
            Map.of("ratchet.logs.save-enabled", true, "ratchet.logs.min-level", "WARN"))) {
      context.start();
      var options = context.getBean(RatchetOptions.class).maintenance();
      assertTrue(options.logSaveEnabled());
      assertEquals("WARN", options.logMinLevel());
    }
  }

  @Test
  void releasePoolUsesOptionsBean() throws Exception {
    try (var context = TestContexts.engine(Map.of("ratchet.worker.release-threads", 4))) {
      context.start();
      var executor = context.getBean(ExecutorProvider.class).getReleaseExecutor();
      Field scheduler = executor.getClass().getDeclaredField("scheduler");
      scheduler.setAccessible(true);
      ScheduledThreadPoolExecutor pool = (ScheduledThreadPoolExecutor) scheduler.get(executor);
      assertEquals(4, context.getBean(RatchetOptions.class).execution().releaseThreads());
      assertEquals(4, pool.getCorePoolSize());
    }
  }

  @Test
  void archivingCanBeTriggeredThroughTheBean() throws Exception {
    // Transaction advice rejects a method that returns a Future, so this bean must not carry it.
    try (var context = TestContexts.engine(Map.of())) {
      context.start();
      context.getBean(JobArchivingService.class).triggerArchiving().get(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void cancellationServicesShareOneTimeoutHandler() {
    // The cancellation relay and executor resolve a single set of cancellation services.
    try (var context = TestContexts.engine(Map.of())) {
      context.start();
      assertEquals(1, context.getBeansOfType(JobTimeoutHandler.class).size());
      assertEquals(1, context.getBeansOfType(CancelRequestRelay.class).size());
      assertEquals(1, context.getBeansOfType(CancelStatusReader.class).size());
      assertInstanceOf(
          MicronautCancelStatusReader.class, context.getBean(CancelStatusReader.class));
    }
  }

  @Test
  void customNodeIdentityStillGetsRuntimeLiveness() {
    JobStore store = mock(JobStore.class);
    when(store.resetOrphanJobsForNode(eq("custom-micronaut"), eq(3), anyInt()))
        .thenReturn(new OrphanRecovery(0, 0, 0, List.of()));
    when(store.resetOrphanJobsBefore(any(), eq(3), anyInt()))
        .thenReturn(new OrphanRecovery(0, 0, 0, List.of()));
    NodeIdentityProvider custom = () -> "custom-micronaut";
    try (var context = TestContexts.core(Map.of())) {
      context.registerSingleton(JobStore.class, store);
      context.registerSingleton(RatchetRuntime.class, mock(RatchetRuntime.class));
      context.registerSingleton(NodeIdentityProvider.class, custom);
      context.start();
      assertEquals(custom, context.getBean(NodeIdentityProvider.class));
      assertEquals(1, context.getBeansOfType(NodeIdentityProvider.class).size());
      assertEquals(1, context.getBeansOfType(NodeLiveness.class).size());
      NodeLiveness liveness = context.getBean(NodeLiveness.class);
      try {
        liveness.init();
        verify(store).upsertHeartbeat(eq("custom-micronaut"), any());
        verify(store).resetOrphanJobsForNode(eq("custom-micronaut"), eq(3), anyInt());
      } finally {
        liveness.shutdown();
      }
    }
  }

  @Test
  void partitionSweepCancelsWithoutCallingCustomScheduler() {
    JobSchedulerService custom = mock(JobSchedulerService.class);
    JobStore store = mock(JobStore.class);
    UUID parentId = incompletePartitionGeneration(store);
    when(store.cancelRunningJob(parentId, null)).thenReturn(true);
    try (var context = TestContexts.core(Map.of())) {
      context.registerSingleton(JobStore.class, store);
      context.registerSingleton(RatchetRuntime.class, mock(RatchetRuntime.class));
      context.registerSingleton(JobSchedulerService.class, custom);
      context.start();
      context.getBean(PartitionService.class).sweep();
      verify(custom, never()).cancelJob(parentId);
      verify(store).cancelRunningJob(parentId, null);
    }
  }

  private UUID incompletePartitionGeneration(JobStore store) {
    PartitionStore partitions = mock(PartitionStore.class);
    BatchStore batches = mock(BatchStore.class);
    when(store.capability(PartitionStore.class)).thenReturn(Optional.of(partitions));
    when(store.capability(BatchStore.class)).thenReturn(Optional.of(batches));
    PartitionSetEntity set = new PartitionSetEntity();
    set.setSetId(UUID.randomUUID());
    set.setLatestBatchId(UUID.randomUUID());
    set.setLatestGeneration(1);
    set.setGenerationStartedAt(Instant.now().minus(Duration.ofHours(1)));
    JobEntity parent = new JobEntity();
    parent.setId(set.getLatestBatchId());
    parent.setStatus(JobStatus.RUNNING);
    BatchEntity batch = new BatchEntity();
    batch.setTotalItems(2);
    when(store.findMetadataById(parent.getId()))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(batches.findBatchById(parent.getId())).thenReturn(Optional.of(batch));
    when(partitions.findUnsealedSets(null, 100)).thenReturn(List.of(set));
    when(partitions.findUnsealedSets(set.getSetId(), 100)).thenReturn(List.of());
    return parent.getId();
  }

  @Test
  void partitionOptionsAndOptionalCapabilityBindThroughEngine() {
    try (var context =
        TestContexts.engine(
            Map.of("ratchet.batch.max-partitions", 23, "ratchet.batch.partition-grace", "PT2M"))) {
      context.start();
      var options = context.getBean(RatchetOptions.class);
      assertEquals(23, options.maintenance().batchMaxPartitions());
      assertEquals(Duration.ofMinutes(2), options.maintenance().batchPartitionGrace());
      assertTrue(context.getBean(PartitionService.class).getPartitionSet("unknown").isEmpty());
    }
  }

  @Test
  void checkpointIntervalBindsThroughEngineOptions() {
    try (ApplicationContext context =
        TestContexts.engine(Map.of("ratchet.execution.checkpoint-flush-interval-ms", 250))) {
      context.start();
      assertEquals(
          250L, context.getBean(RatchetOptions.class).execution().checkpointFlushIntervalMs());
    }
  }

  @Test
  void progressIntervalBindsThroughEngineOptions() {
    try (ApplicationContext context =
        TestContexts.engine(Map.of("ratchet.execution.progress-flush-interval-ms", 250))) {
      context.start();
      assertEquals(
          250L, context.getBean(RatchetOptions.class).execution().progressFlushIntervalMs());
    }
  }

  public static class ContinuationJob {
    public static void run() {
      JobContext.current().requestContinuation();
    }
  }

  @Test
  void continuationLimitBindsThroughEngineOptions() throws Exception {
    try (ApplicationContext context =
        TestContexts.engine(
            Map.of(
                "ratchet.execution.max-continuations",
                250,
                "ratchet.allowed-packages",
                "run.ratchet.micronaut"))) {
      context.start();
      assertEquals(250, context.getBean(RatchetOptions.class).execution().maxContinuations());
      var store = context.getBean(JobStore.class);
      var state = mock(JobStateStore.class);
      when(store.capability(JobStateStore.class)).thenReturn(Optional.of(state));
      var job = new JobEntity();
      job.setId(UUID.randomUUID());
      job.setClaimSeq(1L);
      job.setPickedBy(context.getBean(NodeIdentityProvider.class).getNodeId());
      job.setJobType(JobExecutionType.SINGLE);
      job.setStatus(JobStatus.RUNNING);
      job.setTimeoutSec(30);
      job.setPayload(
          new JobPayload(ContinuationJob.class.getName(), "run", "()V", true, List.of(), null));
      when(store.getJobStatus(job.getId())).thenReturn(JobStatus.RUNNING);
      when(store.commitCompletion(any(JobCompletionPlan.class)))
          .thenReturn(JobCompletionResult.durable(null));
      when(state.getState(job.getId(), "ratchet.continuation"))
          .thenReturn(Optional.of(new JobStateStore.VersionedState("{\"count\":250}", 1)));
      var executor = context.getBean(JobExecutorService.class);
      var pool = context.getBean(PoolRegistry.class).pool(ExecutorTargets.PLATFORM);
      assertTrue(pool.tryAcquirePermit(JobExecutionType.SINGLE));
      var result = executor.execute(job, ExecutorTargets.PLATFORM);
      result.future().get(10, TimeUnit.SECONDS);
      var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
      verify(store).commitCompletion(plan.capture());
      assertEquals(JobStatus.FAILED, plan.getValue().terminalStatus());
      assertTrue(
          plan.getValue().errorMessage().contains("Continuation limit 250 reached"),
          plan.getValue().errorMessage());
    }
  }

  public interface Shape {}

  public record Circle(double radius) implements Shape {}

  public static class DrawingJob {
    public static void draw(Shape shape) {}
  }

  @Factory
  @Requires(property = "test.argument-resolver")
  static class SchedulerBackedResolver {
    @Singleton
    PreExecutionArgResolver argumentResolver(JobSchedulerService scheduler) {
      return (jobId, invocation) -> invocation;
    }
  }

  @Test
  void submissionLeavesArgumentsToAResolverThatUsesTheScheduler() {
    Circle circle = new Circle(2);
    for (boolean resolver : new boolean[] {false, true}) {
      JobStore store = mock(JobStore.class);
      when(store.create(any())).thenAnswer(call -> call.getArgument(0));
      Map<String, Object> properties = new HashMap<>();
      properties.put("ratchet.allowed-packages", "run.ratchet.micronaut");
      if (resolver) properties.put("test.argument-resolver", true);
      try (var context = TestContexts.core(properties)) {
        context.registerSingleton(JobStore.class, store);
        context.registerSingleton(RatchetRuntime.class, mock(RatchetRuntime.class));
        context.start();
        assertEquals(resolver, context.containsBean(PreExecutionArgResolver.class));
        var scheduler = context.getBean(JobSchedulerService.class);
        if (resolver) {
          scheduler.enqueueNow(() -> DrawingJob.draw(circle));
          verify(store).create(any());
        } else {
          var failure =
              assertThrows(
                  IllegalArgumentException.class,
                  () -> scheduler.enqueueNow(() -> DrawingJob.draw(circle)));
          assertTrue(failure.getMessage().contains("Argument 1"), failure.getMessage());
          verify(store, never()).create(any());
        }
      }
    }
  }

  @Test
  void durableConfigurationAndSharedServiceAreWired() {
    try (var context = TestContexts.engine(Map.of("ratchet.events.durable", true))) {
      context.start();
      assertTrue(context.getBean(RatchetOptions.class).events().durable());
      assertNotNull(context.getBean(DurableTerminalEvents.class));
    }
  }

  @Test
  void schemaMigrationDefaultsAndExplicitOverrides() {
    for (Map<String, Object> values :
        List.<Map<String, Object>>of(
            Map.of(),
            Map.of("ratchet.schema.auto-migrate", false),
            Map.of("ratchet.schema.auto-migrate", true))) {
      try (var context = TestContexts.engine(values)) {
        context.start();
        assertEquals(
            values.getOrDefault("ratchet.schema.auto-migrate", true),
            context.getBean(RatchetOptions.class).schema().autoMigrate());
      }
    }
  }

  @Test
  void mandatoryOnlyStoreResolvesFullGraphWithoutTransactionManager() {
    try (var context = TestContexts.engine(Map.of())) {
      context.start();
      assertNotNull(context.getBean(JobSchedulerService.class));
      assertNotNull(context.getBean(BusinessKeyLookup.class));
      assertNotNull(context.getBean(IdempotencyKeyLookup.class));
      assertNotNull(context.getBean(MicronautRecurringDiscovery.class));
      assertNotNull(context.getBean(RecurringAnnotationMaintenanceService.class));
      assertFalse(context.getBean(PoolRegistry.class).hasPool(ExecutorTargets.VIRTUAL));
      var operations = context.getBean(NoTransactionOperations.class);
      assertEquals(Optional.empty(), operations.findTransactionStatus());
      // A real proxied, class-level NOT_SUPPORTED bean must be callable without a tx manager.
      assertEquals(
          0,
          context
              .getBean(RecurringAnnotationMaintenanceService.class)
              .cancelOrphanedRecurringAnnotationJobs(Set.of(), Instant.now()));
    }
  }

  @Test
  void customSchedulerDoesNotRemoveInternalMaintenance() {
    var scheduler = mock(JobSchedulerService.class);
    try (var context = TestContexts.engine(Map.of())) {
      context.registerSingleton(JobSchedulerService.class, scheduler);
      context.start();
      assertSame(scheduler, context.getBean(JobSchedulerService.class));
      assertNotNull(context.getBean(RecurringAnnotationMaintenanceService.class));
      assertNotNull(context.getBean(MicronautRecurringDiscovery.class));
    }
  }

  @Test
  void schedulerInjectsUserCoreCreationServiceInsteadOfTheCarrier() {
    var creation = mock(DefaultJobCreationService.class);
    try (var context = TestContexts.engine(Map.of())) {
      context.registerSingleton(DefaultJobCreationService.class, creation);
      context.start();
      context.getBean(JobSchedulerService.class).enqueue(() -> {}).submit();
      verify(creation).submit(any(JobBuilder.class));
    }
  }

  @Test
  void disabledRatchetDoesNotCreateEngine() {
    try (var context = TestContexts.core(Map.of("ratchet.enabled", false))) {
      context.registerSingleton(JobStore.class, mock(JobStore.class));
      context.start();
      assertFalse(context.containsBean(JobSchedulerService.class));
      assertFalse(context.containsBean(RatchetOptions.class));
      assertNotNull(context.getBean(CircuitBreakerProtectedInterceptor.class));
    }
  }

  @Test
  void noStoreHasOnlyFrameworkAdapters() {
    try (var context = TestContexts.core(Map.of())) {
      context.start();
      assertNotNull(context.getBean(RatchetOptions.class));
      assertFalse(context.containsBean(JobSchedulerService.class));
      assertNotNull(context.getBean(CircuitBreakerProtectedInterceptor.class));
    }
  }

  @Test
  void customExecutorRemainsLazy() {
    var executor = mock(ExecutorProvider.class);
    try (var context = TestContexts.engine(Map.of())) {
      context.registerSingleton(ExecutorProvider.class, executor);
      context.start();
      context.getBean(PoolRegistry.class);
      assertSame(executor, context.getBean(ExecutorProvider.class));
      verifyNoInteractions(executor);
    }
  }

  @Test
  void virtualSettingRespectsRuntimeAndExplicitDefault() {
    try (var context =
        TestContexts.engine(
            Map.of(
                "micronaut.executors.default.virtual",
                true,
                "ratchet.worker.default-threading-mode",
                "platform"))) {
      context.start();
      assertEquals(
          Runtime.version().feature() >= 21,
          context.getBean(PoolRegistry.class).hasPool(ExecutorTargets.VIRTUAL));
    }
  }

  @Test
  void userSingletonsAreTheOnlyBeansEvenWithEmptyAllowedPackages() {
    var policy = mock(ClassPolicy.class);
    var executor = mock(ExecutorProvider.class);
    var serializer = mock(PayloadSerializer.class);
    var resolver = mock(BeanResolver.class);
    var metrics = mock(MetricsCollector.class);
    var service = mock(JobSubmissionService.class);
    try (var context = TestContexts.engine(Map.of("ratchet.allowed-packages", ""))) {
      context.registerSingleton(ClassPolicy.class, policy);
      context.registerSingleton(ExecutorProvider.class, executor);
      context.registerSingleton(PayloadSerializer.class, serializer);
      context.registerSingleton(BeanResolver.class, resolver);
      context.registerSingleton(MetricsCollector.class, metrics);
      context.registerSingleton(JobSubmissionService.class, service);
      context.start();
      // Enumerating ClassPolicy would build the throwing default if it were still enabled.
      assertOnlyBean(context, ClassPolicy.class, policy);
      assertOnlyBean(context, ExecutorProvider.class, executor);
      assertOnlyBean(context, PayloadSerializer.class, serializer);
      assertOnlyBean(context, BeanResolver.class, resolver);
      assertOnlyBean(context, MetricsCollector.class, metrics);
      assertOnlyBean(context, JobSubmissionService.class, service);
      assertFalse(context.containsBean(PackagePrefixClassPolicy.class));
    }
  }

  private static <T> void assertOnlyBean(ApplicationContext context, Class<T> type, T singleton) {
    var beans = context.getBeansOfType(type);
    assertEquals(1, beans.size(), type.getName());
    assertSame(singleton, beans.iterator().next(), type.getName());
    var provided = context.getProvider(type).stream().toList();
    assertEquals(1, provided.size(), type.getName());
    assertSame(singleton, provided.get(0), type.getName());
  }

  // Mirrors the Spring override contract, including SPI types rather than carrier subclasses.
  private static final Map<String, Class<?>> OVERRIDE_TYPES =
      Map.ofEntries(
          Map.entry("ratchetOptions", RatchetOptions.class),
          Map.entry("ratchetClock", Clock.class),
          Map.entry("ratchetMetricsCollector", MetricsCollector.class),
          Map.entry("ratchetTracingCollector", TracingCollector.class),
          Map.entry("ratchetClusterCoordinator", ClusterCoordinator.class),
          Map.entry("ratchetPayloadSerializer", PayloadSerializer.class),
          Map.entry("ratchetAfterCommitRegistrar", AfterCommitRegistrar.class),
          Map.entry("ratchetBeanResolver", BeanResolver.class),
          Map.entry("ratchetClassPolicy", ClassPolicy.class),
          Map.entry("defaultResultPersistenceStrategy", ResultPersistenceStrategy.class),
          Map.entry("jobStateManager", JobStateManager.class),
          Map.entry("recurringJobExecutor", RecurringJobExecutor.class),
          Map.entry("defaultJobLoggerFactory", JobLoggerFactory.class),
          Map.entry("defaultResourcePermitService", ResourcePermitService.class),
          Map.entry("defaultRecurringScheduler", RecurringScheduler.class),
          Map.entry("jobSuccessFinalizer", AttemptCompletions.class),
          Map.entry("pollerWakeupListener", PollerWakeupListener.class),
          Map.entry("jobPayloadInvoker", JobPayloadInvoker.class),
          Map.entry("deadLetterService", DeadLetterService.class),
          Map.entry("defaultPollerScheduler", PollerScheduler.class),
          Map.entry("postExecutionHandler", PostExecutionHandler.class),
          Map.entry("workflowScheduler", WorkflowScheduler.class),
          Map.entry("jobExecutionCoordinator", JobExecutionCoordinator.class),
          Map.entry("executionTargetRouter", ExecutionTargetRouter.class),
          Map.entry("preExecutionValidator", PreExecutionValidator.class),
          Map.entry("pollerCycleExecutor", PollerCycleExecutor.class),
          Map.entry("jobArchivePass", JobArchivePass.class),
          Map.entry("recurringMethodInvoker", RecurringMethodInvoker.class),
          Map.entry("defaultJobExecutorService", JobExecutorService.class),
          Map.entry("poller", Poller.class),
          Map.entry("executionObserver", ExecutionObserver.class),
          Map.entry("jobWakeupService", JobWakeupService.class),
          Map.entry("batchCompletionTransaction", BatchCompletionTransaction.class),
          Map.entry("batchService", BatchService.class),
          Map.entry("jobTimeoutHandler", JobTimeoutHandler.class),
          Map.entry("defaultRetryPolicy", RetryPolicy.class),
          Map.entry("defaultCircuitBreakerConfigProvider", CircuitBreakerConfigProvider.class),
          Map.entry("circuitBreakerRegistry", CircuitBreakerRegistry.class),
          Map.entry("defaultJobInvocationResolver", JobInvocationResolver.class),
          Map.entry("permitAllJobAuthorizationPolicy", JobAuthorizationPolicy.class),
          Map.entry("jobPayloadInputValidator", JobPayloadInputValidator.class),
          Map.entry("jobSecurityValidator", JobSecurityValidator.class),
          Map.entry("defaultPollingStrategyProvider", PollingStrategyProvider.class),
          Map.entry("defaultExecutionTuningProvider", ExecutionTuningProvider.class),
          Map.entry("jobTypeRateLimiter", JobTypeRateLimiter.class),
          Map.entry("doNotRetryPolicy", DoNotRetryPolicy.class),
          Map.entry("callerPrincipalProvider", CallerPrincipalProvider.class),
          Map.entry("errorSanitizer", ErrorSanitizer.class),
          Map.entry("resilienceStrategy", ResilienceStrategy.class),
          Map.entry("nodeTagAffinityProvider", NodeTagAffinityProvider.class),
          Map.entry("workflowConditionEvaluator", WorkflowConditionEvaluator.class),
          Map.entry("defaultJobQueryService", JobQueryService.class),
          Map.entry("jobSubmissionService", JobSubmissionService.class),
          Map.entry("submissionFailureHandler", SubmissionFailureHandler.class),
          Map.entry("defaultInvocationSubmissionService", InvocationSubmissionService.class),
          Map.entry("defaultClusterQueryService", ClusterQueryService.class),
          Map.entry("submissionGateChecker", SubmissionGateChecker.class),
          Map.entry("defaultJobCreationService", DefaultJobCreationService.class),
          Map.entry("defaultJobSchedulerService", JobSchedulerService.class),
          Map.entry("retryBufferManager", RetryBufferManager.class),
          Map.entry("retryBufferDrainer", RetryBufferDrainer.class),
          Map.entry("storeBackedStartupCoordinator", StartupCoordinator.class),
          Map.entry("defaultJobArchivingService", JobArchivingService.class),
          Map.entry("logPurgeTimer", LogPurgeTimer.class),
          Map.entry("recurringRegistrationState", RecurringRegistrationState.class),
          Map.entry("singletonLeaseService", SingletonLeaseService.class),
          Map.entry("defaultDrainController", DrainController.class),
          Map.entry("batchRecoveryTimer", BatchRecoveryTimer.class),
          Map.entry("jobStateFlusher", JobStateFlusher.class),
          Map.entry("ratchetExecutorProvider", ExecutorProvider.class),
          Map.entry("internalEventPublisher", InternalEventPublisher.class),
          Map.entry("poolRegistry", PoolRegistry.class),
          Map.entry("dynamicHeartbeatCalculator", DynamicHeartbeatCalculator.class),
          Map.entry("nodeIdentityProvider", NodeIdentityProvider.class),
          Map.entry("orphanRecoveryTimer", OrphanRecoveryTimer.class),
          Map.entry("durableTerminalEvents", DurableTerminalEvents.class),
          Map.entry("outboxDeleter", OutboxDeleter.class),
          Map.entry("terminalEventRelay", TerminalEventRelay.class),
          Map.entry("ratchetRuntime", RatchetRuntime.class),
          Map.entry(
              "recurringAnnotationMaintenanceService",
              RecurringAnnotationMaintenanceService.class));

  @Test
  void everyDefaultAcceptsAUserBean() {
    for (Class<?> factory :
        new Class<?>[] {
          RatchetAutoConfiguration.class,
          RatchetPolicyConfiguration.class,
          RatchetSubmissionConfiguration.class,
          RatchetExecutionConfiguration.class,
          RatchetRuntimeConfiguration.class
        }) {
      for (Method method : factory.getDeclaredMethods()) {
        if (!method.isAnnotationPresent(Singleton.class)
            || !OVERRIDE_TYPES.containsKey(method.getName())) continue;
        Class<?> type = OVERRIDE_TYPES.get(method.getName());
        assertNotNull(type, method.toString());
        assertTrue(type.isAssignableFrom(method.getReturnType()), method.toString());
        assertOverride(type, !method.isAnnotationPresent(RatchetTransactionBoundary.class));
      }
    }
  }

  private <T> void assertOverride(Class<T> type, boolean onlyBean) {
    T replacement =
        type == Clock.class
            ? type.cast(Clock.systemUTC())
            : type == RatchetOptions.class ? type.cast(RatchetOptions.defaults()) : mock(type);
    try (ApplicationContext context = TestContexts.core(Map.of(), replacement)) {
      context.registerSingleton(JobStore.class, mock(JobStore.class));
      if (type != RatchetRuntime.class)
        context.registerSingleton(RatchetRuntime.class, mock(RatchetRuntime.class));
      context.start();
      assertSame(replacement, context.getBean(type), type.getName());
      assertSame(replacement, context.getProvider(type).get(), type.getName());
      if (onlyBean) assertOnlyBean(context, type, replacement);
    }
  }
}
