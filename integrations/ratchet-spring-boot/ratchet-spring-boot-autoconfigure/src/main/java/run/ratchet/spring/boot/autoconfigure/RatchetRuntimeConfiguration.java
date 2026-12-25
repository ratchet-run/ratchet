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
package run.ratchet.spring.boot.autoconfigure;

import static run.ratchet.spring.boot.autoconfigure.RatchetAutoConfiguration.virtualThreadsEnabled;

import java.time.Clock;
import java.util.Objects;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.cdi.StandaloneExecutorProvider;
import run.ratchet.ri.core.BatchCompletionTransaction;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.PartitionService;
import run.ratchet.ri.core.RatchetRuntime;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.RetryBufferManager;
import run.ratchet.ri.core.StoreBackedStartupCoordinator;
import run.ratchet.ri.core.SystemJobCancellation;
import run.ratchet.ri.core.internal.BatchRecoveryTimer;
import run.ratchet.ri.core.internal.CancelRequestRelay;
import run.ratchet.ri.core.internal.CancelStatusReader;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DefaultDrainController;
import run.ratchet.ri.core.internal.DefaultJobArchivingService;
import run.ratchet.ri.core.internal.DefaultNodeIdentityProvider;
import run.ratchet.ri.core.internal.DefaultRecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.DynamicHeartbeatCalculator;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobArchivePass;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.JobTimeoutHandler;
import run.ratchet.ri.core.internal.LifecycleCallbackInvoker;
import run.ratchet.ri.core.internal.LogPurgeTimer;
import run.ratchet.ri.core.internal.NodeLiveness;
import run.ratchet.ri.core.internal.OrphanRecoveryTimer;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.ri.core.internal.PoolRegistry;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.PreExecutionValidator;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutionTuningProvider;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.store.converter.RuntimeContextInstallation;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;

/** Internal runtime wiring imported by the engine auto-configuration. */
@Configuration(proxyBeanMethods = false)
class RatchetRuntimeConfiguration {
  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RetryBufferManager retryBufferManager(
      JobStateManager jobStateManager,
      PostExecutionHandler lifecycleFacade,
      JobStore store,
      PreExecutionValidator validationFacade,
      JobPayloadInvoker payloadInvoker,
      PayloadSerializer payloadSerializer,
      ExecutionObserver observabilityFacade,
      Clock clock,
      JobLoggerFactory jobLoggerFactory,
      ErrorSanitizer errorSanitizer) {
    return new RetryBufferManager(
        jobStateManager,
        lifecycleFacade,
        store,
        new LifecycleCallbackInvoker(
            validationFacade,
            payloadInvoker,
            payloadSerializer,
            observabilityFacade,
            clock,
            errorSanitizer,
            jobLoggerFactory));
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RetryBufferDrainer retryBufferDrainer(
      RetryBufferManager retryBufferManager,
      JobSubmissionService jobSubmissionService,
      PoolRegistry poolRegistry,
      DrainController drainController,
      RatchetOptions options,
      JobStateFlusher jobStateFlusher) {
    return new RetryBufferDrainer(
        retryBufferManager,
        jobSubmissionService,
        poolRegistry,
        drainController,
        options,
        jobStateFlusher);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(StartupCoordinator.class)
  StoreBackedStartupCoordinator storeBackedStartupCoordinator(
      JobStore store, NodeIdentityProvider nodeIdentityProvider) {
    return new StoreBackedStartupCoordinator(
        store.capability(LockStore.class).orElse(null), nodeIdentityProvider);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(JobArchivePass.class)
  JobArchivePass jobArchivePass(JobStore store, SingletonLeaseService leases, Clock clock) {
    return new JobArchivePass(store.capability(ArchiveStore.class).orElse(null), leases, clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(JobArchivingService.class)
  DefaultJobArchivingService defaultJobArchivingService(
      JobArchivePass archivePass, ExecutorProvider executorProvider, Clock clock) {
    return new DefaultJobArchivingService(archivePass, executorProvider, clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  LogPurgeTimer logPurgeTimer(
      JobStore store, SingletonLeaseService singletonLeaseService, Clock clock) {
    return new LogPurgeTimer(
        store.capability(JobAuditStore.class).orElse(null), singletonLeaseService, clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RecurringRegistrationState recurringRegistrationState() {
    return new RecurringRegistrationState();
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  SingletonLeaseService singletonLeaseService(
      JobStore store, NodeIdentityProvider nodeIdentityProvider) {
    return new SingletonLeaseService(
        store.capability(LockStore.class).orElse(null), nodeIdentityProvider);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(DrainController.class)
  DefaultDrainController defaultDrainController() {
    return new DefaultDrainController();
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  JobStateFlusher jobStateFlusher(RatchetOptions options) {
    return new JobStateFlusher(options);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  BatchRecoveryTimer batchRecoveryTimer(
      RatchetOptions options,
      BatchService batchService,
      SingletonLeaseService singletonLeaseService,
      PartitionService partitions) {
    BatchRecoveryTimer timer = new BatchRecoveryTimer(batchService, singletonLeaseService, options);
    timer.configurePartitions(partitions);
    return timer;
  }

  @Bean(destroyMethod = "shutdown")
  @ConditionalOnMissingBean(ExecutorProvider.class)
  StandaloneExecutorProvider ratchetExecutorProvider(RatchetOptions options) {
    return new StandaloneExecutorProvider(() -> options.execution().releaseThreads());
  }

  @Bean
  @ConditionalOnMissingBean
  InternalEventPublisher internalEventPublisher(ApplicationEventPublisher publisher) {
    InternalEventPublisher events = new InternalEventPublisher();
    events.addListener(publisher::publishEvent);
    return events;
  }

  @Bean
  @ConditionalOnMissingBean
  PoolRegistry poolRegistry(
      RatchetOptions options,
      Environment environment,
      ExecutorProvider executorProvider,
      MetricsCollector metricsCollector,
      ExecutionTuningProvider tuning) {
    return PoolRegistry.create(
        options, executorProvider, metricsCollector, tuning, virtualThreadsEnabled(environment));
  }

  @Bean
  @ConditionalOnMissingBean
  DynamicHeartbeatCalculator dynamicHeartbeatCalculator(
      JobStore store, RatchetOptions options, Clock clock) {
    return new DynamicHeartbeatCalculator(
        store,
        options.node().heartbeatIntervalSeconds(),
        options.polling().minDelayMs(),
        options.polling().maxDelayMs(),
        clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(NodeIdentityProvider.class)
  DefaultNodeIdentityProvider nodeIdentityProvider(
      ExecutorProvider executor, RatchetOptions options) {
    return new DefaultNodeIdentityProvider(executor, options.node().explicitNodeId().orElse(null));
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  NodeLiveness nodeLiveness(
      NodeIdentityProvider node,
      JobStore store,
      DynamicHeartbeatCalculator heartbeat,
      RatchetOptions options,
      Clock clock) {
    return new NodeLiveness(
        node,
        store,
        store,
        store.capability(ClaimExecutionAuditStore.class).orElse(null),
        heartbeat,
        options.node().heartbeatIntervalSeconds(),
        options.node().orphanGraceSeconds(),
        options.node().maxCrashRedeliveries(),
        options.node().dynamicHeartbeatEnabled(),
        clock);
  }

  @Bean
  @ConditionalOnMissingBean
  OrphanRecoveryTimer orphanRecoveryTimer(
      JobStore store,
      ResourcePermitService permits,
      SingletonLeaseService leases,
      RatchetOptions options,
      PostExecutionHandler postExecutionHandler,
      PreExecutionValidator validationFacade,
      JobPayloadInvoker payloadInvoker,
      PayloadSerializer payloadSerializer,
      ExecutionObserver observabilityFacade,
      JobLoggerFactory jobLoggerFactory,
      ErrorSanitizer errorSanitizer,
      ObjectProvider<SystemJobCancellation> cancellation,
      WorkflowScheduler workflows,
      Clock clock) {
    OrphanRecoveryTimer timer =
        new OrphanRecoveryTimer(
            store,
            store,
            store,
            permits,
            leases,
            postExecutionHandler,
            new LifecycleCallbackInvoker(
                    validationFacade,
                    payloadInvoker,
                    payloadSerializer,
                    observabilityFacade,
                    clock,
                    errorSanitizer,
                    jobLoggerFactory)
                ::invokeOnFailureInJobContext,
            errorSanitizer,
            options.node().maxCrashRedeliveries(),
            options.node().orphanGraceSeconds(),
            options.node().orphanRecoveryLeaseTtlSeconds(),
            clock);
    timer.configureSubmitRecovery(
        store.capability(JobQueryStore.class).orElse(null),
        workflows::cancelChain,
        id -> cancellation.getObject().cancel(id));
    return timer;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RatchetRuntime ratchetRuntime(
      JobLoggerFactory loggers,
      JobStore logStore,
      BatchCompletionTransaction logTransactions,
      MetricsCollector logMetrics,
      Poller poller,
      RecurringScheduler recurring,
      OrphanRecoveryTimer orphanRecovery,
      BatchRecoveryTimer batchRecovery,
      CancelRequestRelay cancelRequestRelay,
      JobStateFlusher jobStateFlusher,
      DeadLetterService deadLetter,
      DurableTerminalEvents durableEvents,
      JobArchivingService archiving,
      LogPurgeTimer logPurge,
      PollerWakeupListener wakeup,
      ExecutorProvider executor,
      NodeIdentityProvider node,
      NodeLiveness nodeLiveness,
      DrainController drain,
      RatchetOptions options,
      JobExecutionCoordinator coordinator,
      ClusterCoordinator cluster,
      SpringRecurringDiscovery discovery,
      ConfigurableListableBeanFactory beanFactory,
      RatchetProperties properties,
      RuntimeContextInstallation installation,
      JobExecutorService jobExecutor) {
    installation.releaseWhen(jobExecutor.onIdle(installation::releaseIfRequested));
    SpringLifecycleHooks hooks = new SpringLifecycleHooks(beanFactory);
    RatchetRuntime runtime =
        new RatchetRuntime(
            poller,
            recurring,
            orphanRecovery,
            batchRecovery,
            cancelRequestRelay,
            jobStateFlusher,
            deadLetter,
            durableEvents,
            archiving,
            logPurge,
            wakeup,
            executor,
            node,
            nodeLiveness,
            drain,
            options,
            coordinator,
            cluster,
            hooks::acquire,
            hooks::release,
            () -> {
              Objects.requireNonNull(
                  executor.getScheduledExecutor(), "Ratchet scheduled executor must not be null");
              discovery.register();
            });
    runtime.configureLogs(
        loggers,
        logStore.capability(JobAuditStore.class).orElse(null),
        logTransactions,
        logMetrics);
    runtime.setShutdownTimeout(properties.getShutdownTimeout());
    return runtime;
  }

  @Bean
  @ConditionalOnMissingBean(RecurringAnnotationMaintenanceService.class)
  DefaultRecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService(
      JobStore store) {
    return new DefaultRecurringAnnotationMaintenanceService(store);
  }

  @Bean
  SpringRecurringDiscovery springRecurringDiscovery(
      ConfigurableListableBeanFactory factory,
      InvocationSubmissionService submissions,
      JobStore store,
      RecurringAnnotationMaintenanceService maintenance,
      RecurringMethodInvoker invoker,
      StartupCoordinator startup,
      RecurringRegistrationState registration,
      RatchetOptions options,
      Clock clock) {
    return new SpringRecurringDiscovery(
        factory, submissions, store, maintenance, invoker, startup, registration, options, clock);
  }

  @Bean
  SpringRatchetLifecycle springRatchetLifecycle(
      RatchetRuntime runtime, RuntimeContextInstallation installation) {
    return new SpringRatchetLifecycle(runtime, installation);
  }

  @Bean
  @ConditionalOnMissingBean
  CancelStatusReader cancelStatusReader(JobStore store) {
    return new CancelStatusReader(store);
  }

  @Bean
  @ConditionalOnMissingBean
  CancelRequestRelay cancelRequestRelay(
      JobTimeoutHandler timeoutHandler,
      CancelStatusReader statusReader,
      InternalEventPublisher events,
      Clock clock) {
    return new CancelRequestRelay(timeoutHandler, statusReader, events, clock);
  }
}
