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

import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.transaction.PlatformTransactionManager;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.core.BatchCompletionTransaction;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DefaultJobLoggerFactory;
import run.ratchet.ri.core.DefaultResultPersistenceStrategy;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RecurringJobExecutor;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.ri.core.SystemJobCancellation;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.core.internal.AttemptCompletions;
import run.ratchet.ri.core.internal.AttemptRunner;
import run.ratchet.ri.core.internal.ConnectionPoolSize;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DefaultJobExecutorService;
import run.ratchet.ri.core.internal.DefaultPollerScheduler;
import run.ratchet.ri.core.internal.DefaultRecurringScheduler;
import run.ratchet.ri.core.internal.DefaultResourcePermitService;
import run.ratchet.ri.core.internal.DoNotRetryPolicy;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.ExecutionTargetRouter;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.JobTimeoutHandler;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.LifecycleCallbackInvoker;
import run.ratchet.ri.core.internal.OutboxDeleter;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerCycleExecutor;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.ri.core.internal.PoolRegistry;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.PreExecutionValidator;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.core.internal.TerminalEventRelay;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.resilience.CircuitBreakerRegistry;
import run.ratchet.ri.security.JobSecurityValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.CircuitBreakerConfigProvider;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.ExecutionTuningProvider;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.JobAuthorizationPolicy;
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
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.EventOutboxStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** Internal execution wiring imported by the engine auto-configuration. */
@Configuration(proxyBeanMethods = false)
class RatchetExecutionConfiguration {
  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(ResultPersistenceStrategy.class)
  DefaultResultPersistenceStrategy defaultResultPersistenceStrategy(
      JobStore store, RatchetOptions options, PayloadSerializer payloadSerializer) {
    return new DefaultResultPersistenceStrategy(options, payloadSerializer, store);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  JobStateManager jobStateManager(JobStore store, NodeIdentityProvider nodeIdentityProvider) {
    return new JobStateManager(store, nodeIdentityProvider);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RecurringJobExecutor recurringJobExecutor(
      JobStore store,
      RecurringRegistrationState registrationState,
      NodeTagAffinityProvider tagAffinityProvider,
      ExecutionObserver observer,
      Clock clock) {
    return new RecurringJobExecutor(
        store,
        store.capability(RecurringJobStore.class).orElse(null),
        registrationState,
        tagAffinityProvider,
        observer,
        clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(JobLoggerFactory.class)
  DefaultJobLoggerFactory defaultJobLoggerFactory(
      InternalEventPublisher eventPublisher, Clock clock) {
    return new DefaultJobLoggerFactory(eventPublisher, clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(ResourcePermitService.class)
  DefaultResourcePermitService defaultResourcePermitService(
      JobStore store,
      JobWakeupService jobWakeupService,
      AfterCommitRegistrar afterCommitRegistrar) {
    return new DefaultResourcePermitService(
        store.capability(ResourcePermitStore.class).orElse(null),
        jobWakeupService,
        afterCommitRegistrar);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(RecurringScheduler.class)
  DefaultRecurringScheduler defaultRecurringScheduler(
      RatchetOptions options,
      JobStore store,
      SingletonLeaseService singletonLeaseService,
      NodeIdentityProvider nodeIdentityProvider,
      RecurringJobExecutor recurringJobExecutor,
      PollerScheduler pollerScheduler,
      Clock clock) {
    return new DefaultRecurringScheduler(
        store.capability(RecurringJobStore.class).orElse(null),
        singletonLeaseService,
        nodeIdentityProvider,
        recurringJobExecutor,
        pollerScheduler,
        clock,
        options.recurring().leaseTtlSeconds());
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  AttemptCompletions jobSuccessFinalizer(
      PostExecutionHandler lifecycle, ExecutionObserver observer, JobStore store) {
    AttemptCompletions finalizer = new AttemptCompletions(lifecycle, observer);
    finalizer.configureBatchStore(store.capability(BatchStore.class).orElse(null));
    return finalizer;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  PollerWakeupListener pollerWakeupListener(
      ClusterCoordinator clusterCoordinator,
      PollerScheduler pollerScheduler,
      MetricsCollector metricsCollector) {
    return new PollerWakeupListener(clusterCoordinator, pollerScheduler, metricsCollector);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  JobPayloadInvoker jobPayloadInvoker(BeanResolver beanResolver, ClassPolicy classPolicy) {
    return new JobPayloadInvoker(beanResolver, classPolicy);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  DeadLetterService deadLetterService(
      DurableTerminalEvents durableEvents,
      JobStore store,
      SingletonLeaseService singletonLeaseService,
      InternalEventPublisher eventPublisher,
      ErrorSanitizer errorSanitizer,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar) {
    DeadLetterService service =
        new DeadLetterService(
            store,
            store,
            singletonLeaseService,
            eventPublisher,
            errorSanitizer,
            clock,
            afterCommitRegistrar,
            durableEvents);
    return service;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(PollerScheduler.class)
  DefaultPollerScheduler defaultPollerScheduler(PollerCycleExecutor pollerCycleExecutor) {
    return new DefaultPollerScheduler(pollerCycleExecutor);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  PostExecutionHandler postExecutionHandler(
      DurableTerminalEvents durableEvents,
      JobStore store,
      BatchService batchService,
      WorkflowScheduler workflowScheduler,
      DeadLetterService deadLetterService,
      PollerScheduler pollerScheduler,
      AfterCommitRegistrar afterCommitRegistrar,
      BatchCompletionTransaction completionTransaction) {
    PostExecutionHandler service =
        new PostExecutionHandler(
            batchService,
            workflowScheduler,
            deadLetterService,
            pollerScheduler,
            store,
            afterCommitRegistrar,
            completionTransaction,
            durableEvents);
    return service;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  WorkflowScheduler workflowScheduler(
      JobStore store,
      RatchetOptions options,
      WorkflowConditionEvaluator conditionEvaluator,
      Clock clock,
      InternalEventPublisher eventPublisher,
      AfterCommitRegistrar afterCommitRegistrar) {
    return new WorkflowScheduler(
        store,
        store,
        store,
        options,
        store.capability(WorkflowConditionStore.class).orElse(null),
        conditionEvaluator,
        clock,
        eventPublisher,
        afterCommitRegistrar);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  JobExecutionCoordinator jobExecutionCoordinator(
      JobSubmissionService jobSubmissionService,
      JobStateManager jobStateManager,
      RetryBufferDrainer retryBufferDrainer,
      JobExecutorService jobExecutorService,
      JobStateFlusher jobStateFlusher) {
    return new JobExecutionCoordinator(
        jobSubmissionService,
        jobStateManager,
        retryBufferDrainer,
        jobExecutorService,
        jobStateFlusher);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  ExecutionTargetRouter executionTargetRouter(
      PoolRegistry poolRegistry,
      ExecutionTuningProvider executionTuningProvider,
      MetricsCollector metricsCollector) {
    return new ExecutionTargetRouter(poolRegistry, executionTuningProvider, metricsCollector);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  PreExecutionValidator preExecutionValidator(
      JobSecurityValidator securityValidator, DoNotRetryPolicy doNotRetryPolicy) {
    return new PreExecutionValidator(securityValidator, doNotRetryPolicy);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  PollerCycleExecutor pollerCycleExecutor(@Lazy Poller poller) {
    return new PollerCycleExecutor(poller);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  RecurringMethodInvoker recurringMethodInvoker(
      BeanResolver beanResolver, ClassPolicy classPolicy) {
    return new RecurringMethodInvoker(beanResolver, classPolicy);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(JobExecutorService.class)
  DefaultJobExecutorService defaultJobExecutorService(
      JobStore store,
      ObjectProvider<PreExecutionArgResolver> argResolver,
      ObjectProvider<RatchetConnectionPoolSizeProvider> connectionPoolSize,
      PoolRegistry poolRegistry,
      JobTimeoutHandler timeoutHandler,
      ExecutorProvider executorProvider,
      ResourcePermitService resourcePermitService,
      PostExecutionHandler postExecutionHandler,
      NodeIdentityProvider nodeIdProvider,
      ExecutionObserver executionObserver,
      PreExecutionValidator preExecutionValidator,
      JobPayloadInvoker payloadInvoker,
      JobTransaction jobTransaction,
      AttemptCompletions successFinalizer,
      RetryPolicy retryPolicy,
      ResilienceStrategy resilienceStrategy,
      ErrorSanitizer errorSanitizer,
      PollerScheduler pollerScheduler,
      JobLoggerFactory jobLoggerFactory,
      ResultPersistenceStrategy resultPersistenceStrategy,
      JobAuthorizationPolicy authorizationPolicy,
      PayloadSerializer payloadSerializer,
      AfterCommitRegistrar afterCommitRegistrar,
      JobStateFlusher jobStateFlusher,
      Clock clock,
      RatchetOptions options) {
    RatchetConnectionPoolSizeProvider poolSize = connectionPoolSize.getIfAvailable();
    return new DefaultJobExecutorService(
        new AttemptRunner(
            argResolver.getIfAvailable(),
            poolSize == null ? null : (ConnectionPoolSize) poolSize::maximumPoolSize,
            poolRegistry,
            timeoutHandler,
            executorProvider,
            store,
            resourcePermitService,
            postExecutionHandler,
            nodeIdProvider,
            executionObserver,
            preExecutionValidator,
            payloadInvoker,
            jobTransaction,
            successFinalizer,
            retryPolicy,
            resilienceStrategy,
            errorSanitizer,
            jobLoggerFactory,
            resultPersistenceStrategy,
            authorizationPolicy,
            payloadSerializer,
            afterCommitRegistrar,
            jobStateFlusher,
            clock,
            options),
        pollerScheduler);
  }

  @Bean
  @ConditionalOnMissingBean
  Poller poller(
      JobStore store,
      JobTransaction jobTransaction,
      JobExecutionCoordinator coordinator,
      NodeIdentityProvider node,
      PoolRegistry pools,
      DrainController drain,
      PollerScheduler scheduler,
      RatchetOptions options,
      MetricsCollector metrics,
      CircuitBreakerRegistry circuitBreaker,
      CircuitBreakerConfigProvider breakerConfig,
      PollingStrategyProvider polling,
      NodeTagAffinityProvider affinity,
      JobTimeoutHandler timeout) {
    return new Poller(
        store,
        jobTransaction,
        store.capability(TransactionalCompletionStore.class).orElse(null),
        coordinator,
        node,
        pools,
        drain,
        scheduler,
        options,
        metrics,
        circuitBreaker,
        breakerConfig.isEnabled(),
        polling,
        affinity,
        options.polling().batchSize(),
        timeout);
  }

  @Bean
  @ConditionalOnMissingBean
  ExecutionObserver executionObserver(
      MetricsCollector metrics,
      TracingCollector tracing,
      InternalEventPublisher publisher,
      JobStore store,
      ExecutorProvider executor) {
    return new ExecutionObserver(
        metrics,
        tracing,
        publisher,
        store.capability(JobAuditStore.class).orElse(null),
        executor,
        null);
  }

  @Bean
  @ConditionalOnMissingBean
  JobWakeupService jobWakeupService(
      ClusterCoordinator cluster,
      ObjectProvider<PollerScheduler> poller,
      MetricsCollector metrics,
      NodeIdentityProvider node,
      AfterCommitRegistrar registrar) {
    return new JobWakeupService(cluster, poller::getObject, metrics, node, registrar);
  }

  @Bean
  @ConditionalOnMissingBean(JobTransaction.class)
  SpringJobTransaction jobTransaction(
      ObjectProvider<RatchetTransactionManagerProvider> selected,
      ObjectProvider<PlatformTransactionManager> managers) {
    RatchetTransactionManagerProvider provider = selected.getIfAvailable();
    return new SpringJobTransaction(
        () -> provider == null ? managers.getObject() : provider.transactionManager());
  }

  @Bean
  @ConditionalOnMissingBean
  BatchCompletionTransaction batchCompletionTransaction() {
    return new BatchCompletionTransaction();
  }

  @Bean
  @ConditionalOnMissingBean
  BatchService batchService(
      SingletonLeaseService leases,
      ObjectProvider<SystemJobCancellation> cancellation,
      DurableTerminalEvents durableEvents,
      JobStore store,
      MetricsCollector metrics,
      InternalEventPublisher events,
      DeadLetterService deadLetter,
      WorkflowScheduler workflow,
      ClassPolicy policy,
      BeanResolver resolver,
      Clock clock,
      AfterCommitRegistrar registrar,
      BatchCompletionTransaction completionTransaction,
      PayloadSerializer payloadSerializer,
      ExecutorProvider executorProvider,
      RatchetOptions foldOptions,
      PollerScheduler poller,
      ErrorSanitizer foldSanitizer) {
    BatchService service =
        new BatchService(
            store.capability(BatchStore.class).orElse(null),
            store,
            store,
            store,
            metrics,
            events,
            deadLetter,
            workflow,
            policy,
            resolver,
            clock,
            registrar,
            completionTransaction,
            payloadSerializer,
            durableEvents);
    service.configureFold(executorProvider, foldOptions, poller, foldSanitizer);
    service.configureSubmissionLeases(leases, id -> cancellation.getObject().cancel(id));
    return service;
  }

  @Bean
  @ConditionalOnMissingBean
  JobTimeoutHandler jobTimeoutHandler(
      JobStore store,
      PostExecutionHandler lifecycle,
      RatchetOptions options,
      Clock clock,
      InternalEventPublisher events,
      MetricsCollector metrics,
      AfterCommitRegistrar registrar,
      SingletonLeaseService leases,
      ErrorSanitizer sanitizer,
      PreExecutionValidator validationFacade,
      RetryPolicy retryPolicy,
      JobPayloadInvoker payloadInvoker,
      PayloadSerializer payloadSerializer,
      ExecutionObserver observabilityFacade) {
    return new JobTimeoutHandler(
        registrar,
        store,
        store,
        store,
        lifecycle,
        options.timeout().softTimeoutPercent(),
        options.timeout().defaultSlaSeconds(),
        clock,
        events,
        store.capability(SignalStore.class).orElse(null),
        metrics,
        options.timeout().signalTimeoutBatchSize(),
        options.timeout().cancellationGraceSeconds(),
        leases,
        sanitizer,
        new LifecycleCallbackInvoker(
            validationFacade,
            payloadInvoker,
            payloadSerializer,
            observabilityFacade,
            clock,
            sanitizer),
        options.timeout().signalTimeoutLeaseTtlSeconds(),
        options.events().durable(),
        retryPolicy,
        validationFacade::shouldNotRetry);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  DurableTerminalEvents durableTerminalEvents(
      OutboxDeleter deleter,
      TerminalEventRelay relay,
      RatchetOptions options,
      JobStore store,
      Clock clock,
      InternalEventPublisher publisher,
      AfterCommitRegistrar registrar,
      SingletonLeaseService leases) {
    DurableTerminalEvents service =
        new DurableTerminalEvents(
            options, store, clock, publisher, registrar, leases, deleter, relay);
    return service;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  OutboxDeleter outboxDeleter(JobStore store) {
    return new OutboxDeleter(store.capability(EventOutboxStore.class).orElse(null));
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  TerminalEventRelay terminalEventRelay(
      JobStore store,
      SingletonLeaseService leases,
      InternalEventPublisher publisher,
      RatchetOptions options,
      Clock clock) {
    return new TerminalEventRelay(store, leases, publisher, options, clock);
  }
}
