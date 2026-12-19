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
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import run.ratchet.api.ClusterQueryService;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.BatchCompletionTransaction;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DefaultClusterQueryService;
import run.ratchet.ri.core.DefaultInvocationSubmissionService;
import run.ratchet.ri.core.DefaultJobCreationService;
import run.ratchet.ri.core.DefaultJobQueryService;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.JobTypeRateLimiter;
import run.ratchet.ri.core.PartitionService;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.RetryBufferManager;
import run.ratchet.ri.core.SubmissionFailureHandler;
import run.ratchet.ri.core.SubmissionGateChecker;
import run.ratchet.ri.core.SystemJobCancellation;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.core.internal.ExecutionTargetRouter;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.PoolRegistry;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.JobInvocationResolver;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.PreExecutionArgResolver;
import run.ratchet.spi.TracingCollector;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** Internal submission wiring imported by the engine auto-configuration. */
@Configuration(proxyBeanMethods = false)
class RatchetSubmissionConfiguration {

  @Bean
  @ConditionalOnMissingBean
  PartitionService partitionService(
      JobStore store,
      ErrorSanitizer sanitizer,
      PayloadSerializer serializer,
      Clock clock,
      RatchetOptions options,
      BatchCompletionTransaction transactions,
      JobAuthorizationPolicy policy,
      CallerPrincipalProvider principal,
      ObjectProvider<SystemJobCancellation> cancellation,
      ObjectProvider<BatchService> batchService) {
    PartitionService service =
        new PartitionService(
            store.capability(PartitionStore.class).orElse(null),
            store,
            store.capability(JobStateStore.class).orElse(null),
            store.capability(BatchStore.class).orElse(null),
            sanitizer,
            serializer,
            clock,
            options,
            transactions,
            policy,
            principal);
    service.configureBatchCancellation(parent -> batchService.getObject().cancelBatch(parent));
    service.configureCancellation(id -> cancellation.getObject().cancel(id));
    return service;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  WorkflowConditionEvaluator workflowConditionEvaluator(
      JobStore store,
      BeanResolver beanResolver,
      ClassPolicy classPolicy,
      PayloadSerializer payloadSerializer) {
    return new WorkflowConditionEvaluator(
        store.capability(BatchStore.class).orElse(null),
        beanResolver,
        classPolicy,
        payloadSerializer);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(JobQueryService.class)
  DefaultJobQueryService defaultJobQueryService(
      JobStore store,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider,
      Clock clock,
      RatchetOptions options,
      PayloadSerializer payloadSerializer,
      PartitionService partitions) {
    DefaultJobQueryService service =
        new DefaultJobQueryService(
            store.capability(JobQueryStore.class).orElse(null),
            store,
            store.capability(JobAnalyticsStore.class).orElse(null),
            store.capability(JobAuditStore.class).orElse(null),
            store.capability(RecurringJobStore.class).orElse(null),
            authPolicy,
            principalProvider,
            clock,
            options,
            store.capability(JobPropertyStore.class).orElse(null),
            store.capability(JobStateStore.class).orElse(null),
            payloadSerializer);
    service.configurePartitions(partitions);
    return service;
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  JobSubmissionService jobSubmissionService(
      SubmissionGateChecker gateChecker,
      JobExecutorService executorService,
      SubmissionFailureHandler failureHandler) {
    return new JobSubmissionService(gateChecker, executorService, failureHandler);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  SubmissionFailureHandler submissionFailureHandler(
      JobStateManager jobStateManager,
      RetryBufferManager retryBufferManager,
      PoolRegistry poolRegistry,
      PollerScheduler pollerScheduler,
      MetricsCollector metricsCollector) {
    return new SubmissionFailureHandler(
        jobStateManager, retryBufferManager, poolRegistry, pollerScheduler, metricsCollector);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(InvocationSubmissionService.class)
  DefaultInvocationSubmissionService defaultInvocationSubmissionService(
      DefaultJobCreationService jobCreationService, JobInvocationResolver jobInvocationResolver) {
    return new DefaultInvocationSubmissionService(jobCreationService, jobInvocationResolver);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean(ClusterQueryService.class)
  DefaultClusterQueryService defaultClusterQueryService(
      JobStore store,
      NodeIdentityProvider nodeIdentityProvider,
      RatchetOptions options,
      Clock clock) {
    return new DefaultClusterQueryService(store, nodeIdentityProvider, options, clock);
  }

  @Bean(destroyMethod = "")
  @ConditionalOnMissingBean
  SubmissionGateChecker submissionGateChecker(
      DrainController drainController,
      JobTypeRateLimiter rateLimiter,
      PoolRegistry poolRegistry,
      ExecutionTargetRouter router) {
    return new SubmissionGateChecker(drainController, rateLimiter, poolRegistry, router);
  }

  @Bean
  @ConditionalOnMissingBean
  DefaultJobCreationService defaultJobCreationService(
      ListableBeanFactory beanFactory,
      ObjectProvider<SystemJobCancellation> cancellation,
      WorkflowScheduler workflows,
      BatchService batchService,
      JobStore store,
      JobWakeupService wakeup,
      RecurringScheduler recurring,
      JobInvocationResolver invocations,
      JobPayloadInputValidator validation,
      CallerPrincipalProvider principal,
      TracingCollector tracing,
      JobAuthorizationPolicy authorization,
      ClassPolicy policy,
      InternalEventPublisher events,
      MetricsCollector metrics,
      Clock clock,
      RatchetOptions options,
      AfterCommitRegistrar registrar,
      ErrorSanitizer errorSanitizer,
      BatchCompletionTransaction conflictResolutionTransaction,
      PartitionService partitions) {
    DefaultJobCreationService service =
        new DefaultJobCreationService(
            batchService,
            store,
            store,
            store.capability(BatchStore.class).orElse(null),
            store,
            store.capability(WorkflowConditionStore.class).orElse(null),
            store.capability(RecurringJobStore.class).orElse(null),
            wakeup,
            recurring,
            invocations,
            validation,
            principal,
            tracing,
            authorization,
            policy,
            events,
            metrics,
            clock,
            store.capability(SignalStore.class).isPresent(),
            store.capability(ResourcePermitStore.class).orElse(null),
            options.callerPrincipalResolver(),
            registrar,
            errorSanitizer,
            conflictResolutionTransaction);
    service.configureCancellation(workflows, id -> cancellation.getObject().cancel(id));
    // Look only at the names. Creating the resolver could start a cycle when a bean submits a job
    // while the context starts.
    service.configureArgumentResolver(
        () ->
            BeanFactoryUtils.beanNamesForTypeIncludingAncestors(
                        beanFactory, PreExecutionArgResolver.class, true, false)
                    .length
                > 0);
    service.configurePartitions(partitions);
    return service;
  }

  @Bean
  SystemJobCancellation systemJobCancellation(
      JobStore store,
      InternalEventPublisher events,
      JobWakeupService wakeup,
      MetricsCollector metrics,
      Clock clock,
      AfterCommitRegistrar registrar,
      BatchService batchService,
      WorkflowScheduler workflowScheduler,
      RatchetOptions options) {
    return new SystemJobCancellation(
        events,
        store,
        store,
        batchService,
        store.capability(RecurringJobStore.class).orElse(null),
        wakeup,
        metrics,
        clock,
        registrar,
        store,
        workflowScheduler,
        options);
  }

  @Bean
  @ConditionalOnMissingBean(JobSchedulerService.class)
  DefaultJobSchedulerService defaultJobSchedulerService(
      JobStore store,
      InternalEventPublisher events,
      JobWakeupService wakeup,
      RecurringScheduler recurring,
      JobInvocationResolver invocations,
      DefaultJobCreationService creation,
      CallerPrincipalProvider principal,
      JobAuthorizationPolicy authorization,
      PayloadSerializer serializer,
      MetricsCollector metrics,
      Clock clock,
      RatchetOptions options,
      AfterCommitRegistrar registrar,
      BatchService batchService,
      PartitionService partitions,
      ResourcePermitService resourcePermitService,
      WorkflowScheduler workflowScheduler) {
    DefaultJobSchedulerService service =
        new DefaultJobSchedulerService(
            events,
            store,
            store,
            store,
            store,
            store,
            store.capability(BatchStore.class).orElse(null),
            store.capability(ArchiveStore.class).orElse(null),
            store,
            store.capability(WorkflowConditionStore.class).orElse(null),
            store.capability(RecurringJobStore.class).orElse(null),
            wakeup,
            recurring,
            invocations,
            creation,
            principal,
            authorization,
            store.capability(SignalStore.class).orElse(null),
            serializer,
            metrics,
            clock,
            options,
            registrar,
            batchService,
            resourcePermitService,
            workflowScheduler);
    service.configurePartitions(partitions);
    return service;
  }
}
