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
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.JobPriority;
import run.ratchet.api.NodeIdentity;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.spi.AfterCommitRegistrar.Result;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.entity.JobExecutionType;

@ExtendWith(MockitoExtension.class)
class JobWakeupServiceTest {

  private static final String NODE_ID = "node-test";
  private static final NodeIdentity NODE_IDENTITY = new NodeIdentity(NODE_ID);

  @Mock private ClusterCoordinator clusterCoordinator;
  @Mock private Instance<PollerScheduler> pollerSchedulerInstance;
  @Mock private PollerScheduler pollerScheduler;
  @Mock private TransactionSynchronizationRegistry txRegistry;
  @Mock private MetricsCollector metricsCollector;
  @Mock private NodeIdentityProvider nodeIdentityProvider;

  private JobWakeupService wakeupService;

  @BeforeEach
  void setUp() {
    wakeupService =
        new JobWakeupService(
            clusterCoordinator,
            pollerSchedulerInstance,
            metricsCollector,
            nodeIdentityProvider,
            new JakartaAfterCommitRegistrar());
  }

  @Test
  void registryLookupFallsBackToCdiWhenJndiIsUnavailable() {
    Assertions.assertSame(
        txRegistry, JakartaAfterCommitRegistrar.lookupTxRegistry(() -> txRegistry));
  }

  @Test
  void registryLookupWithoutEitherRuntimeRemainsAvailableToStandaloneCallers() {
    Assertions.assertNull(
        JakartaAfterCommitRegistrar.lookupTxRegistry(
            () -> {
              throw new IllegalStateException("no CDI provider");
            }));
  }

  @Test
  void notify_wakesLocalPollerAndClusterImmediatelyWithoutTransaction() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    wakeupService.notify(JobPriority.NORMAL, true, null);

    verify(metricsCollector).localWakeup("job_submit");
    verify(pollerScheduler).wakeup();
    verify(clusterCoordinator).notifyNewWork(JobPriority.NORMAL, NODE_IDENTITY, null);
  }

  @Test
  void followerSubmissionsNotifyTheClusterWithoutWarningOrRunningLocalCycles() {
    var cycles = mock(PollerCycleExecutor.class);
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(new DefaultPollerScheduler(cycles));
    var logger = Logger.getLogger(JobWakeupService.class.getPackageName());
    var handler = mock(Handler.class);
    logger.addHandler(handler);
    try {
      wakeupService.notify(JobPriority.NORMAL, true, null);
      wakeupService.notify(JobPriority.NORMAL, true, null);
      verify(clusterCoordinator, times(2)).notifyNewWork(JobPriority.NORMAL, NODE_IDENTITY, null);
      verify(metricsCollector, times(2)).localWakeup("job_submit");
      verifyNoInteractions(cycles);
      verify(handler, never())
          .publish(argThat(record -> record.getLevel().intValue() >= Level.WARNING.intValue()));
    } finally {
      logger.removeHandler(handler);
    }
  }

  @Test
  void configuredUnicodeNodePublishesClusterWakeups() {
    String configured = "worker@host-ā中😀";
    var provider = new DefaultNodeIdentityProvider(null, configured);
    var service =
        new JobWakeupService(
            clusterCoordinator,
            pollerSchedulerInstance,
            metricsCollector,
            provider,
            new JakartaAfterCommitRegistrar());

    service.notify(JobPriority.HIGH, true, null);

    assertEquals(configured, provider.getNodeId());
    verify(clusterCoordinator)
        .notifyNewWork(JobPriority.HIGH, NodeIdentity.fromProviderId(configured), null);
  }

  @Test
  void notify_registersAfterCommitWhenTransactionActive() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(ArgumentMatchers.any());
    wakeupService =
        new JobWakeupService(
            clusterCoordinator,
            pollerSchedulerInstance,
            metricsCollector,
            nodeIdentityProvider,
            new JakartaAfterCommitRegistrar(txRegistry));

    wakeupService.notify(JobPriority.CRITICAL, true, null);

    verify(pollerScheduler, never()).wakeup();
    verify(clusterCoordinator, never()).notifyNewWork(eq(JobPriority.CRITICAL), any(), any());

    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);

    verify(metricsCollector).localWakeup("job_submit");
    verify(pollerScheduler).wakeup();
    verify(clusterCoordinator).notifyNewWork(JobPriority.CRITICAL, NODE_IDENTITY, null);
  }

  @Test
  void notify_suppressesWakeupWhenTransactionRollsBack() {
    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(ArgumentMatchers.any());
    wakeupService =
        new JobWakeupService(
            clusterCoordinator,
            pollerSchedulerInstance,
            metricsCollector,
            nodeIdentityProvider,
            new JakartaAfterCommitRegistrar(txRegistry));

    wakeupService.notify(JobPriority.CRITICAL, true, null);
    synchronization.get().afterCompletion(Status.STATUS_ROLLEDBACK);

    verifyNoInteractions(
        clusterCoordinator,
        pollerSchedulerInstance,
        pollerScheduler,
        metricsCollector,
        nodeIdentityProvider);
  }

  @Test
  void notify_doesNothingWhenImmediateFlagIsFalse() {
    wakeupService.notify(JobPriority.NORMAL, false, null);

    verify(pollerScheduler, never()).wakeup();
    verify(clusterCoordinator, never()).notifyNewWork(eq(JobPriority.NORMAL), any(), any());
  }

  @Test
  void notify_suppressesWakeupWhenAfterCommitRegistrationFails() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doThrow(new IllegalStateException("boom"))
        .when(txRegistry)
        .registerInterposedSynchronization(ArgumentMatchers.any());
    wakeupService =
        new JobWakeupService(
            clusterCoordinator,
            pollerSchedulerInstance,
            metricsCollector,
            nodeIdentityProvider,
            new JakartaAfterCommitRegistrar(txRegistry));

    wakeupService.notify(JobPriority.HIGH, true, null);

    verifyNoInteractions(
        clusterCoordinator,
        pollerSchedulerInstance,
        pollerScheduler,
        metricsCollector,
        nodeIdentityProvider);
  }

  @Test
  void registerAfterCommit_reportsNoActiveTransactionWithoutRegistry() {
    AtomicInteger actions = new AtomicInteger();

    Result result = registerAfterCommit(null, actions::incrementAndGet);

    assertEquals(Result.NO_ACTIVE_TRANSACTION, result);
    assertEquals(0, actions.get());
  }

  @Test
  void registerAfterCommit_reportsRegisteredAndRunsOnlyAfterCommit() {
    AtomicInteger actions = new AtomicInteger();
    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(ArgumentMatchers.any());

    Result result = registerAfterCommit(txRegistry, actions::incrementAndGet);

    assertEquals(Result.REGISTERED, result);
    assertEquals(0, actions.get());

    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);

    assertEquals(1, actions.get());
  }

  @Test
  void transactionQueuePreservesOrderAndContinuesAfterActionFailure() {
    AtomicReference<Object> resource = new AtomicReference<>();
    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    when(txRegistry.getResource(any())).thenAnswer(invocation -> resource.get());
    doAnswer(
            invocation -> {
              resource.set(invocation.getArgument(1));
              return null;
            })
        .when(txRegistry)
        .putResource(any(), any());
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(any());
    List<String> order = new ArrayList<>();
    registerAfterCommit(txRegistry, () -> order.add("terminal"));
    registerAfterCommit(
        txRegistry,
        () -> {
          throw new IllegalStateException("observer");
        });
    registerAfterCommit(txRegistry, () -> order.add("dependent"));
    verify(txRegistry).registerInterposedSynchronization(any());
    assertEquals(List.of(), order);
    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);
    assertEquals(List.of("terminal", "dependent"), order);
    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);
    assertEquals(2, order.size(), "queue must be cleared after delivery");
  }

  @Test
  void resourceStorageFailureCannotPublishAnUnregisteredAction() {
    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(any());
    doThrow(new IllegalStateException("resource unavailable"))
        .when(txRegistry)
        .putResource(any(), any());
    AtomicInteger actions = new AtomicInteger();
    assertEquals(
        Result.REGISTRATION_FAILED, registerAfterCommit(txRegistry, actions::incrementAndGet));
    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);
    assertEquals(0, actions.get());
  }

  @Test
  void transactionQueueDiscardsAllActionsOnRollback() {
    AtomicReference<Synchronization> synchronization = new AtomicReference<>();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doAnswer(
            invocation -> {
              synchronization.set(invocation.getArgument(0));
              return null;
            })
        .when(txRegistry)
        .registerInterposedSynchronization(any());
    AtomicInteger actions = new AtomicInteger();
    registerAfterCommit(txRegistry, actions::incrementAndGet);
    synchronization.get().afterCompletion(Status.STATUS_ROLLEDBACK);
    synchronization.get().afterCompletion(Status.STATUS_COMMITTED);
    assertEquals(0, actions.get());
  }

  @Test
  void registerAfterCommit_reportsFailureWhenActiveRegistrationThrows() {
    AtomicInteger actions = new AtomicInteger();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    doThrow(new IllegalStateException("boom"))
        .when(txRegistry)
        .registerInterposedSynchronization(ArgumentMatchers.any());

    Result result = registerAfterCommit(txRegistry, actions::incrementAndGet);

    assertEquals(Result.REGISTRATION_FAILED, result);
    assertEquals(0, actions.get());
  }

  @Test
  void registerAfterCommit_suppressesFallbackWhenTransactionIsMarkedRollback() {
    AtomicInteger actions = new AtomicInteger();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_MARKED_ROLLBACK);

    Result result = registerAfterCommit(txRegistry, actions::incrementAndGet);

    assertEquals(Result.ROLLBACK_ONLY, result);
    assertEquals(0, actions.get());
    verify(txRegistry, never()).registerInterposedSynchronization(any());
  }

  @Test
  void registerAfterCommit_reportsRolledBackTransaction() {
    AtomicInteger actions = new AtomicInteger();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ROLLEDBACK);

    assertEquals(Result.ROLLBACK_ONLY, registerAfterCommit(txRegistry, actions::incrementAndGet));
    assertEquals(0, actions.get());
    verify(txRegistry, never()).registerInterposedSynchronization(any());
  }

  @Test
  void registerAfterCommit_reportsRollingBackTransaction() {
    AtomicInteger actions = new AtomicInteger();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ROLLING_BACK);

    assertEquals(Result.ROLLBACK_ONLY, registerAfterCommit(txRegistry, actions::incrementAndGet));
    assertEquals(0, actions.get());
    verify(txRegistry, never()).registerInterposedSynchronization(any());
  }

  @Test
  void registerAfterCommit_reportsCommittingTransaction() {
    AtomicInteger actions = new AtomicInteger();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_COMMITTING);

    assertEquals(
        Result.REGISTRATION_FAILED, registerAfterCommit(txRegistry, actions::incrementAndGet));
    assertEquals(0, actions.get());
    verify(txRegistry, never()).registerInterposedSynchronization(any());
  }

  private static Result registerAfterCommit(
      TransactionSynchronizationRegistry registry, Runnable action) {
    return new JakartaAfterCommitRegistrar(registry).registerAfterCommit(action);
  }

  @Test
  void notifyIfNeeded_publishesCriticalPriorityEvenWhenDelayedBatchChild() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_CHILD, JobPriority.CRITICAL, Duration.ofMinutes(5), null);

    verify(metricsCollector).localWakeup("job_submit");
    verify(pollerScheduler).wakeup();
    verify(clusterCoordinator).notifyNewWork(JobPriority.CRITICAL, NODE_IDENTITY, null);
  }

  @Test
  void notifyIfNeeded_publishesSingleJobsWithZeroOrNullDelay() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    wakeupService.notifyIfNeeded(JobExecutionType.SINGLE, JobPriority.NORMAL, Duration.ZERO, null);
    wakeupService.notifyIfNeeded(JobExecutionType.SINGLE, JobPriority.LOW, null, null);

    verify(metricsCollector, times(2)).localWakeup("job_submit");
    verify(pollerScheduler, times(2)).wakeup();
    verify(clusterCoordinator).notifyNewWork(JobPriority.NORMAL, NODE_IDENTITY, null);
    verify(clusterCoordinator).notifyNewWork(JobPriority.LOW, NODE_IDENTITY, null);
  }

  @Test
  void notifyIfNeeded_publishesBatchParentRegardlessOfDelay() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_PARENT, JobPriority.LOWEST, Duration.ofHours(1), null);

    verify(metricsCollector).localWakeup("job_submit");
    verify(pollerScheduler).wakeup();
    verify(clusterCoordinator).notifyNewWork(JobPriority.LOWEST, NODE_IDENTITY, null);
  }

  @Test
  void notifyIfNeeded_skipsDelayedSingleAndBatchChildWhenNotCritical() {
    wakeupService.notifyIfNeeded(
        JobExecutionType.SINGLE, JobPriority.NORMAL, Duration.ofMillis(1), null);
    wakeupService.notifyIfNeeded(
        JobExecutionType.BATCH_CHILD, JobPriority.HIGH, Duration.ZERO, null);

    verifyNoInteractions(
        clusterCoordinator, pollerSchedulerInstance, pollerScheduler, metricsCollector);
  }

  @Test
  void nodeIdentity_isResolvedOnceAcrossManyPublishes() {
    when(nodeIdentityProvider.getNodeId()).thenReturn(NODE_ID);
    when(pollerSchedulerInstance.isResolvable()).thenReturn(true);
    when(pollerSchedulerInstance.get()).thenReturn(pollerScheduler);

    for (int i = 0; i < 5; i++) {
      wakeupService.notify(JobPriority.NORMAL, true, null);
    }

    // NodeIdentityProvider is stable per JVM lifetime by SPI contract; the cache must collapse
    // the 5 provider lookups + 5 NodeIdentity validations into one.
    verify(nodeIdentityProvider, times(1)).getNodeId();
    verify(clusterCoordinator, times(5)).notifyNewWork(JobPriority.NORMAL, NODE_IDENTITY, null);
  }
}
