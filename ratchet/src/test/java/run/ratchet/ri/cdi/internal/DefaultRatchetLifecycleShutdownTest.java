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
package run.ratchet.ri.cdi.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import java.lang.annotation.Annotation;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import run.ratchet.api.JobPriority;
import run.ratchet.api.NodeIdentity;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptionsFactory;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.internal.BatchRecoveryTimer;
import run.ratchet.ri.core.internal.CancelRequestRelay;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.LogPurgeTimer;
import run.ratchet.ri.core.internal.NodeLiveness;
import run.ratchet.ri.core.internal.OrphanRecoveryTimer;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.JobWakeupHint;
import run.ratchet.spi.SchedulerLifecycleHook;

// Verifies drain is engaged before poller.stop() during shutdown.
class DefaultRatchetLifecycleShutdownTest {

  @Test
  void startupStartsRetryBufferDrainer() {
    LifecycleFixture fixture = new LifecycleFixture(quietOptions());

    fixture.lifecycle.start();

    verify(fixture.jobExecutionCoordinator).initRetryBufferDrainer(any());
    verify(fixture.jobStateFlusher).start(any(ScheduledExecutorService.class), any());
    verifyNoInteractions(
        fixture.deadLetterService, fixture.jobArchivingService, fixture.logPurgeTimer);
  }

  @Test
  void onShutdownEngagesDrainBeforeStoppingPoller() {
    LifecycleFixture fixture = new LifecycleFixture(RatchetOptions.defaults());

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();

    Duration timeout = Duration.ofSeconds(30);
    ArgumentCaptor<Duration> remaining = ArgumentCaptor.forClass(Duration.class);
    InOrder order =
        inOrder(
            fixture.drainController,
            fixture.poller,
            fixture.jobExecutionCoordinator,
            fixture.jobStateFlusher);
    order.verify(fixture.drainController).setDraining(true);
    order.verify(fixture.poller).stop();
    order.verify(fixture.poller).awaitCurrentCycle(timeout);
    order.verify(fixture.jobExecutionCoordinator).shutdown(remaining.capture());
    order.verify(fixture.jobStateFlusher).stop();
    assertRemainingShutdownBudget(timeout, remaining.getValue());

    verify(fixture.recurringScheduler).stop();
    verify(fixture.orphanRecoveryTimer).stop();
    verify(fixture.batchRecoveryTimer).stop();
    verify(fixture.deadLetterService).stop();
    verify(fixture.jobArchivingService).stop();
    verify(fixture.logPurgeTimer).stop();
  }

  @Test
  void onShutdownUsesConfiguredDrainTimeout() {
    Map<String, String> properties = Map.of("ratchet.lifecycle.shutdown-timeout", "PT12.5S");
    RatchetOptions options =
        RatchetOptionsFactory.fromEnvironment(
            (name, environmentVariable) -> Optional.ofNullable(properties.get(name)));
    LifecycleFixture fixture = new LifecycleFixture(options);

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();
    fixture.lifecycle.onShutdown();

    Duration timeout = Duration.ofMillis(12500);
    ArgumentCaptor<Duration> remaining = ArgumentCaptor.forClass(Duration.class);
    verify(fixture.poller).awaitCurrentCycle(timeout);
    verify(fixture.jobExecutionCoordinator).shutdown(remaining.capture());
    assertRemainingShutdownBudget(timeout, remaining.getValue());
  }

  @Test
  void onShutdownPreservesExplicitZeroDrainTimeout() {
    LifecycleFixture fixture =
        new LifecycleFixture(RatchetOptions.builder().shutdownTimeout(Duration.ZERO).build());

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();

    verify(fixture.poller, never()).awaitCurrentCycle(any());
    verify(fixture.jobExecutionCoordinator).shutdown(Duration.ZERO);
  }

  @Test
  void onShutdown_stopFailure_continuesStoppingRemainingServices() {
    LifecycleFixture fixture = new LifecycleFixture(RatchetOptions.defaults());
    doThrow(new IllegalStateException("poller failed")).when(fixture.poller).stop();

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();

    verify(fixture.recurringScheduler).stop();
    verify(fixture.orphanRecoveryTimer).stop();
    verify(fixture.batchRecoveryTimer).stop();
    verify(fixture.deadLetterService).stop();
    verify(fixture.jobArchivingService).stop();
    verify(fixture.logPurgeTimer).stop();
    Duration timeout = Duration.ofSeconds(30);
    ArgumentCaptor<Duration> remaining = ArgumentCaptor.forClass(Duration.class);
    InOrder order =
        inOrder(fixture.poller, fixture.jobExecutionCoordinator, fixture.clusterCoordinator);
    order.verify(fixture.poller).stop();
    order.verify(fixture.poller).awaitCurrentCycle(timeout);
    order.verify(fixture.jobExecutionCoordinator).shutdown(remaining.capture());
    order.verify(fixture.clusterCoordinator).close();
    assertRemainingShutdownBudget(timeout, remaining.getValue());
  }

  @Test
  void onShutdownClosesClusterCoordinatorAfterJobExecutionCoordinator() {
    LifecycleFixture fixture = new LifecycleFixture(RatchetOptions.defaults());

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();

    Duration timeout = Duration.ofSeconds(30);
    ArgumentCaptor<Duration> remaining = ArgumentCaptor.forClass(Duration.class);
    InOrder order =
        inOrder(fixture.poller, fixture.jobExecutionCoordinator, fixture.clusterCoordinator);
    order.verify(fixture.poller).awaitCurrentCycle(timeout);
    order.verify(fixture.jobExecutionCoordinator).shutdown(remaining.capture());
    order.verify(fixture.clusterCoordinator).close();
    assertRemainingShutdownBudget(timeout, remaining.getValue());
  }

  @Test
  void onShutdown_hookImplementingCoordinator_closesExactlyOnceViaAfterStop() {
    HookCoordinator coordinator = new HookCoordinator();
    Instance<SchedulerLifecycleHook> hookInstance = new StubHookInstance(List.of(coordinator));
    DefaultRatchetLifecycle lifecycle =
        new DefaultRatchetLifecycle(
            mock(Poller.class),
            mock(RecurringScheduler.class),
            mock(OrphanRecoveryTimer.class),
            mock(BatchRecoveryTimer.class),
            mock(CancelRequestRelay.class),
            mock(JobStateFlusher.class),
            mock(DeadLetterService.class),
            mock(JobArchivingService.class),
            mock(LogPurgeTimer.class),
            mock(PollerWakeupListener.class),
            executorProviderWithScheduler(),
            () -> "test-node",
            mock(NodeLiveness.class),
            mock(DrainController.class),
            quietOptions(),
            mock(JobExecutionCoordinator.class),
            coordinator,
            hookInstance);

    lifecycle.start();
    lifecycle.onShutdown();

    assertEquals(
        1,
        coordinator.closes.get(),
        "coordinator implementing SchedulerLifecycleHook must be closed exactly once via afterStop"
            + " — the direct fallback in DefaultRatchetLifecycle must skip it");
  }

  @Test
  void onShutdown_nonCdiHookImplementingCoordinator_closesViaDirectFallback() {
    HookCoordinator coordinator = new HookCoordinator();
    DefaultRatchetLifecycle lifecycle =
        new DefaultRatchetLifecycle(
            mock(Poller.class),
            mock(RecurringScheduler.class),
            mock(OrphanRecoveryTimer.class),
            mock(BatchRecoveryTimer.class),
            mock(CancelRequestRelay.class),
            mock(JobStateFlusher.class),
            mock(DeadLetterService.class),
            mock(JobArchivingService.class),
            mock(LogPurgeTimer.class),
            mock(PollerWakeupListener.class),
            executorProviderWithScheduler(),
            () -> "test-node",
            mock(NodeLiveness.class),
            mock(DrainController.class),
            quietOptions(),
            mock(JobExecutionCoordinator.class),
            coordinator);

    lifecycle.start();
    lifecycle.onShutdown();

    assertEquals(
        1,
        coordinator.closes.get(),
        "non-CDI lifecycle must close a hook-capable coordinator via the direct fallback");
  }

  @Test
  void onShutdown_nonHookCoordinator_stillClosedViaDirectFallback() {
    // Backwards-compat: a coordinator that does NOT implement SchedulerLifecycleHook is closed
    // via the direct stopService call.
    LifecycleFixture fixture = new LifecycleFixture(RatchetOptions.defaults());

    fixture.lifecycle.start();
    fixture.lifecycle.onShutdown();

    verify(fixture.clusterCoordinator, Mockito.times(1)).close();
  }

  private static void assertRemainingShutdownBudget(Duration configured, Duration remaining) {
    assertFalse(remaining.isNegative());
    assertTrue(remaining.compareTo(configured) <= 0);
  }

  /** Minimal {@link Instance} stub that just iterates the supplied list. */
  private static final class StubHookInstance implements Instance<SchedulerLifecycleHook> {
    private final List<SchedulerLifecycleHook> hooks;

    StubHookInstance(List<SchedulerLifecycleHook> hooks) {
      this.hooks = hooks;
    }

    @Override
    public Iterator<SchedulerLifecycleHook> iterator() {
      return hooks.iterator();
    }

    @Override
    public Stream<SchedulerLifecycleHook> stream() {
      return hooks.stream();
    }

    @Override
    public SchedulerLifecycleHook get() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Instance<SchedulerLifecycleHook> select(Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <U extends SchedulerLifecycleHook> Instance<U> select(
        Class<U> subtype, Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <U extends SchedulerLifecycleHook> Instance<U> select(
        TypeLiteral<U> subtype, Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isUnsatisfied() {
      return hooks.isEmpty();
    }

    @Override
    public boolean isAmbiguous() {
      return hooks.size() > 1;
    }

    @Override
    public void destroy(SchedulerLifecycleHook instance) {}

    @Override
    public Handle<SchedulerLifecycleHook> getHandle() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Iterable<? extends Handle<SchedulerLifecycleHook>> handles() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Stream<? extends Handle<SchedulerLifecycleHook>> handlesStream() {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * Concrete coordinator that also implements SchedulerLifecycleHook so the test can assert close()
   * is invoked through afterStop, not directly.
   */
  private static final class HookCoordinator implements ClusterCoordinator, SchedulerLifecycleHook {
    final AtomicInteger closes = new AtomicInteger();

    @Override
    public void notifyNewWork(JobPriority priority, NodeIdentity source, String executionTarget) {}

    @Override
    public void registerWakeupListener(Consumer<JobWakeupHint> listener) {}

    @Override
    public void close() {
      closes.incrementAndGet();
    }

    @Override
    public void afterStop() {
      close();
    }
  }

  private static RatchetOptions quietOptions() {
    return RatchetOptions.builder()
        .node(node -> node.orphanScanIntervalSeconds(1L))
        .maintenance(
            maintenance ->
                maintenance.dlqPurgeEnabled(false).jobArchiveEnabled(false).logPurgeEnabled(false))
        .build();
  }

  private static ExecutorProvider executorProviderWithScheduler() {
    ExecutorProvider executorProvider = mock(ExecutorProvider.class);
    when(executorProvider.getScheduledExecutor()).thenReturn(mock(ScheduledExecutorService.class));
    return executorProvider;
  }

  private static final class LifecycleFixture {
    final Poller poller = mock(Poller.class);
    final RecurringScheduler recurringScheduler = mock(RecurringScheduler.class);
    final OrphanRecoveryTimer orphanRecoveryTimer = mock(OrphanRecoveryTimer.class);
    final BatchRecoveryTimer batchRecoveryTimer = mock(BatchRecoveryTimer.class);
    final JobStateFlusher jobStateFlusher = mock(JobStateFlusher.class);
    final DeadLetterService deadLetterService = mock(DeadLetterService.class);
    final JobArchivingService jobArchivingService = mock(JobArchivingService.class);
    final LogPurgeTimer logPurgeTimer = mock(LogPurgeTimer.class);
    final DrainController drainController = mock(DrainController.class);
    final JobExecutionCoordinator jobExecutionCoordinator = mock(JobExecutionCoordinator.class);
    final ClusterCoordinator clusterCoordinator = mock(ClusterCoordinator.class);
    final DefaultRatchetLifecycle lifecycle;

    LifecycleFixture(RatchetOptions options) {
      when(poller.awaitCurrentCycle(any())).thenReturn(true);
      lifecycle =
          new DefaultRatchetLifecycle(
              poller,
              recurringScheduler,
              orphanRecoveryTimer,
              batchRecoveryTimer,
              mock(CancelRequestRelay.class),
              jobStateFlusher,
              deadLetterService,
              jobArchivingService,
              logPurgeTimer,
              mock(PollerWakeupListener.class),
              executorProviderWithScheduler(),
              () -> "test-node",
              mock(NodeLiveness.class),
              drainController,
              options,
              jobExecutionCoordinator,
              clusterCoordinator);
    }
  }
}
