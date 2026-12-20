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
package run.ratchet.ri.cdi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.objectweb.asm.Type;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobOptions;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;

// Verifies startup-lease-gated cleanup and convergence window in RecurringJobProcessor.
class RecurringJobProcessorLeaderGateTest {

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
  private static final RatchetOptions CLEANUP_ON =
      RatchetOptions.builder()
          .recurring(recurring -> recurring.deleteUndeclaredOnStartup(true))
          .build();

  @Test
  void cleanup_skippedWhenStartupLeaseNotAcquired() throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    var invocationSubmissionService = mock(InvocationSubmissionService.class);
    var jobBatchStatusStore = mock(JobBatchStatusStore.class);
    var recurringJobBuilder = mockRecurringJobBuilder();
    var beanManager = mock(BeanManager.class);
    Set<Bean<?>> beans = Set.of(beanFor(LeaderGateBean.class));
    when(beanManager.getBeans(any(), any())).thenReturn(beans);
    when(invocationSubmissionService.scheduleRecurringInvocation(
            eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any()))
        .thenReturn(recurringJobBuilder);
    var coordinator = mock(StartupCoordinator.class);
    when(coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5)))
        .thenReturn(false);
    var registrationState = new RecurringRegistrationState();

    var processor =
        new RecurringJobProcessor(
            invocationSubmissionService,
            jobBatchStatusStore,
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            coordinator,
            registrationState,
            CLEANUP_ON);

    processor.registerRecurringJobs();

    ArgumentCaptor<JobInvocation> invocationCaptor = ArgumentCaptor.forClass(JobInvocation.class);
    verify(invocationSubmissionService)
        .scheduleRecurringInvocation(
            eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), invocationCaptor.capture());
    assertEquals(
        new JobInvocation(
            RecurringMethodInvoker.invocationMethod().getDeclaringClass().getName(),
            RecurringMethodInvoker.invocationMethod().getName(),
            Type.getMethodDescriptor(RecurringMethodInvoker.invocationMethod()),
            false,
            List.of(LeaderGateBean.class.getName(), "run", false),
            null),
        invocationCaptor.getValue());
    verify(recurringJobBuilder).withBusinessKey("leader-gate-job");
    verify(recurringJobBuilder).submit();
    assertEquals(Set.of("leader-gate-job"), registrationState.firableKeys());
    verify(maintenance, never()).cancelOrphanedRecurringAnnotationJobs(anySet(), any());
    verify(coordinator, never()).release("recurring-annotation-orphan-cleanup");
  }

  /** Nodes with other code use the same store, so a starting node must not delete by default. */
  @Test
  void cleanup_isOffByDefault() {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    var beanManager = mock(BeanManager.class);
    when(beanManager.getBeans(any(), any())).thenReturn(Collections.emptySet());
    var coordinator = mock(StartupCoordinator.class);

    var processor =
        new RecurringJobProcessor(
            mock(InvocationSubmissionService.class),
            mock(JobBatchStatusStore.class),
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            coordinator,
            new RecurringRegistrationState());

    assertTrue(processor.registerRecurringJobs());

    verifyNoInteractions(maintenance, coordinator);
  }

  @Test
  void registerRecurringJobs_usesDiscoveredRecurringBeanClassesWhenAvailable() throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    var invocationSubmissionService = mock(InvocationSubmissionService.class);
    var jobBatchStatusStore = mock(JobBatchStatusStore.class);
    var recurringJobBuilder = mockRecurringJobBuilder();
    var beanManager = mock(BeanManager.class);
    Set<Bean<?>> beans = Set.of(beanFor(LeaderGateBean.class));
    when(beanManager.getBeans(eq(LeaderGateBean.class), any())).thenReturn(beans);
    when(invocationSubmissionService.scheduleRecurringInvocation(
            eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any()))
        .thenReturn(recurringJobBuilder);

    var processor =
        new RecurringJobProcessor(
            invocationSubmissionService,
            jobBatchStatusStore,
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            null,
            new RecurringRegistrationState(),
            RatchetOptions.defaults(),
            Set.of(LeaderGateBean.class));

    processor.registerRecurringJobs();

    verify(beanManager, atLeastOnce()).getBeans(eq(LeaderGateBean.class), any());
    verify(beanManager, never()).getBeans(eq(Object.class), any());
    verify(invocationSubmissionService)
        .scheduleRecurringInvocation(eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any());
  }

  @Test
  void cleanup_runsWhenStartupLeaseAcquired_andAppliesConvergenceWindow() throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    when(maintenance.cancelOrphanedRecurringAnnotationJobs(anySet(), any())).thenReturn(0);
    var beanManager = mock(BeanManager.class);
    when(beanManager.getBeans(any(), any())).thenReturn(Collections.emptySet());
    var coordinator = mock(StartupCoordinator.class);
    when(coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5)))
        .thenReturn(true);

    var processor =
        new RecurringJobProcessor(
            mock(InvocationSubmissionService.class),
            mock(JobBatchStatusStore.class),
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            coordinator,
            new RecurringRegistrationState(),
            RatchetOptions.builder()
                .recurring(
                    recurring ->
                        recurring.deleteUndeclaredOnStartup(true).convergenceWindowSeconds(120))
                .build(),
            Set.of(),
            FIXED_CLOCK);

    processor.registerRecurringJobs();

    ArgumentCaptor<Instant> cutoffCaptor = ArgumentCaptor.forClass(Instant.class);
    verify(maintenance).cancelOrphanedRecurringAnnotationJobs(anySet(), cutoffCaptor.capture());
    verify(coordinator).release("recurring-annotation-orphan-cleanup");

    Instant cutoff = cutoffCaptor.getValue();
    assertEquals(FIXED_NOW.minusSeconds(120), cutoff);
  }

  @Test
  void cleanup_runsWhenStartupCoordinatorMissing() throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    when(maintenance.cancelOrphanedRecurringAnnotationJobs(anySet(), any())).thenReturn(0);
    var beanManager = mock(BeanManager.class);
    when(beanManager.getBeans(any(), any())).thenReturn(Collections.emptySet());

    var processor =
        new RecurringJobProcessor(
            mock(InvocationSubmissionService.class),
            mock(JobBatchStatusStore.class),
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            null,
            new RecurringRegistrationState(),
            CLEANUP_ON);

    processor.registerRecurringJobs();

    verify(maintenance).cancelOrphanedRecurringAnnotationJobs(anySet(), any());
  }

  @Test
  void cleanup_releasesLease_evenIfMaintenanceThrows() {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    when(maintenance.cancelOrphanedRecurringAnnotationJobs(anySet(), any()))
        .thenThrow(new IllegalStateException("store unavailable"));
    var beanManager = mock(BeanManager.class);
    when(beanManager.getBeans(any(), any())).thenReturn(Collections.emptySet());
    var coordinator = mock(StartupCoordinator.class);
    when(coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5)))
        .thenReturn(true);

    var processor =
        new RecurringJobProcessor(
            mock(InvocationSubmissionService.class),
            mock(JobBatchStatusStore.class),
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            coordinator,
            new RecurringRegistrationState(),
            CLEANUP_ON);

    assertThrows(IllegalStateException.class, processor::registerRecurringJobs);

    verify(maintenance).cancelOrphanedRecurringAnnotationJobs(anySet(), any());
    verify(coordinator).tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5));
    verify(coordinator).release("recurring-annotation-orphan-cleanup");
    verifyNoMoreInteractions(coordinator);
  }

  @Test
  void registerRecurringJobs_doesNotRunCleanupWhenSubmitFails() throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    var invocationSubmissionService = mock(InvocationSubmissionService.class);
    var jobBatchStatusStore = mock(JobBatchStatusStore.class);
    var recurringJobBuilder = mockRecurringJobBuilder();
    var beanManager = mock(BeanManager.class);
    Set<Bean<?>> beans = Set.of(beanFor(LeaderGateBean.class));
    when(beanManager.getBeans(any(), any())).thenReturn(beans);
    when(invocationSubmissionService.scheduleRecurringInvocation(
            eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any()))
        .thenReturn(recurringJobBuilder);
    when(recurringJobBuilder.submit()).thenThrow(new IllegalStateException("store unavailable"));

    var processor =
        new RecurringJobProcessor(
            invocationSubmissionService,
            jobBatchStatusStore,
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            null,
            new RecurringRegistrationState(),
            CLEANUP_ON);

    assertThrows(IllegalStateException.class, processor::registerRecurringJobs);

    verify(recurringJobBuilder).submit();
    verify(maintenance, never()).cancelOrphanedRecurringAnnotationJobs(any(), any());
  }

  @Test
  void registerRecurringJobs_submitsExistingBusinessKeySoDefinitionCanBeReconciled()
      throws Exception {
    var maintenance = mock(RecurringAnnotationMaintenanceService.class);
    var invocationSubmissionService = mock(InvocationSubmissionService.class);
    var jobBatchStatusStore = mock(JobBatchStatusStore.class);
    var recurringJobBuilder = mockRecurringJobBuilder();
    UUID existingId = UUID.randomUUID();
    when(recurringJobBuilder.submit()).thenReturn((JobHandle) () -> existingId);
    var beanManager = mock(BeanManager.class);
    Set<Bean<?>> beans = Set.of(beanFor(LeaderGateBean.class));
    when(beanManager.getBeans(any(), any())).thenReturn(beans);
    when(invocationSubmissionService.scheduleRecurringInvocation(
            eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any()))
        .thenReturn(recurringJobBuilder);
    var registrationState = new RecurringRegistrationState();

    var processor =
        new RecurringJobProcessor(
            invocationSubmissionService,
            jobBatchStatusStore,
            maintenance,
            beanManager,
            mock(RecurringMethodInvoker.class),
            null,
            registrationState,
            CLEANUP_ON);
    var store = mock(RecurringJobStore.class);
    when(store.findRecurringByBusinessKey("leader-gate-job"))
        .thenReturn(Optional.of(recurringDefinition(existingId, "leader-gate-job")));
    injectRecurringJobStore(processor, store);

    assertTrue(processor.registerRecurringJobs());

    verify(invocationSubmissionService)
        .scheduleRecurringInvocation(eq("0 0/5 * * * ?"), eq(ZoneId.of("UTC")), any());
    verify(recurringJobBuilder).withBusinessKey("leader-gate-job");
    verify(recurringJobBuilder).submit();
    assertEquals(Set.of("leader-gate-job"), registrationState.firableKeys());
    verify(maintenance).cancelOrphanedRecurringAnnotationJobs(eq(Set.of("leader-gate-job")), any());
  }

  @Test
  void registerRecurringJobs_passesTheOverlapSettingsToTheBuilder() {
    var invocationSubmissionService = mock(InvocationSubmissionService.class);
    var recurringJobBuilder = mockRecurringJobBuilder();
    var beanManager = mock(BeanManager.class);
    Set<Bean<?>> beans = Set.of(beanFor(OverlapBean.class));
    when(beanManager.getBeans(any(), any())).thenReturn(beans);
    when(invocationSubmissionService.scheduleRecurringInvocation(any(), any(), any()))
        .thenReturn(recurringJobBuilder);

    new RecurringJobProcessor(
            invocationSubmissionService,
            mock(JobBatchStatusStore.class),
            mock(RecurringAnnotationMaintenanceService.class),
            beanManager,
            mock(RecurringMethodInvoker.class),
            null,
            new RecurringRegistrationState())
        .registerRecurringJobs();

    var order = inOrder(recurringJobBuilder);
    order.verify(recurringJobBuilder).withOverlapPolicy(RecurringOverlapPolicy.SKIP);
    order.verify(recurringJobBuilder).withResource("nightly-export");
    order.verify(recurringJobBuilder).submit();
  }

  static Bean<?> beanFor(Class<?> beanClass) {
    var bean = mock(Bean.class);
    when(bean.getBeanClass()).thenReturn(beanClass);
    return bean;
  }

  static RecurringJobBuilder mockRecurringJobBuilder() {
    var builder = mock(RecurringJobBuilder.class);
    when(builder.withOptions(any())).thenReturn(builder);
    when(builder.withBusinessKey(any())).thenReturn(builder);
    when(builder.withTags(any())).thenReturn(builder);
    when(builder.submit()).thenReturn((JobHandle) () -> UUID.randomUUID());
    return builder;
  }

  static RecurringJobDefinition recurringDefinition(UUID id, String businessKey) {
    JobOptions options = JobOptions.defaults();
    return new RecurringJobDefinition(
        id,
        "0 0/5 * * * ?",
        "UTC",
        FIXED_NOW.plusSeconds(60),
        false,
        null,
        options.priority().persistedCode(),
        options.maxRetries(),
        options.backoffPolicy(),
        (int) options.backoffParam().toMillis(),
        options.timeoutSec(),
        JobPayloadFactory.noop(),
        null,
        null,
        businessKey,
        null,
        null,
        FIXED_NOW,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  @SuppressWarnings("unchecked")
  private static void injectRecurringJobStore(
      RecurringJobProcessor processor, RecurringJobStore recurringJobStore) throws Exception {
    Instance<RecurringJobStore> instance = mock(Instance.class);
    when(instance.isResolvable()).thenReturn(true);
    when(instance.get()).thenReturn(recurringJobStore);
    Field field = RecurringJobProcessor.class.getDeclaredField("recurringJobStoreInstance");
    field.setAccessible(true);
    field.set(processor, instance);
  }

  static class OverlapBean {
    @Recurring(
        cron = "0 0/5 * * * ?",
        overlapPolicy = RecurringOverlapPolicy.SKIP,
        resource = "nightly-export")
    public void run() {}
  }

  static class LeaderGateBean {
    @Recurring(id = "leader-gate-job", cron = "0 0/5 * * * ?")
    public void run() {}
  }
}
