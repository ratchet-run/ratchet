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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

class DefaultJobCreationServiceChildLockTest {
  private static final Instant NOW = Instant.parse("2026-05-27T12:00:00Z");
  private static final Duration DELAY = Duration.ofSeconds(7);
  private final UUID id = UUID.randomUUID();
  private final JobCrudStore jobCrudStore = mock(JobCrudStore.class);
  private final TagStore tagStore = mock(TagStore.class);
  private final WorkflowConditionStore workflowConditionStore = mock(WorkflowConditionStore.class);
  private final WorkflowScheduler workflows = mock(WorkflowScheduler.class);
  private final SystemJobCancellation cancellation = mock(SystemJobCancellation.class);
  private DefaultJobCreationService service;
  private JobBuilder builder;

  public static void noop() {}

  @BeforeEach
  void setUp() {
    service =
        new DefaultJobCreationService(
            mock(BatchService.class),
            jobCrudStore,
            mock(JobBulkStore.class),
            mock(BatchStore.class),
            tagStore,
            workflowConditionStore,
            mock(RecurringJobStore.class),
            mock(JobWakeupService.class),
            mock(RecurringScheduler.class),
            new DefaultJobInvocationResolver(),
            new JobPayloadInputValidator(),
            null,
            null,
            null,
            null,
            null,
            null,
            Clock.fixed(NOW, ZoneOffset.UTC),
            true,
            null,
            null,
            new JakartaAfterCommitRegistrar(),
            new DefaultErrorSanitizer());
    service.configureCancellation(workflows, cancellation::cancel);
    builder =
        DefaultJobBuilder.create(service, DefaultJobCreationServiceChildLockTest::noop, DELAY);
    when(jobCrudStore.create(any()))
        .thenAnswer(
            invocation -> {
              JobEntity job = invocation.getArgument(0);
              if (job.getId() == null) {
                job.setId(job.getJobType() == JobExecutionType.SINGLE ? id : UUID.randomUUID());
              }
              return job;
            });
  }

  private JobEntity locked(JobStatus status) {
    JobEntity job = new JobEntity();
    job.setId(id);
    job.setStatus(status);
    job.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    return job;
  }

  @Test
  void plainJobNeedsNoRelease() {
    service.submit(builder);

    verify(jobCrudStore).create(argThat(job -> NOW.plus(DELAY).equals(job.getScheduledTime())));
    verify(jobCrudStore, never()).findByIdLatest(any());
    verify(jobCrudStore, never()).save(any());
  }

  @ParameterizedTest
  @EnumSource(
      value = JobStatus.class,
      names = {"PENDING", "PAUSED", "WAITING"})
  void chainReleasesAfterLastStepWithoutChangingStatus(JobStatus status) {
    JobEntity latest = locked(status);
    when(jobCrudStore.findByIdLatest(id)).thenReturn(Optional.of(latest));
    builder
        .withTags("test")
        .then(DefaultJobCreationServiceChildLockTest::noop)
        .then(DefaultJobCreationServiceChildLockTest::noop);
    service.submit(builder);

    InOrder order = inOrder(jobCrudStore, tagStore);
    verifyLockedParent(order);
    order.verify(tagStore).insertTags(id, List.of("test"));
    order.verify(jobCrudStore, times(2)).create(any());
    order.verify(jobCrudStore).findByIdLatest(id);
    order.verify(jobCrudStore).save(latest);
    assertEquals(NOW.plus(DELAY), latest.getScheduledTime());
    assertEquals(status, latest.getStatus());
  }

  private void verifyLockedParent(InOrder order) {
    order
        .verify(jobCrudStore)
        .create(
            argThat(
                job ->
                    job.getJobType() == JobExecutionType.SINGLE
                        && ChainScheduler.CHAIN_LOCK_TIME.equals(job.getScheduledTime())));
  }

  @Test
  void workflowReleasesAfterCondition() {
    JobEntity latest = locked(JobStatus.PENDING);
    when(jobCrudStore.findByIdLatest(id)).thenReturn(Optional.of(latest));
    service.submit(builder.thenOnSuccess(DefaultJobCreationServiceChildLockTest::noop));

    InOrder order = inOrder(jobCrudStore, workflowConditionStore);
    verifyLockedParent(order);
    order.verify(jobCrudStore).create(any());
    order.verify(workflowConditionStore).saveCondition(any());
    order.verify(jobCrudStore).save(latest);
    assertEquals(NOW.plus(DELAY), latest.getScheduledTime());
  }

  @Test
  void terminalParentCascadesAgain() {
    JobEntity latest = locked(JobStatus.CANCELED);
    when(jobCrudStore.findByIdLatest(id)).thenReturn(Optional.of(latest));
    service.submit(builder.then(DefaultJobCreationServiceChildLockTest::noop));

    verify(workflows).cancelChain(same(latest));
    verify(jobCrudStore, never()).save(any());
  }

  @Test
  void archivedParentStillCascadesById() {
    service.submit(builder.then(DefaultJobCreationServiceChildLockTest::noop));

    verify(workflows).cancelChain(argThat(job -> id.equals(job.getId())));
    verify(jobCrudStore, never()).save(any());
  }

  @Test
  void externallyRescheduledParentKeepsItsTime() {
    JobEntity latest = locked(JobStatus.PENDING);
    latest.setScheduledTime(NOW);
    when(jobCrudStore.findByIdLatest(id)).thenReturn(Optional.of(latest));
    service.submit(builder.then(DefaultJobCreationServiceChildLockTest::noop));

    verify(jobCrudStore).findByIdLatest(id);
    verify(jobCrudStore, never()).save(any());
  }

  @Test
  void recoveryMarkerAbortsSubmissionAndCompensates() {
    JobEntity latest = locked(JobStatus.PENDING);
    latest.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME.minusSeconds(1));
    when(jobCrudStore.findByIdLatest(id)).thenReturn(Optional.of(latest));
    builder.then(DefaultJobCreationServiceChildLockTest::noop);

    IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> service.submit(builder));

    assertEquals(
        "Submission took longer than the recovery grace period and was cancelled",
        failure.getMessage());
    verify(jobCrudStore, never()).save(any());
    verifyChildrenCanceledBeforeParent();
  }

  @Test
  void staleReleaseRetriesWithFreshParent() {
    JobEntity first = locked(JobStatus.PENDING);
    JobEntity second = locked(JobStatus.PAUSED);
    when(jobCrudStore.findByIdLatest(id))
        .thenReturn(Optional.of(first))
        .thenReturn(Optional.of(second));
    when(jobCrudStore.save(same(first))).thenThrow(new RatchetOptimisticLockException("stale"));
    service.submit(builder.then(DefaultJobCreationServiceChildLockTest::noop));

    InOrder order = inOrder(jobCrudStore);
    order.verify(jobCrudStore).findByIdLatest(id);
    order.verify(jobCrudStore).save(same(first));
    order.verify(jobCrudStore).findByIdLatest(id);
    order.verify(jobCrudStore).save(same(second));
    assertEquals(NOW.plus(DELAY), second.getScheduledTime());
  }

  private void failStep(Throwable failure) {
    doAnswer(
            invocation -> {
              throw failure;
            })
        .when(jobCrudStore)
        .create(argThat(job -> job.getJobType() == JobExecutionType.CHAIN_STEP));
    builder.then(DefaultJobCreationServiceChildLockTest::noop);
  }

  private void verifyChildrenCanceledBeforeParent() {
    InOrder order = inOrder(workflows, cancellation);
    order.verify(workflows).cancelChain(argThat(job -> id.equals(job.getId())));
    order.verify(cancellation).cancel(id);
    order.verifyNoMoreInteractions();
  }

  @Test
  void failedStepLeavesParentLockedWhenChildCancellationFails() {
    IllegalStateException failure = new IllegalStateException("step");
    failStep(failure);
    RuntimeException cleanup = new RuntimeException("child");
    doThrow(cleanup).when(workflows).cancelChain(any());

    assertSame(failure, assertThrows(IllegalStateException.class, () -> service.submit(builder)));
    verifyNoInteractions(cancellation);
    verify(jobCrudStore, never()).save(any());
    assertEquals(List.of(cleanup), List.of(failure.getSuppressed()));
  }

  @Test
  void failedStepPreservesOriginalAndSuppressesCancelFailure() {
    IllegalStateException failure = new IllegalStateException("step");
    failStep(failure);
    RuntimeException cleanup = new RuntimeException("cancel");
    when(cancellation.cancel(id)).thenThrow(cleanup);

    assertSame(failure, assertThrows(IllegalStateException.class, () -> service.submit(builder)));
    verifyChildrenCanceledBeforeParent();
    assertEquals(List.of(cleanup), List.of(failure.getSuppressed()));
  }

  @Test
  void failedConditionCascadesWhenAnotherCancelAlreadyWon() {
    RuntimeException failure = new IllegalStateException("condition");
    when(workflowConditionStore.saveCondition(any())).thenThrow(failure);
    when(cancellation.cancel(id)).thenReturn(false);
    builder.thenOnSuccess(DefaultJobCreationServiceChildLockTest::noop);

    assertSame(failure, assertThrows(IllegalStateException.class, () -> service.submit(builder)));
    verifyChildrenCanceledBeforeParent();
    verify(jobCrudStore, never()).save(any());
  }

  @Test
  void memoryFailureDuringCancellationEscapesUnmodified() {
    failStep(new IllegalStateException("step"));
    OutOfMemoryError failure = new OutOfMemoryError();
    when(cancellation.cancel(id)).thenThrow(new IllegalStateException(failure));

    assertSame(failure, assertThrows(OutOfMemoryError.class, () -> service.submit(builder)));
    assertEquals(0, failure.getSuppressed().length);
  }

  @Test
  void exhaustedReleaseCancelsAndRethrowsLastConflict() {
    when(jobCrudStore.findByIdLatest(id))
        .thenAnswer(invocation -> Optional.of(locked(JobStatus.PENDING)));
    var conflict = new RatchetOptimisticLockException("stale");
    when(jobCrudStore.save(any())).thenThrow(conflict);
    when(cancellation.cancel(id)).thenReturn(true);
    builder.then(DefaultJobCreationServiceChildLockTest::noop);

    assertSame(
        conflict,
        assertThrows(RatchetOptimisticLockException.class, () -> service.submit(builder)));
    verify(jobCrudStore, times(3)).findByIdLatest(id);
    verify(cancellation).cancel(id);
  }

  @Test
  void memoryFailureEscapesUnmodified() {
    OutOfMemoryError failure = new OutOfMemoryError();
    failStep(failure);

    assertSame(failure, assertThrows(OutOfMemoryError.class, () -> service.submit(builder)));
    assertEquals(0, failure.getSuppressed().length);
    verifyNoInteractions(cancellation);
    verifyLockedParent(inOrder(jobCrudStore));
  }
}
