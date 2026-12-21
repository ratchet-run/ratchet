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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.event.AbstractJobSchedulerEvent;
import run.ratchet.api.event.JobCancelledEvent;
import run.ratchet.api.event.JobPausedEvent;
import run.ratchet.api.event.JobResumedEvent;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobsBulkRetriedEvent;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobPauseStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

@ExtendWith(MockitoExtension.class)
class DefaultJobSchedulerServiceEventTest {

  private static final UUID JOB_ID = new UUID(0L, 90L);
  private static final UUID REPLACEMENT_ID = new UUID(0L, 91L);
  private static final Instant FIXED_NOW = Instant.parse("2026-05-15T10:15:30Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

  private static final RatchetOptions OPTIONS =
      RatchetOptions.builder()
          .timeout(t -> t.defaultSlaSeconds(120))
          .node(
              n ->
                  n.heartbeatIntervalSeconds(5)
                      .orphanGraceSeconds(17)
                      .orphanScanIntervalSeconds(40))
          .build();

  @Mock private WorkflowScheduler workflowScheduler;
  @Mock private InternalEventPublisher eventPublisher;
  @Mock private JobBatchStatusStore jobBatchStatusStore;
  @Mock private JobPauseStore jobPauseStore;
  @Mock private JobRetryStore jobRetryStore;
  @Mock private JobTerminalStore jobTerminalStore;
  @Mock private JobCrudStore jobCrudStore;
  @Mock private BatchStore batchStore;
  @Mock private BatchService batchService;
  @Mock private TagStore tagStore;
  @Mock private WorkflowConditionStore workflowConditionStore;
  @Mock private RecurringJobStore recurringJobStore;
  @Mock private JobWakeupService wakeupService;
  @Mock private RecurringScheduler recurringScheduler;
  @Mock private DefaultJobCreationService jobCreationService;
  @Mock private SignalStore signalStore;
  @Mock private MetricsCollector metricsCollector;

  private DefaultJobSchedulerService service;

  public static void noopTask() {}

  @BeforeEach
  void setUp() {
    setUp(new JakartaAfterCommitRegistrar());
  }

  private void setUp(AfterCommitRegistrar registrar) {
    service =
        new DefaultJobSchedulerService(
            eventPublisher,
            jobBatchStatusStore,
            jobPauseStore,
            jobRetryStore,
            jobTerminalStore,
            jobCrudStore,
            batchStore,
            null,
            tagStore,
            workflowConditionStore,
            recurringJobStore,
            wakeupService,
            recurringScheduler,
            null,
            jobCreationService,
            null,
            null,
            signalStore,
            null,
            metricsCollector,
            FIXED_CLOCK,
            OPTIONS,
            registrar,
            batchService,
            null,
            workflowScheduler);
  }

  @ParameterizedTest
  @EnumSource(
      value = JobStatus.class,
      names = {"PENDING", "RUNNING", "PAUSED", "WAITING"})
  void cancelBatchChildChecksCompletionOnlyAfterCommit(JobStatus previous) {
    List<Runnable> callbacks = new ArrayList<>();
    setUp(
        action -> {
          callbacks.add(action);
          return AfterCommitRegistrar.Result.REGISTERED;
        });
    JobEntity child = job(previous, JobExecutionType.BATCH_CHILD);
    child.setDependsOn(REPLACEMENT_ID);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(child)));
    stubCancellationSwap(previous, child, true);
    when(batchService.completeIfFinished(REPLACEMENT_ID)).thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));
    verify(jobCrudStore, never()).findById(any());
    assertEquals(2, callbacks.size());
    verifyNoInteractions(batchService, wakeupService);
    callbacks.forEach(Runnable::run);
    verify(batchService).completeIfFinished(REPLACEMENT_ID);
    verify(wakeupService).notify(JobPriority.NORMAL, true, null);
  }

  @Test
  void replaceStillReportsMissingJob() {
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.empty());
    var failure =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                service.replace(
                    JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null));
    assertEquals("Job not found for replacement: " + JOB_ID, failure.getMessage());
    verifyNoInteractions(jobCreationService);
  }

  @Test
  void replaceRejectsUnreadableJobBeforeSubmission() {
    var cause = new IllegalArgumentException("broken data");
    when(jobCrudStore.findById(JOB_ID)).thenThrow(cause);
    var failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                service.replace(
                    JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null));
    assertEquals(
        "Job "
            + JOB_ID
            + " cannot be replaced because its stored data cannot be read. Cancel the job by its"
            + " ID, then submit a new one.",
        failure.getMessage());
    assertSame(cause, failure.getCause());
    verifyNoInteractions(jobCreationService);
  }

  @Test
  void cancelSingleJobRegistersOnlyEvent() {
    List<Runnable> callbacks = new ArrayList<>();
    setUp(
        action -> {
          callbacks.add(action);
          return AfterCommitRegistrar.Result.REGISTERED;
        });
    when(jobCrudStore.findMetadataById(JOB_ID))
        .thenReturn(
            Optional.of(JobMetadata.copyOf(job(JobStatus.PENDING, JobExecutionType.SINGLE))));
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));
    assertEquals(1, callbacks.size());
    callbacks.forEach(Runnable::run);
    verifyNoInteractions(batchService);
  }

  @Test
  void unsuccessfulCancelDoesNotRegisterBatchCompletion() {
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    setUp(registrar);
    JobEntity child = job(JobStatus.FAILED, JobExecutionType.BATCH_CHILD);
    child.setDependsOn(REPLACEMENT_ID);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(child)));

    assertFalse(service.cancelJob(JOB_ID));
    verifyNoInteractions(registrar, batchService);
  }

  @Test
  void failedBatchFollowupIsDeferredToRecovery() {
    JobEntity child = job(JobStatus.PENDING, JobExecutionType.BATCH_CHILD);
    child.setDependsOn(REPLACEMENT_ID);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(child)));
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);
    when(batchService.completeIfFinished(REPLACEMENT_ID))
        .thenThrow(new IllegalStateException("store unavailable"));

    assertTrue(service.cancelJob(JOB_ID));
    verify(batchService).completeIfFinished(REPLACEMENT_ID);
    verifyNoInteractions(wakeupService);
  }

  @ParameterizedTest
  @EnumSource(
      value = JobExecutionType.class,
      names = {"BATCH_PARENT", "BATCH_CHILD"})
  void retryRejectedFailedBatchJobDoesNotPublishOrWake(JobExecutionType type) {
    when(jobCrudStore.findMetadataById(JOB_ID))
        .thenReturn(Optional.of(JobMetadata.copyOf(job(JobStatus.FAILED, type))));
    lenient().when(jobCrudStore.getJobStatus(JOB_ID)).thenReturn(JobStatus.FAILED);

    assertFalse(service.retryJob(JOB_ID));
    if (type == JobExecutionType.BATCH_PARENT) {
      // A parent that is not PENDING or PAUSED is rejected before the store is called.
      verifyNoInteractions(jobRetryStore);
    } else {
      verify(jobRetryStore).resetFailedToPending(JOB_ID);
    }
    verifyNoInteractions(eventPublisher, wakeupService);
  }

  @ParameterizedTest
  @EnumSource(
      value = JobStatus.class,
      names = {"PENDING", "PAUSED", "WAITING"})
  void replacePublishesCancelledEventForServiceOwnedCancellation(JobStatus previousStatus) {
    JobEntity job = job(previousStatus, JobExecutionType.SINGLE);
    job.setSignalKey("approval-" + previousStatus.name());
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    when(jobBatchStatusStore.compareAndSwapStatus(
            eq(JOB_ID), any(JobStatus.class), eq(JobStatus.CANCELED), isNull()))
        .thenAnswer(inv -> inv.getArgument(1) == previousStatus);
    when(jobCrudStore.save(any(JobEntity.class))).thenReturn(job);

    assertEquals(
        REPLACEMENT_ID,
        service
            .replace(JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null)
            .id());

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JOB_ID, event.getJobId());
    assertEquals(previousStatus.name(), event.getPreviousStatus());
    assertEquals(FIXED_NOW, event.getTimestamp());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(JobType.SINGLE, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    assertEquals("node-a", event.getNodeId());
    if (previousStatus == JobStatus.WAITING) {
      verify(metricsCollector).signalCancelled(JOB_ID, job.getPublicJobType(), job.getSignalKey());
    } else {
      verify(metricsCollector, never()).signalCancelled(any(), any(), any());
    }
  }

  @Test
  void replaceFailsAfterSavingWhenAfterCommitRegistrationFails() {
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    when(registrar.registerAfterCommit(any()))
        .thenReturn(AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    setUp(registrar);
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);
    when(jobCrudStore.save(any(JobEntity.class))).thenReturn(job);

    assertThrows(
        IllegalStateException.class,
        () ->
            service.replace(
                JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null));

    InOrder inOrder = inOrder(jobCrudStore, registrar);
    inOrder.verify(jobCrudStore).save(job);
    inOrder.verify(registrar).registerAfterCommit(any());
    assertEquals(REPLACEMENT_ID, job.getSupersededBy());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void replaceWaitingJobDoesNotCountCancelWhenAfterCommitRegistrationFails() {
    AfterCommitRegistrar registrar = mock(AfterCommitRegistrar.class);
    when(registrar.registerAfterCommit(any()))
        .thenReturn(AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    setUp(registrar);
    JobEntity job = job(JobStatus.WAITING, JobExecutionType.SINGLE);
    job.setSignalKey("approval-key");
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    when(jobBatchStatusStore.compareAndSwapStatus(
            eq(JOB_ID), any(JobStatus.class), eq(JobStatus.CANCELED), isNull()))
        .thenAnswer(inv -> inv.getArgument(1) == JobStatus.WAITING);
    when(jobCrudStore.save(any(JobEntity.class))).thenReturn(job);

    assertThrows(
        IllegalStateException.class,
        () ->
            service.replace(
                JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null));

    verify(metricsCollector, never()).signalCancelled(any(), any(), any());
  }

  @Test
  void replaceRunningCancellationPublishesCancelledEventAfterStateChange() {
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    when(jobTerminalStore.cancelRunningJob(JOB_ID, holdUntil(job))).thenReturn(true);
    when(jobCrudStore.save(any(JobEntity.class))).thenReturn(job);

    assertEquals(
        REPLACEMENT_ID,
        service
            .replace(JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null)
            .id());

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JobStatus.RUNNING.name(), event.getPreviousStatus());
    assertEquals(FIXED_NOW, event.getTimestamp());
    verify(metricsCollector, never()).signalCancelled(any(), any(), any());
  }

  @Test
  void replaceRecurringMasterUsesTerminalCancelAndRecordsCanceledSupersession() {
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.RECURRING);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    when(jobTerminalStore.cancelJob(JOB_ID)).thenReturn(true);
    when(jobCrudStore.save(any(JobEntity.class))).thenAnswer(inv -> inv.getArgument(0));

    assertEquals(
        REPLACEMENT_ID,
        service
            .replace(JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null)
            .id());

    verify(jobTerminalStore).cancelJob(JOB_ID);
    verify(jobBatchStatusStore, never()).compareAndSwapStatus(any(), any(), any(), any());

    ArgumentCaptor<JobEntity> saved = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).save(saved.capture());
    assertEquals(JobStatus.CANCELED, saved.getValue().getStatus());
    assertEquals(REPLACEMENT_ID, saved.getValue().getSupersededBy());

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JobStatus.PENDING.name(), event.getPreviousStatus());
    assertCommonJobEvent(event, JobType.RECURRING);
  }

  @Test
  void cancelJobFailsWhenAfterCommitRegistrationFails() {
    setUp(action -> AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);

    assertThrows(IllegalStateException.class, () -> service.cancelJob(JOB_ID));

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void cancelWaitingJobDoesNotCountCancelWhenAfterCommitRegistrationFails() {
    setUp(action -> AfterCommitRegistrar.Result.REGISTRATION_FAILED);
    JobEntity job = job(JobStatus.WAITING, JobExecutionType.SINGLE);
    job.setSignalKey("approval-key");
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobBatchStatusStore.compareAndSwapStatus(
            eq(JOB_ID), any(JobStatus.class), eq(JobStatus.CANCELED), isNull()))
        .thenAnswer(inv -> inv.getArgument(1) == JobStatus.WAITING);

    assertThrows(IllegalStateException.class, () -> service.cancelJob(JOB_ID));

    verify(metricsCollector, never()).signalCancelled(any(), any(), any());
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void cancelJobSuppressesEventWhenTransactionIsRollbackOnly() {
    setUp(action -> AfterCommitRegistrar.Result.ROLLBACK_ONLY);
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void cancelJobOnRecurringMasterRoutesToRecurringStore() {
    when(jobBatchStatusStore.compareAndSwapStatus(
            eq(JOB_ID), any(JobStatus.class), eq(JobStatus.CANCELED), isNull()))
        .thenReturn(false);
    when(recurringJobStore.getRecurring(JOB_ID)).thenReturn(Optional.of(recurringDef(false)));
    when(recurringJobStore.cancelRecurringAndArchive(
            JOB_ID, RecurringJobStore.ArchiveReason.CANCELED))
        .thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));

    verify(recurringJobStore)
        .cancelRecurringAndArchive(JOB_ID, RecurringJobStore.ArchiveReason.CANCELED);
  }

  @Test
  void cancelJobRunningCancellationPublishesCancelledEventAfterStateChange() {
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, holdUntil(job))).thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JobStatus.RUNNING.name(), event.getPreviousStatus());
    assertEquals(FIXED_NOW, event.getTimestamp());
    assertEquals("business-90", event.getBusinessKey());
  }

  @Test
  void cancelJobRecurringPublishesCancelledEvent() {
    // Recurring master cancellation goes through RecurringJobStore, not the CAS chain. The
    // event must still fire so audit/monitoring sees the same shape regardless of source state.
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.empty());
    when(recurringJobStore.getRecurring(JOB_ID)).thenReturn(Optional.of(recurringDef(false)));
    when(recurringJobStore.cancelRecurringAndArchive(
            JOB_ID, RecurringJobStore.ArchiveReason.CANCELED))
        .thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JOB_ID, event.getJobId());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(JobType.RECURRING, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    assertEquals(JobStatus.PENDING.name(), event.getPreviousStatus());
    assertEquals(FIXED_NOW, event.getTimestamp());
  }

  @Test
  void cancelJobRecurringPausedReportsPausedAsPreviousStatus() {
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.empty());
    when(recurringJobStore.getRecurring(JOB_ID)).thenReturn(Optional.of(recurringDef(true)));
    when(recurringJobStore.cancelRecurringAndArchive(
            JOB_ID, RecurringJobStore.ArchiveReason.CANCELED))
        .thenReturn(true);

    assertTrue(service.cancelJob(JOB_ID));

    JobCancelledEvent event = published(JobCancelledEvent.class);
    assertEquals(JobStatus.PAUSED.name(), event.getPreviousStatus());
  }

  @Test
  void retryJobPublishesRetryingEventAndWakesPoller() {
    JobEntity job = job(JobStatus.FAILED, JobExecutionType.SINGLE);
    job.setLastError("boom");
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobRetryStore.resetFailedToPending(JOB_ID)).thenReturn(true);

    assertTrue(service.retryJob(JOB_ID));
    verify(jobCrudStore, never()).findById(any());

    JobRetryingEvent event = published(JobRetryingEvent.class);
    assertEquals(JOB_ID, event.getJobId());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(JobType.SINGLE, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    assertEquals("node-a", event.getNodeId());
    assertEquals(FIXED_NOW, event.getTimestamp());
    assertEquals("boom", event.getErrorMessage());
    assertEquals(1, event.getRetryAttempt());
    assertEquals(FIXED_NOW, event.getScheduledTime());
    verify(wakeupService)
        .notifyIfNeeded(JobExecutionType.SINGLE, JobPriority.HIGH, Duration.ZERO, null);
  }

  @Test
  void retryJobsDelegatesOneBoundedOperationAndWakesOnce() {
    JobFilter filter = JobFilter.builder().tags("billing").build();
    when(jobRetryStore.resetFailedToPending(filter, 25)).thenReturn(7);

    assertEquals(7, service.retryJobs(filter, 25));

    verify(jobRetryStore).resetFailedToPending(filter, 25);
    verify(wakeupService).notify(JobPriority.NORMAL, true, null);
    JobsBulkRetriedEvent event = published(JobsBulkRetriedEvent.class);
    assertEquals(filter, event.getFilter());
    assertEquals(25, event.getLimit());
    assertEquals(7, event.getCount());
    assertEquals(FIXED_NOW, event.getRetriedAt());
    verify(eventPublisher, never()).publish(any(JobRetryingEvent.class));
  }

  @Test
  void retryJobsDoesNotWakeWhenNothingMatches() {
    JobFilter filter = JobFilter.builder().tags("billing").build();

    assertEquals(0, service.retryJobs(filter, 25));

    verify(wakeupService, never()).notify(any(), eq(true), any());
  }

  @Test
  void retryJobsRejectsLimitsOutsideTheBoundBeforeCallingTheStore() {
    JobFilter filter = JobFilter.builder().build();

    assertThrows(IllegalArgumentException.class, () -> service.retryJobs(filter, 0));
    assertThrows(IllegalArgumentException.class, () -> service.retryJobs(filter, 1001));
    verify(jobRetryStore, never()).resetFailedToPending(any(), any(Integer.class));
  }

  @Test
  void pauseJobPendingPublishesPausedEvent() {
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobPauseStore.transitionToPaused(JOB_ID, JobStatus.PENDING)).thenReturn(true);

    assertTrue(service.pauseJob(JOB_ID));
    verify(jobCrudStore, never()).findById(any());

    JobPausedEvent event = published(JobPausedEvent.class);
    assertCommonJobEvent(event, JobType.SINGLE);
  }

  @Test
  void pauseJobRecurringPublishesPausedEvent() {
    when(recurringJobStore.getRecurring(JOB_ID)).thenReturn(Optional.of(recurringDef(false)));
    when(recurringJobStore.pauseRecurring(JOB_ID)).thenReturn(true);

    assertTrue(service.pauseJob(JOB_ID));

    JobPausedEvent event = published(JobPausedEvent.class);
    assertEquals(JOB_ID, event.getJobId());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(JobType.RECURRING, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    assertEquals(FIXED_NOW, event.getTimestamp());
  }

  @Test
  void pauseJobAlreadyPausedDoesNotRepublishPausedEvent() {
    JobEntity job = job(JobStatus.PAUSED, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));

    assertTrue(service.pauseJob(JOB_ID));

    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void resumeJobPausedPublishesResumedEvent() {
    JobEntity job = job(JobStatus.PAUSED, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobPauseStore.transitionFromPausedAtomic(JOB_ID)).thenReturn(JobStatus.PENDING);

    assertTrue(service.resumeJob(JOB_ID));
    verify(jobCrudStore, never()).findById(any());

    JobResumedEvent event = published(JobResumedEvent.class);
    assertCommonJobEvent(event, JobType.SINGLE);
    verify(recurringScheduler).kick();
  }

  @Test
  void resumeJobRecurringPublishesResumedEvent() {
    when(recurringJobStore.getRecurring(JOB_ID)).thenReturn(Optional.of(recurringDef(true)));
    when(recurringJobStore.resumeRecurring(JOB_ID)).thenReturn(true);

    assertTrue(service.resumeJob(JOB_ID));

    JobResumedEvent event = published(JobResumedEvent.class);
    assertEquals(JOB_ID, event.getJobId());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(JobType.RECURRING, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    verify(recurringScheduler).kick();
  }

  @Test
  void resumeJobNotPausedDoesNotPublishResumedEvent() {
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));

    assertFalse(service.resumeJob(JOB_ID));

    verify(eventPublisher, never()).publish(any());
  }

  private static RecurringJobDefinition recurringDef(boolean paused) {
    return new RecurringJobDefinition(
        JOB_ID,
        "0 * * * * ?",
        "UTC",
        FIXED_NOW.plusSeconds(60),
        paused,
        paused ? FIXED_NOW : null,
        JobPriority.HIGH.persistedCode(),
        0,
        BackoffPolicy.NONE,
        0,
        0,
        null,
        null,
        null,
        "business-90",
        null,
        null,
        FIXED_NOW,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static JobEntity job(JobStatus status, JobExecutionType type) {
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setStatus(status);
    job.setJobType(type);
    job.setBusinessKey("business-90");
    job.setPriority(JobPriority.HIGH);
    job.setPickedBy("node-a");
    return job;
  }

  private <T> T published(Class<T> type) {
    ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher).publish(eventCaptor.capture());
    return assertInstanceOf(type, eventCaptor.getValue());
  }

  private static void assertCommonJobEvent(AbstractJobSchedulerEvent event, JobType jobType) {
    assertEquals(JOB_ID, event.getJobId());
    assertEquals("business-90", event.getBusinessKey());
    assertEquals(jobType, event.getJobType());
    assertEquals(JobPriority.HIGH, event.getPriority());
    assertEquals("node-a", event.getNodeId());
    assertEquals(FIXED_NOW, event.getTimestamp());
  }

  @Test
  void cancelJob_runningKeyedJob_holdsKeyForTimeoutPlusGrace() {
    // A keyed running hold covers the timeout, grace and one orphan scan.
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    job.setTimeoutSec(30);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(87))).thenReturn(true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(87));
  }

  @Test
  void cancelJob_runningKeyedJobWithoutTimeout_usesDefaultSla() {
    // A missing job timeout uses the configured default SLA when calculating the hold.
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    job.setTimeoutSec(0);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(177))).thenReturn(true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(177));
  }

  @Test
  void cancelJob_runningJobWithoutKey_passesNoHold() {
    // Canceling a keyless running job never creates a held reservation.
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    job.setBusinessKey(null);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, null)).thenReturn(true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, null);
  }

  @Test
  void cancelJobAsSystem_runningKeyedJob_holdsKey() {
    // System cancellation retains the keyed running claim.
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, holdUntil(job))).thenReturn(true);
    assertTrue(service.cancelJobAsSystem(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, holdUntil(job));
  }

  @Test
  void cancelJobAsSystem_runningKeylessJob_passesNoHold() {
    // A keyless system cancellation needs no hold.
    JobEntity job = job(JobStatus.RUNNING, JobExecutionType.SINGLE);
    job.setBusinessKey(null);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobTerminalStore.cancelRunningJob(JOB_ID, null)).thenReturn(true);
    assertTrue(service.cancelJobAsSystem(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, null);
  }

  @Test
  void replace_runningKeyedJob_holdsKey() {
    // Replacement uses the same timeout, grace and one orphan scan hold as user cancellation.
    JobEntity job = replacementJob(JobStatus.RUNNING, JobExecutionType.SINGLE);
    job.setTimeoutSec(30);
    when(jobTerminalStore.cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(87))).thenReturn(true);
    replace();
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, FIXED_NOW.plusSeconds(87));
  }

  @ParameterizedTest
  @EnumSource(
      value = JobStatus.class,
      names = {"PENDING", "RUNNING", "PAUSED", "WAITING"})
  void cancelJobAndReplace_cancelChainOncePerCancel(JobStatus previous) {
    // Both public cancel operations cascade a single job's workflow exactly once.
    JobEntity job = replacementJob(previous, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    stubCancellationSwap(previous, job, true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(workflowScheduler).cancelChain(JobMetadata.copyOf(job));
    replace();
    verify(workflowScheduler).cancelChain(job);
    verify(workflowScheduler, times(2)).cancelChain(any());
  }

  @ParameterizedTest
  @EnumSource(
      value = JobExecutionType.class,
      names = {"BATCH_CHILD", "BATCH_PARENT"})
  void cancelJob_batchChildAndBatchParent_doNotCallCancelChainDirectly(JobExecutionType type) {
    // Batch cancellation uses its batch cascade rather than a direct workflow chain cascade.
    JobEntity job = job(JobStatus.PENDING, type);
    if (type == JobExecutionType.BATCH_CHILD) job.setDependsOn(REPLACEMENT_ID);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    stubCancellationSwap(JobStatus.PENDING, job, true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(workflowScheduler, never()).cancelChain(any());
    if (type == JobExecutionType.BATCH_PARENT)
      verify(batchService).cancelBatch(JobMetadata.copyOf(job));
    else verify(batchService).completeIfFinished(REPLACEMENT_ID);
  }

  @Test
  void replace_batchChild_checksBatchCompletionAfterCommit() {
    // Replacement checks child completion only after the cancellation transaction commits.
    List<Runnable> callbacks = new ArrayList<>();
    setUp(
        action -> {
          callbacks.add(action);
          return AfterCommitRegistrar.Result.REGISTERED;
        });
    JobEntity child = replacementJob(JobStatus.PENDING, JobExecutionType.BATCH_CHILD);
    child.setDependsOn(REPLACEMENT_ID);
    stubCancellationSwap(JobStatus.PENDING, child, true);
    replace();
    verifyNoInteractions(batchService);
    callbacks.forEach(Runnable::run);
    verify(batchService).completeIfFinished(REPLACEMENT_ID);
    verify(workflowScheduler, never()).cancelChain(any());
  }

  @Test
  void replace_batchParent_cancelsTheBatch() {
    // Replacing a batch parent cancels its batch and arranges the committed cancellation sweep.
    JobEntity parent = replacementJob(JobStatus.PENDING, JobExecutionType.BATCH_PARENT);
    stubCancellationSwap(JobStatus.PENDING, parent, true);
    replace();
    verify(batchService).cancelBatch(parent);
    verify(batchService).sweepCancelledBatch(JOB_ID);
    verify(workflowScheduler, never()).cancelChain(any());
  }

  @Test
  void cancelJob_allSwapsMissButJobStillLive_retriesOnce() {
    // One live status refresh permits one retry pass and publishes only the winning transition.
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobCrudStore.getJobStatus(JOB_ID)).thenReturn(JobStatus.PENDING);
    when(jobBatchStatusStore.compareAndSwapStatus(
            JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(false, true);
    assertTrue(service.cancelJob(JOB_ID));
    verify(jobBatchStatusStore, times(2))
        .compareAndSwapStatus(JOB_ID, JobStatus.PENDING, JobStatus.CANCELED, null);
    assertEquals("PENDING", published(JobCancelledEvent.class).getPreviousStatus());
    verify(workflowScheduler).cancelChain(JobMetadata.copyOf(job));
  }

  @Test
  void cancelJob_allSwapsMissAndJobTerminal_doesNotRetry() {
    // A terminal status after the missed swaps prevents a redundant retry pass.
    JobEntity job = job(JobStatus.CANCELED, JobExecutionType.SINGLE);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    when(jobCrudStore.getJobStatus(JOB_ID)).thenReturn(JobStatus.CANCELED);
    assertFalse(service.cancelJob(JOB_ID));
    verify(jobTerminalStore).cancelRunningJob(JOB_ID, holdUntil(job));
    for (JobStatus previous : List.of(JobStatus.PENDING, JobStatus.PAUSED, JobStatus.WAITING)) {
      verify(jobBatchStatusStore).compareAndSwapStatus(JOB_ID, previous, JobStatus.CANCELED, null);
    }
  }

  @Test
  void cancelJob_failedSwap_runsNoCascade() {
    // Unsuccessful cancellation never cascades into workflow or batch operations.
    JobEntity job = job(JobStatus.PENDING, JobExecutionType.BATCH_PARENT);
    when(jobCrudStore.findMetadataById(JOB_ID)).thenReturn(Optional.of(JobMetadata.copyOf(job)));
    assertFalse(service.cancelJob(JOB_ID));
    verifyNoInteractions(workflowScheduler, batchService);
  }

  private Instant holdUntil(JobEntity job) {
    return FIXED_NOW.plusSeconds(
        (job.getTimeoutSec() > 0 ? job.getTimeoutSec() : OPTIONS.timeout().defaultSlaSeconds())
            + OPTIONS.node().orphanGraceSeconds()
            + OPTIONS.node().orphanScanIntervalSeconds());
  }

  private void stubCancellationSwap(JobStatus previous, JobEntity job, boolean hold) {
    if (previous == JobStatus.RUNNING) {
      when(jobTerminalStore.cancelRunningJob(
              JOB_ID, hold && job.getBusinessKey() != null ? holdUntil(job) : null))
          .thenReturn(true);
    } else {
      when(jobBatchStatusStore.compareAndSwapStatus(
              eq(JOB_ID), any(), eq(JobStatus.CANCELED), isNull()))
          .thenAnswer(inv -> inv.getArgument(1) == previous);
    }
  }

  private JobEntity replacementJob(JobStatus status, JobExecutionType type) {
    JobEntity job = job(status, type);
    when(jobCrudStore.findById(JOB_ID)).thenReturn(Optional.of(job));
    when(jobCreationService.submit(any(DefaultJobBuilder.class))).thenReturn(() -> REPLACEMENT_ID);
    return job;
  }

  private void replace() {
    assertEquals(
        REPLACEMENT_ID,
        service
            .replace(JOB_ID, Duration.ZERO, DefaultJobSchedulerServiceEventTest::noopTask, null)
            .id());
  }
}
