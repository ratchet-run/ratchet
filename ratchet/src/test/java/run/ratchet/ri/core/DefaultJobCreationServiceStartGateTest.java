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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SignalDecision;
import run.ratchet.ri.core.DefaultJobCreationService.StartGate;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JobTimeoutHandler;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.WorkflowConditionStore;

class DefaultJobCreationServiceStartGateTest {
  private final JobStore store = mock(JobStore.class);
  private final SignalStore signals = mock(SignalStore.class);
  private final PayloadSerializer serializer = mock(PayloadSerializer.class);
  private final Clock clock = Clock.fixed(Instant.parse("2026-12-22T00:00:00Z"), ZoneOffset.UTC);
  private final RatchetOptions options = RatchetOptions.defaults();
  private final JobWakeupService wakeup = mock(JobWakeupService.class);
  private final InternalEventPublisher events = mock(InternalEventPublisher.class);
  private final AfterCommitRegistrar registrar =
      action -> AfterCommitRegistrar.Result.NO_ACTIVE_TRANSACTION;
  private final DefaultJobInvocationResolver resolver = new DefaultJobInvocationResolver();
  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final WorkflowScheduler workflows =
      new WorkflowScheduler(
          store, store, store, options, conditions, null, clock, events, registrar);
  private final DefaultJobCreationService creation =
      new DefaultJobCreationService(
          null,
          store,
          store,
          null,
          store,
          conditions,
          null,
          wakeup,
          null,
          resolver,
          new JobPayloadInputValidator(),
          null,
          null,
          null,
          name -> true,
          events,
          null,
          clock,
          false,
          null,
          null,
          registrar,
          new DefaultErrorSanitizer());
  private final DefaultJobSchedulerService scheduler =
      new DefaultJobSchedulerService(
          events,
          store,
          store,
          store,
          store,
          store,
          null,
          null,
          store,
          conditions,
          null,
          wakeup,
          null,
          resolver,
          creation,
          null,
          null,
          signals,
          serializer,
          mock(MetricsCollector.class),
          clock,
          options,
          registrar,
          null,
          null,
          workflows);
  private final IllegalStateException closed = new IllegalStateException("closed");

  private void closeGate() {
    creation.configureCancellation(workflows, scheduler::cancelJobAsSystem);
    StartGate gate =
        () -> {
          throw closed;
        };
    creation.configureStartGate(gate);
    scheduler.configureStartGate(gate);
  }

  @Test
  void directConstructionLeavesTheGateOpen() {
    UUID id = UUID.randomUUID();
    when(store.findOriginalJobIdByIdempotencyKey("existing")).thenReturn(Optional.of(id));
    assertEquals(id, scheduler.enqueue(() -> {}).withIdempotencyKey("existing").submit().id());
  }

  @Test
  void directConstructionAllowsSignalDelivery() {
    var waiting = job(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    UUID id = waiting.getId();
    when(store.findMetadataById(id)).thenReturn(Optional.of(JobMetadata.copyOf(waiting)));
    when(serializer.serialize(eq("payload"), anyLong())).thenReturn("serialized");
    when(signals.deliverSignalById(
            eq(id),
            eq("serialized"),
            eq("RAW"),
            eq("APPROVED"),
            isNull(),
            anyString(),
            eq(clock.instant()),
            anyString()))
        .thenReturn(1);
    assertEquals(1, scheduler.deliverSignal(id, "payload"));
  }

  @Test
  void everySignalDeliveryChecksTheGateBeforeAccessingTheStore() {
    closeGate();
    UUID id = UUID.randomUUID();
    var decision = SignalDecision.approved("payload");
    assertSame(
        closed,
        assertThrows(IllegalStateException.class, () -> scheduler.deliverSignal(id, "payload")));
    assertSame(
        closed,
        assertThrows(IllegalStateException.class, () -> scheduler.deliverSignal(id, decision)));
    assertSame(
        closed,
        assertThrows(
            IllegalStateException.class, () -> scheduler.deliverSignal("approval", "payload")));
    assertSame(
        closed,
        assertThrows(
            IllegalStateException.class, () -> scheduler.deliverSignal("approval", decision)));
    verifyNoInteractions(store, signals, serializer);
  }

  @Test
  void nullDecisionsAreRejectedBeforeAccessingTheStore() {
    UUID id = UUID.randomUUID();
    assertThrows(
        IllegalArgumentException.class, () -> scheduler.deliverSignal(id, (SignalDecision) null));
    assertThrows(
        IllegalArgumentException.class,
        () -> scheduler.deliverSignal("approval", (SignalDecision) null));
    verifyNoInteractions(store, signals, serializer);
  }

  @Test
  void everyBuilderChecksTheGateAtSubmissionBeforeAccessingTheStore() {
    closeGate();
    var single = scheduler.enqueue(() -> {});
    var batch = scheduler.enqueueBatch("batch");
    var streamClosed = new AtomicBoolean();
    var streaming =
        scheduler
            .<String>streamingBatch("stream")
            .fromStream(Stream.of("one").onClose(() -> streamClosed.set(true)));
    var recurring = scheduler.scheduleRecurring("0 0 * * * ?", ZoneOffset.UTC, () -> {});
    assertSame(closed, assertThrows(IllegalStateException.class, single::submit));
    assertSame(closed, assertThrows(IllegalStateException.class, batch::submit));
    assertSame(closed, assertThrows(IllegalStateException.class, streaming::start));
    assertTrue(streamClosed.get());
    assertSame(closed, assertThrows(IllegalStateException.class, recurring::submit));
    verifyNoInteractions(store);
  }

  @Test
  void readsPauseRetryAndCancelWorkWhileTheGateIsClosed() {
    closeGate();
    var pending = job(JobStatus.PENDING);
    var failed = job(JobStatus.FAILED);
    UUID id = pending.getId();
    when(store.findMetadataById(id)).thenReturn(Optional.of(JobMetadata.copyOf(pending)));
    when(store.findMetadataById(failed.getId()))
        .thenReturn(Optional.of(JobMetadata.copyOf(failed)));
    when(store.transitionToPaused(id, JobStatus.PENDING)).thenReturn(true);
    when(store.resetFailedToPending(failed.getId())).thenReturn(true);
    when(store.compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.CANCELED, null))
        .thenReturn(true);
    assertTrue(scheduler.findBusinessKeyHolder("missing").isEmpty());
    verify(store).findBusinessKeyHolder("missing");
    assertTrue(scheduler.pauseJob(id));
    assertTrue(scheduler.retryJob(failed.getId()));
    verify(store).resetFailedToPending(failed.getId());
    assertTrue(scheduler.cancelJob(id));
  }

  @Test
  void aSignalTimeoutRetriesTheExistingJobWhileTheGateIsClosed() {
    closeGate();
    var completion = mock(PostExecutionHandler.class);
    when(completion.handleTimeoutTransition(any(), anyBoolean(), any()))
        .thenAnswer(call -> ((Optional<?>) call.getArgument(2, Supplier.class).get()).isPresent());
    var timeouts =
        new JobTimeoutHandler(
            store,
            store,
            store,
            completion,
            80,
            60,
            clock,
            events,
            signals,
            mock(MetricsCollector.class),
            10);
    var waiting = job(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    waiting.setSignalTimeout(Instant.EPOCH);
    waiting.setMaxRetries(3);
    waiting.setBackoffPolicy(BackoffPolicy.NONE);
    waiting.setVersion(4);
    UUID id = waiting.getId();
    when(signals.findTimedOutSignalJobs(clock.instant(), 10, null))
        .thenReturn(List.of(new ExpiredSignalWait(id, "approval", Instant.EPOCH, 4)));
    when(store.findById(id)).thenReturn(Optional.of(waiting));
    when(store.retryWaitingAfterSignalTimeout(eq(id), anyString(), any(), eq(0), eq(4)))
        .thenReturn(true);
    timeouts.scanSignalTimeouts();
    verify(store).retryWaitingAfterSignalTimeout(eq(id), anyString(), any(), eq(0), eq(4));
  }

  @Test
  void workflowCompletionReleasesExistingWorkWhileTheGateIsClosed() {
    closeGate();
    var parent = job(JobStatus.SUCCEEDED);
    var child = job(JobStatus.PENDING);
    child.setJobType(JobExecutionType.CHAIN_STEP);
    child.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    when(store.findDependantMetadata(eq(parent.getId()), anyInt(), anyInt()))
        .thenReturn(List.of(JobMetadata.copyOf(child)));
    var plan = workflows.planCompletion(parent, false);
    assertTrue(plan.newWorkAvailable());
    assertEquals(child.getId(), plan.dependencies().get(0).jobId());
    assertEquals(clock.instant(), plan.dependencies().get(0).scheduledTime());
    workflows.publishCompletion(plan);
  }

  private JobEntity job(JobStatus status) {
    var job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setStatus(status);
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.HIGH);
    return job;
  }
}
