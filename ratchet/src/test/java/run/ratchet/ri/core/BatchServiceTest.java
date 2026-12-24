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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.api.event.BatchCompletedEvent;
import run.ratchet.api.event.BatchCompletingEvent;
import run.ratchet.api.event.JobCompletedEvent;
import run.ratchet.api.event.JobDlqEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.DurableTerminalEvents.PreparedDlqEvents;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.core.internal.WorkflowCompletionPlan;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class BatchServiceTest {
  public static final class Hooks {
    static Object album;
    static BatchContext context;

    public static void record(long albumId, BatchContext ctx) {
      album = albumId;
      context = ctx;
    }

    public static void onProgress(BatchContext ctx) {
      context = ctx;
    }
  }

  @Test
  void cancellationDelegatesChildrenThenCallbacksThenClose() {
    UUID id = UUID.randomUUID();
    JobEntity parent = parent(id);
    when(batchStore.cancelBatchChildren(id)).thenReturn(8);
    batchService.cancelBatch(parent);
    InOrder order = inOrder(batchStore, workflowScheduler);
    order.verify(batchStore).cancelBatchChildren(id);
    order.verify(workflowScheduler).cancelBatchCallbacks(parent);
    order.verify(batchStore).closeBatch(id);
    verifyNoInteractions(metricsCollector);
  }

  @Test
  void cancelledBatchSweepUsesCompletionTransaction() {
    UUID id = UUID.randomUUID();
    when(batchStore.cancelBatchChildren(id)).thenReturn(2);
    assertEquals(2, batchService.sweepCancelledBatch(id));
    verify(batchCompletionTransaction).complete(any());
    verify(batchStore).cancelBatchChildren(id);
    verifyNoInteractions(workflowScheduler);
  }

  @Test
  void recoveryRepairsCancelledOpenBatchInOwnTransactionAndContinuesAfterFailure() {
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    UUID unreadable = UUID.randomUUID();
    when(batchStore.findCancelledOpenBatchIds(null, 100)).thenReturn(List.of(unreadable, first));
    when(batchStore.findCancelledOpenBatchIds(first, 100)).thenReturn(List.of(second));
    when(jobCrudStore.findMetadataById(unreadable))
        .thenThrow(new IllegalStateException("read failed"));
    JobEntity broken = parent(first);
    JobEntity repairable = parent(second);
    broken.setStatus(JobStatus.CANCELED);
    repairable.setStatus(JobStatus.CANCELED);
    when(jobCrudStore.findMetadataById(first)).thenReturn(Optional.of(JobMetadata.copyOf(broken)));
    when(jobCrudStore.findMetadataById(second))
        .thenReturn(Optional.of(JobMetadata.copyOf(repairable)));
    when(batchStore.cancelBatchChildren(first))
        .thenThrow(new IllegalStateException("repair failed"));
    when(batchStore.cancelBatchChildren(second)).thenReturn(2);
    assertEquals(1, batchService.recoverStuckBatches());
    verify(batchStore).closeBatch(second);
    verify(batchStore).findCancelledOpenBatchIds(second, 100);
    verify(batchCompletionTransaction, times(3)).complete(any());
  }

  @ParameterizedTest
  @ValueSource(ints = {BatchEntity.OPEN_TOTAL_ITEMS, BatchEntity.ABANDONED_TOTAL_ITEMS})
  void progressHookOfAnOpenBatchSeesAnUnknownTotalAndCompletesNothing(int total) {
    when(classPolicy.isAllowed(Hooks.class.getName())).thenReturn(true);
    UUID id = UUID.randomUUID();
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, total, 2, 0)));
    JobPayload hook =
        JobPayloadFactory.fromLambda((SerializableConsumer<BatchContext>) Hooks::onProgress);

    assertFalse(batchService.afterChildCompletion(new BatchProgress(id, total, 2, 0, hook)));

    assertEquals(new BatchContext(id, BatchContext.UNKNOWN_TOTAL, 2, 0), Hooks.context);
    assertFalse(Hooks.context.isComplete());
    assertFalse(batchService.completeIfFinished(id));
    verifyNoInteractions(jobCrudStore, jobTerminalStore);
  }

  @Test
  void progressHookBindsContextBesideCapturedValueAndSupportsMethodReference() throws Exception {
    when(classPolicy.isAllowed(Hooks.class.getName())).thenReturn(true);
    BatchContext ctx = new BatchContext(UUID.randomUUID(), 3, 1, 0);
    Method execute =
        BatchService.class.getDeclaredMethod(
            "executeProgressHook", JobPayload.class, BatchContext.class);
    execute.setAccessible(true);
    long albumId = Long.parseLong("42");
    JobPayload indexed =
        JobPayloadFactory.fromLambda(
            (SerializableConsumer<BatchContext>) value -> Hooks.record(albumId, value));
    execute.invoke(batchService, indexed, ctx);
    assertEquals(albumId, Hooks.album);
    assertSame(ctx, Hooks.context);
    Hooks.context = null;
    execute.invoke(
        batchService,
        JobPayloadFactory.fromLambda((SerializableConsumer<BatchContext>) Hooks::onProgress),
        ctx);
    assertSame(ctx, Hooks.context);
    Hooks.context = null;
    execute.invoke(
        batchService,
        new JobPayload(
            Hooks.class.getName(),
            "onProgress",
            "(Lrun/ratchet/api/BatchContext;)V",
            true,
            List.of(),
            null),
        ctx);
    assertSame(ctx, Hooks.context);
  }

  private static final Instant FIXED_NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
  private static final long BATCH_AGE_MS = 1_234L;
  private static final Instant BATCH_CREATED = FIXED_NOW.minusMillis(BATCH_AGE_MS);

  @Mock private BatchStore batchStore;
  @Mock private JobCrudStore jobCrudStore;
  @Mock private JobBatchStatusStore jobBatchStatusStore;
  @Mock private JobTerminalStore jobTerminalStore;
  @Mock private MetricsCollector metricsCollector;
  @Mock private InternalEventPublisher eventPublisher;
  @Mock private DeadLetterService deadLetterService;
  @Mock private WorkflowScheduler workflowScheduler;
  @Mock private ClassPolicy classPolicy;
  @Mock private BeanResolver beanResolver;
  @Mock private TransactionSynchronizationRegistry txRegistry;
  @Spy private BatchCompletionTransaction batchCompletionTransaction;

  private BatchService batchService;

  private final JobStore store = mock(JobStore.class);
  private final WorkflowCompletionPlan undecided =
      new WorkflowCompletionPlan(
          List.of(),
          List.of(),
          false,
          new WorkflowCompletionPlan.UndecidedRoute("cannot decide", "missing class"));

  @BeforeEach
  void setUp() {
    lenient().when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);
    lenient()
        .when(workflowScheduler.planCompletion(any(), ArgumentMatchers.eq(false)))
        .thenReturn(WorkflowCompletionPlan.empty());
    lenient()
        .when(jobTerminalStore.commitCompletion(any()))
        .thenReturn(JobCompletionResult.joined(null));
    batchService =
        new BatchService(
            batchStore,
            jobCrudStore,
            jobBatchStatusStore,
            jobTerminalStore,
            metricsCollector,
            eventPublisher,
            deadLetterService,
            workflowScheduler,
            classPolicy,
            beanResolver,
            FIXED_CLOCK,
            new JakartaAfterCommitRegistrar(txRegistry),
            batchCompletionTransaction,
            null);
  }

  @Test
  void hookCachesAreScopedToTheBeanInstance() throws NoSuchFieldException {
    Field hookCache = BatchService.class.getDeclaredField("hookMethodCache");
    Field classCache = BatchService.class.getDeclaredField("classCache");

    assertFalse(Modifier.isStatic(hookCache.getModifiers()));
    assertFalse(Modifier.isStatic(classCache.getModifiers()));
  }

  private JobEntity finishedBatch(long graceSeconds) {
    var options =
        RatchetOptions.builder().execution(e -> e.missingTargetGraceSeconds(graceSeconds)).build();
    batchService.configureFold(null, options, null, null, store);
    UUID id = UUID.randomUUID();
    JobEntity parent = parent(id);
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 2, 2, 0)));
    // Each read copies the parent as it is now, as a store read would.
    when(jobCrudStore.findMetadataById(id))
        .thenAnswer(read -> Optional.of(JobMetadata.copyOf(parent)));
    when(workflowScheduler.planCompletion(any(JobEntity.class), ArgumentMatchers.eq(false)))
        .thenReturn(undecided);
    return parent;
  }

  @Test
  void batchWaitsWithoutExtendingGraceThenCommitsUndecidedRoute() {
    JobEntity parent = finishedBatch(5);
    UUID id = parent.getId();
    when(store.getDatabaseTime())
        .thenReturn(FIXED_NOW, FIXED_NOW.plusSeconds(4), FIXED_NOW.plusSeconds(5));
    when(store.markMissingTarget(id, FIXED_NOW)).thenReturn(true);
    doThrow(new IllegalStateException("metrics down"))
        .when(metricsCollector)
        .jobTargetMissing(id, JobType.BATCH);

    assertFalse(batchService.completeIfFinished(id));
    parent.setTargetMissingSince(FIXED_NOW);
    assertFalse(batchService.completeIfFinished(id));
    verify(store).markMissingTarget(ArgumentMatchers.eq(id), any());
    verify(metricsCollector, times(2)).jobTargetMissing(id, JobType.BATCH);
    verify(jobTerminalStore, never()).commitCompletion(any());
    verify(workflowScheduler, never()).publishCompletion(any());

    assertTrue(batchService.completeIfFinished(id));
    var planned = ArgumentCaptor.forClass(JobEntity.class);
    verify(workflowScheduler, times(3))
        .planCompletion(planned.capture(), ArgumentMatchers.eq(false));
    assertEquals(JobStatus.SUCCEEDED, planned.getValue().getStatus());
    verify(jobTerminalStore).commitCompletion(any());
    verify(workflowScheduler).publishCompletion(undecided);
  }

  @Test
  void disabledGraceCompletesImmediately() {
    JobEntity parent = finishedBatch(0);
    assertTrue(batchService.completeIfFinished(parent.getId()));
    verifyNoInteractions(store);
    verify(workflowScheduler).publishCompletion(undecided);
  }

  @Test
  void closedBatchDoesNotCountOrCommitMissingCode() {
    JobEntity parent = finishedBatch(5);
    when(store.getDatabaseTime()).thenReturn(FIXED_NOW);
    assertFalse(batchService.completeIfFinished(parent.getId()));
    verify(store).markMissingTarget(parent.getId(), FIXED_NOW);
    verifyNoInteractions(metricsCollector, jobTerminalStore);
  }

  @Test
  void completeIfFinishedCompletesParentThroughTransaction() {
    UUID id = UUID.randomUUID();
    JobEntity parent = parent(id);
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 2, 2, 0)));
    when(jobCrudStore.findMetadataById(id)).thenReturn(Optional.of(JobMetadata.copyOf(parent)));

    assertTrue(batchService.completeIfFinished(id));
    assertEquals(JobStatus.SUCCEEDED, plannedParent(parent.getId()).getStatus());
    verify(batchCompletionTransaction).complete(any());
    verify(jobTerminalStore).commitCompletion(any());
  }

  @Test
  void completeIfFinishedLeavesIncompleteBatchPending() {
    UUID id = UUID.randomUUID();
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 2, 1, 0)));

    assertFalse(batchService.completeIfFinished(id));
    verifyNoInteractions(jobCrudStore, jobTerminalStore);
  }

  @Test
  void completeIfFinishedReturnsFalseForMissingBatch() {
    assertFalse(batchService.completeIfFinished(UUID.randomUUID()));
    verifyNoInteractions(jobCrudStore, jobTerminalStore);
  }

  @Test
  void completeIfFinishedReturnsFalseForMissingParent() {
    UUID id = UUID.randomUUID();
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 1, 1, 0)));

    assertFalse(batchService.completeIfFinished(id));
    verifyNoInteractions(jobTerminalStore);
  }

  @Test
  void completeIfFinishedReturnsFalseWithoutBatchCapability() {
    BatchService withoutBatches =
        new BatchService(
            (BatchStore) null,
            jobCrudStore,
            jobBatchStatusStore,
            jobTerminalStore,
            metricsCollector,
            eventPublisher,
            deadLetterService,
            workflowScheduler,
            classPolicy,
            beanResolver,
            FIXED_CLOCK,
            new JakartaAfterCommitRegistrar(txRegistry),
            batchCompletionTransaction,
            null);

    assertFalse(withoutBatches.completeIfFinished(UUID.randomUUID()));
    withoutBatches.cancelBatch(parent(UUID.randomUUID()));
    assertEquals(0, withoutBatches.sweepCancelledBatch(UUID.randomUUID()));
    verifyNoInteractions(
        batchCompletionTransaction, jobCrudStore, jobTerminalStore, workflowScheduler);
  }

  @Test
  void recoverySweepDelegatesEachBatchToASeparateTransaction() throws NoSuchMethodException {
    Transactional sweep =
        BatchService.class.getMethod("recoverStuckBatches").getAnnotation(Transactional.class);
    Transactional unit =
        BatchCompletionTransaction.class
            .getMethod("complete", Supplier.class)
            .getAnnotation(Transactional.class);

    assertNotNull(sweep);
    assertNotNull(unit);
    assertEquals(Transactional.TxType.NOT_SUPPORTED, sweep.value());
    assertEquals(
        Transactional.TxType.NOT_SUPPORTED,
        BatchService.class
            .getMethod("completeIfFinished", UUID.class)
            .getAnnotation(Transactional.class)
            .value());
    assertEquals(Transactional.TxType.REQUIRES_NEW, unit.value());
  }

  @Test
  void emptyBatchCompletionUsesRequiredTransaction() throws NoSuchMethodException {
    Method completion =
        BatchService.class.getMethod("completeEmptyBatch", UUID.class, BatchEntity.class);
    Transactional transaction = completion.getAnnotation(Transactional.class);
    if (transaction == null) {
      transaction = BatchService.class.getAnnotation(Transactional.class);
    }
    assertNotNull(transaction);
    assertEquals(Transactional.TxType.REQUIRED, transaction.value());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void emptyBatchCompletesInCallerTransactionAndPublishesAfterCommit(boolean newWorkAvailable) {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    WorkflowCompletionPlan workflow =
        new WorkflowCompletionPlan(List.of(), List.of(), newWorkAvailable);
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(workflowScheduler.planCompletion(any(), ArgumentMatchers.eq(false))).thenReturn(workflow);

    assertEquals(
        newWorkAvailable, batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0)));

    ArgumentCaptor<JobCompletionPlan> plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(jobTerminalStore).commitCompletion(plan.capture());
    assertEquals(parentId, plan.getValue().jobId());
    assertEquals(JobStatus.PENDING, plan.getValue().expectedStatus());
    assertEquals(JobStatus.SUCCEEDED, plan.getValue().terminalStatus());
    assertEquals(
        new JobCompletionPlan.BatchCompletion(0, 0, 0, 0L), plan.getValue().completedBatch());
    assertEquals(JobStatus.SUCCEEDED, plannedParent(parent.getId()).getStatus());
    verify(workflowScheduler).publishCompletion(workflow);
    verifyNoInteractions(batchCompletionTransaction);
    verify(batchStore, never()).markBatchCompleteIfReady(any());

    verifyNoInteractions(eventPublisher, metricsCollector);

    endTransaction(Status.STATUS_COMMITTED);

    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, 0L);
    verify(metricsCollector).batchCompleted(0, 0, 0, 0L, 0L);
    InOrder events = inOrder(eventPublisher);
    events.verify(eventPublisher).publish(any(BatchCompletingEvent.class));
    events.verify(eventPublisher).publish(any(BatchCompletedEvent.class));
    ArgumentCaptor<JobCompletedEvent> completed = ArgumentCaptor.forClass(JobCompletedEvent.class);
    events.verify(eventPublisher).publish(completed.capture());
    assertEquals(parentId, completed.getValue().getJobId());
    assertEquals(0L, completed.getValue().getExecutionTimeMs());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 2})
  void durableParentStoresAndPublishesTheSameDuration(int total) {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    AfterCommitRegistrar registrar =
        action -> {
          action.run();
          return AfterCommitRegistrar.Result.REGISTERED;
        };
    DurableTerminalEvents durable =
        new DurableTerminalEvents(
            RatchetOptions.builder().events(e -> e.durable(true)).build(),
            mock(JobStore.class),
            FIXED_CLOCK,
            eventPublisher,
            registrar,
            null);
    batchService =
        new BatchService(
            batchStore,
            jobCrudStore,
            jobBatchStatusStore,
            jobTerminalStore,
            metricsCollector,
            eventPublisher,
            deadLetterService,
            workflowScheduler,
            classPolicy,
            beanResolver,
            FIXED_CLOCK,
            new JakartaAfterCommitRegistrar(txRegistry),
            batchCompletionTransaction,
            null,
            durable);
    UUID parentId = UUID.randomUUID();
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent(parentId))));
    if (total == 0) batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0));
    else {
      when(batchStore.findBatchById(parentId))
          .thenReturn(Optional.of(batch(parentId, total, total, 0)));
      batchService.afterChildCompletion(new BatchProgress(parentId, total, total, 0, null));
    }
    verifyNoInteractions(eventPublisher, metricsCollector);
    endTransaction(Status.STATUS_COMMITTED);
    ArgumentCaptor<JobCompletionPlan> plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(jobTerminalStore).commitCompletion(plan.capture());
    assertEquals(1, plan.getValue().outboxEvents().size());
    long duration = total == 0 ? 0L : BATCH_AGE_MS;
    assertEquals(duration, plan.getValue().outboxEvents().get(0).executionTimeMs());
    ArgumentCaptor<JobCompletedEvent> completed = ArgumentCaptor.forClass(JobCompletedEvent.class);
    verify(eventPublisher).publish(completed.capture());
    assertEquals(duration, completed.getValue().getExecutionTimeMs());
    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, duration);
    assertEquals(
        plan.getValue().outboxEvents().get(0).eventId(), completed.getValue().getEventId());
  }

  @Test
  void durableFailedParentPlansAndPublishesFailureAndDlqWithMatchingIds() {
    AfterCommitRegistrar registrar =
        action -> {
          action.run();
          return AfterCommitRegistrar.Result.REGISTERED;
        };
    DurableTerminalEvents durable =
        new DurableTerminalEvents(
            RatchetOptions.builder().events(e -> e.durable(true)).build(),
            mock(JobStore.class),
            FIXED_CLOCK,
            eventPublisher,
            registrar,
            null);
    batchService =
        new BatchService(
            batchStore,
            jobCrudStore,
            jobBatchStatusStore,
            jobTerminalStore,
            metricsCollector,
            eventPublisher,
            deadLetterService,
            workflowScheduler,
            classPolicy,
            beanResolver,
            FIXED_CLOCK,
            new JakartaAfterCommitRegistrar(txRegistry),
            batchCompletionTransaction,
            null,
            durable);
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 2, 1, 1)));
    when(deadLetterService.prepareDlqEvent(any(), any()))
        .thenAnswer(
            invocation ->
                new JobDlqEvent(
                    parentId,
                    parent.getBusinessKey(),
                    parent.getRecurringMasterId(),
                    parent.getPublicJobType(),
                    parent.getPriority(),
                    parent.getPickedBy(),
                    FIXED_NOW,
                    invocation.<JobEntity>getArgument(0).getLastError(),
                    0));
    doAnswer(
            invocation -> {
              PreparedDlqEvents prepared = invocation.getArgument(1);
              durable.publishNow(prepared.events());
              return null;
            })
        .when(deadLetterService)
        .recordPreparedDlqTransitionAfterCommit(any(), any());
    batchService.afterChildCompletion(new BatchProgress(parentId, 2, 1, 1, null));
    ArgumentCaptor<JobCompletionPlan> plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(jobTerminalStore).commitCompletion(plan.capture());
    assertEquals(2, plan.getValue().outboxEvents().size());
    ArgumentCaptor<JobFailedEvent> failed = ArgumentCaptor.forClass(JobFailedEvent.class);
    ArgumentCaptor<JobDlqEvent> dlq = ArgumentCaptor.forClass(JobDlqEvent.class);
    InOrder order = inOrder(eventPublisher);
    order.verify(eventPublisher).publish(any(BatchCompletingEvent.class));
    order.verify(eventPublisher).publish(any(BatchCompletedEvent.class));
    order.verify(eventPublisher).publish(failed.capture());
    order.verify(eventPublisher).publish(dlq.capture());
    assertEquals(plan.getValue().outboxEvents().get(0).eventId(), failed.getValue().getEventId());
    assertEquals(plan.getValue().outboxEvents().get(1).eventId(), dlq.getValue().getEventId());
  }

  @ParameterizedTest
  @CsvSource({"1234, 1234", "0, 0", "-5000, 0"})
  void completedBatchReportsTheTimeSinceItWasCreated(long ageMs, long expectedMs) {
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    // A negative age is a batch created by a node whose clock is ahead of this one.
    parent.setCreatedAt(FIXED_NOW.minusMillis(ageMs));
    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 2, 2, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));

    batchService.afterChildCompletion(new BatchProgress(parentId, 2, 2, 0, null));

    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, expectedMs);
    verify(metricsCollector).batchCompleted(2, 2, 0, expectedMs, 0L);
    assertEquals(expectedMs, publishedCompletion().getExecutionTimeMs());
  }

  @Test
  void onlyTheWinningCompletionReportsAfterRollbackAndRetry() {
    UUID id = UUID.randomUUID();
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 1, 1, 0)));
    when(jobCrudStore.findMetadataById(id)).thenReturn(Optional.of(JobMetadata.copyOf(parent(id))));
    when(jobTerminalStore.commitCompletion(any()))
        .thenReturn(
            JobCompletionResult.joined(null),
            JobCompletionResult.joined(null),
            JobCompletionResult.notCommitted());
    var progress = new BatchProgress(id, 1, 1, 0, null);
    batchService.afterChildCompletion(progress);
    endTransaction(Status.STATUS_ROLLEDBACK);
    verifyNoInteractions(metricsCollector);
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_NO_TRANSACTION);
    batchService.afterChildCompletion(progress);
    batchService.afterChildCompletion(progress);
    verify(metricsCollector).batchCompleted(1, 1, 0, BATCH_AGE_MS, 0L);
  }

  @Test
  void recoveredBatchReportsTheTimeSinceItWasCreated() {
    UUID parentId = UUID.randomUUID();
    when(batchStore.findRecoverableBatchIds(null, 100)).thenReturn(List.of(parentId));
    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 2, 2, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent(parentId))));

    assertEquals(1, batchService.recoverStuckBatches());

    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, BATCH_AGE_MS);
    verify(metricsCollector).batchCompleted(2, 2, 0, BATCH_AGE_MS, 0L);
    assertEquals(BATCH_AGE_MS, publishedCompletion().getExecutionTimeMs());
  }

  @Test
  void failedBatchIsNotCountedAsCompleted() {
    UUID parentId = UUID.randomUUID();
    var finished = batch(parentId, 2, 1, 1);
    finished.setChildRunTimeMs(456L);
    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(finished));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent(parentId))));

    batchService.afterChildCompletion(new BatchProgress(parentId, 2, 1, 1, null));

    verify(eventPublisher).publish(any(JobFailedEvent.class));
    verify(metricsCollector, never()).jobCompleted(any(), any(), anyLong());
    verify(metricsCollector).batchCompleted(2, 1, 1, BATCH_AGE_MS, 456L);
  }

  @Test
  void throwingMetricsCollectorDoesNotStopCompletionEvents() {
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 2, 2, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    doThrow(new IllegalStateException("registry closed"))
        .when(metricsCollector)
        .jobCompleted(any(), any(), anyLong());
    doThrow(new IllegalStateException("closed"))
        .when(metricsCollector)
        .batchCompleted(2, 2, 0, BATCH_AGE_MS, 0L);

    batchService.afterChildCompletion(new BatchProgress(parentId, 2, 2, 0, null));

    assertEquals(JobStatus.SUCCEEDED, plannedParent(parent.getId()).getStatus());
    assertEquals(BATCH_AGE_MS, publishedCompletion().getExecutionTimeMs());
  }

  private JobEntity plannedParent(UUID id) {
    var carrier = ArgumentCaptor.forClass(JobEntity.class);
    verify(workflowScheduler).planCompletion(carrier.capture(), ArgumentMatchers.eq(false));
    assertEquals(id, carrier.getValue().getId());
    return carrier.getValue();
  }

  private void endTransaction(int status) {
    ArgumentCaptor<Synchronization> callbacks = ArgumentCaptor.forClass(Synchronization.class);
    verify(txRegistry, atLeastOnce()).registerInterposedSynchronization(callbacks.capture());
    callbacks.getAllValues().forEach(callback -> callback.afterCompletion(status));
  }

  private JobCompletedEvent publishedCompletion() {
    ArgumentCaptor<JobCompletedEvent> completed = ArgumentCaptor.forClass(JobCompletedEvent.class);
    verify(eventPublisher).publish(completed.capture());
    return completed.getValue();
  }

  @ParameterizedTest
  @EnumSource(value = JobStatus.class, names = "PENDING", mode = EnumSource.Mode.EXCLUDE)
  void emptyBatchDoesNothingUnlessParentIsPending(JobStatus status) {
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    parent.setStatus(status);
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));

    assertFalse(batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0)));

    assertEquals(status, parent.getStatus());
    verifyNoInteractions(
        jobTerminalStore,
        batchStore,
        workflowScheduler,
        metricsCollector,
        eventPublisher,
        batchCompletionTransaction);
  }

  @Test
  void emptyBatchLostCompletionDoesNotPublishOrRecordMetrics() {
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(any())).thenReturn(JobCompletionResult.notCommitted());

    assertFalse(batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0)));

    assertEquals(JobStatus.PENDING, parent.getStatus());
    verifyNoInteractions(batchStore, metricsCollector, eventPublisher);
    verify(workflowScheduler, never()).publishCompletion(any());
  }

  @Test
  void emptyBatchRollbackSuppressesCompletionEvents() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    UUID parentId = UUID.randomUUID();
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent(parentId))));

    batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0));

    endTransaction(Status.STATUS_ROLLEDBACK);

    verifyNoInteractions(eventPublisher, metricsCollector);
  }

  @Test
  void batchCompletedByADurableStoreCommitIsCountedWhenTheCallerRollsBack() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    when(jobTerminalStore.commitCompletion(any())).thenReturn(JobCompletionResult.durable(null));
    UUID parentId = UUID.randomUUID();
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent(parentId))));

    batchService.completeEmptyBatch(parentId, batch(parentId, 0, 0, 0));
    endTransaction(Status.STATUS_ROLLEDBACK);

    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, 0L);
    verify(metricsCollector).batchCompleted(0, 0, 0, 0L, 0L);
    verifyNoInteractions(eventPublisher);
  }

  @Test
  void completedBatchEventUsesParentMetadata() {
    UUID parentId = UUID.randomUUID();

    BatchProgress progress = new BatchProgress(parentId, 3, 3, 0, null);
    JobEntity parent = new JobEntity();
    parent.setId(parentId);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(BATCH_CREATED);
    parent.setBusinessKey("invoice-run");
    parent.setPriority(JobPriority.HIGH);
    parent.setPickedBy("batch-node-1");

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 3, 3, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(progress);

    ArgumentCaptor<Object> event = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(3)).publish(event.capture());
    BatchCompletingEvent completingEvent =
        event.getAllValues().stream()
            .filter(BatchCompletingEvent.class::isInstance)
            .map(BatchCompletingEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(parentId, completingEvent.getJobId());
    assertEquals("invoice-run", completingEvent.getBusinessKey());
    assertEquals(JobType.BATCH, completingEvent.getJobType());
    assertEquals(JobPriority.HIGH, completingEvent.getPriority());
    assertEquals("batch-node-1", completingEvent.getNodeId());
    assertEquals(3, completingEvent.getTotalItems());
    assertEquals(3, completingEvent.getCompletedItems());
    assertEquals(0, completingEvent.getFailedItems());
    BatchCompletedEvent completedEvent =
        event.getAllValues().stream()
            .filter(BatchCompletedEvent.class::isInstance)
            .map(BatchCompletedEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(parentId, completedEvent.getJobId());
    assertEquals(3, completedEvent.getTotalItems());
    assertEquals(3, completedEvent.getCompletedItems());
    assertEquals(0, completedEvent.getFailedItems());
    JobCompletedEvent jobCompletedEvent =
        event.getAllValues().stream()
            .filter(JobCompletedEvent.class::isInstance)
            .map(JobCompletedEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(parentId, jobCompletedEvent.getJobId());
    verify(batchStore).findBatchById(parentId);
    verify(jobTerminalStore)
        .commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED
                        && plan.queueWaitMs() == null));
  }

  @Test
  void completedBatchReloadsCountersBeforeFinalizingParent() {
    UUID parentId = UUID.randomUUID();

    BatchProgress staleProgress = new BatchProgress(parentId, 3, 2, 0, null);
    BatchEntity currentBatch = batch(parentId, 3, 2, 1);
    JobEntity parent = new JobEntity();
    parent.setId(parentId);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(BATCH_CREATED);
    parent.setPriority(JobPriority.NORMAL);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(currentBatch));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(staleProgress);

    JobEntity failed = plannedParent(parentId);
    assertEquals(JobStatus.FAILED, failed.getStatus());
    verify(jobTerminalStore, never()).markJobSucceededMinimal(any(), any(), any(), any(), any());
    verify(jobTerminalStore)
        .commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED));

    ArgumentCaptor<Object> event = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(3)).publish(event.capture());
    BatchCompletingEvent completingEvent =
        event.getAllValues().stream()
            .filter(BatchCompletingEvent.class::isInstance)
            .map(BatchCompletingEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(3, completingEvent.getTotalItems());
    assertEquals(2, completingEvent.getCompletedItems());
    assertEquals(1, completingEvent.getFailedItems());
    JobFailedEvent failedEvent =
        event.getAllValues().stream()
            .filter(JobFailedEvent.class::isInstance)
            .map(JobFailedEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(parentId, failedEvent.getJobId());
    assertEquals("Batch completed with 1 failed children", failedEvent.getErrorMessage());
    assertEquals(0, failedEvent.getRetryAttempt());
    assertEquals("Batch completed with 1 failed children", failed.getLastError());
    assertEquals(0, failed.getAttempts());

    InOrder terminalOrder = inOrder(eventPublisher, deadLetterService);
    terminalOrder.verify(eventPublisher).publish(any(BatchCompletingEvent.class));
    terminalOrder.verify(eventPublisher).publish(any(BatchCompletedEvent.class));
    terminalOrder.verify(eventPublisher).publish(any(JobFailedEvent.class));
    terminalOrder.verify(deadLetterService).recordDlqTransition(failed, null);
  }

  @Test
  void completedBatchEventPublishesAfterCommit() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    UUID parentId = UUID.randomUUID();
    BatchProgress progress = new BatchProgress(parentId, 1, 1, 0, null);
    JobEntity parent = new JobEntity();
    parent.setId(parentId);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(BATCH_CREATED);
    parent.setPriority(JobPriority.NORMAL);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 1, 1, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(progress);

    verifyNoInteractions(eventPublisher, metricsCollector);

    endTransaction(Status.STATUS_COMMITTED);

    verify(metricsCollector).jobCompleted(parentId, JobType.BATCH, BATCH_AGE_MS);
    verify(metricsCollector).batchCompleted(1, 1, 0, BATCH_AGE_MS, 0L);
    verify(eventPublisher).publish(any(BatchCompletingEvent.class));
  }

  @Test
  void failedBatchDelegatesDlqOnlyAfterCommitAndAfterJobFailed() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 1, 0, 1)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(new BatchProgress(parentId, 1, 0, 1, null));

    verifyNoInteractions(metricsCollector);
    verify(eventPublisher, never()).publish(any());
    verify(deadLetterService, never()).recordDlqTransition(any(), any());

    endTransaction(Status.STATUS_COMMITTED);
    verify(metricsCollector).batchCompleted(1, 0, 1, BATCH_AGE_MS, 0L);

    JobEntity failed = plannedParent(parentId);
    InOrder terminalOrder = inOrder(eventPublisher, deadLetterService);
    terminalOrder.verify(eventPublisher).publish(any(BatchCompletingEvent.class));
    terminalOrder.verify(eventPublisher).publish(any(BatchCompletedEvent.class));
    terminalOrder.verify(eventPublisher).publish(any(JobFailedEvent.class));
    terminalOrder.verify(deadLetterService).recordDlqTransition(failed, null);
  }

  @Test
  void failedBatchRollbackSuppressesFailureAndDlqEvents() {
    when(txRegistry.getTransactionStatus()).thenReturn(Status.STATUS_ACTIVE);
    UUID parentId = UUID.randomUUID();
    JobEntity parent = parent(parentId);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 1, 0, 1)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(new BatchProgress(parentId, 1, 0, 1, null));

    verifyNoInteractions(metricsCollector);
    endTransaction(Status.STATUS_ROLLEDBACK);
    verifyNoInteractions(metricsCollector);

    verify(eventPublisher, never()).publish(any());
    verify(deadLetterService, never()).recordDlqTransition(any(), any());
  }

  @Test
  void completedBatchUsesFreshBatchSnapshotAfterReadinessRace() {
    UUID parentId = UUID.randomUUID();

    BatchProgress staleSuccessProgress = new BatchProgress(parentId, 3, 2, 0, null);
    BatchEntity freshCompletedBatch = batch(parentId, 3, 2, 1);
    JobEntity parent = parent(parentId);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(freshCompletedBatch));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED)))
        .thenReturn(JobCompletionResult.joined(null));

    batchService.afterChildCompletion(staleSuccessProgress);

    JobEntity failed = plannedParent(parentId);
    assertEquals(JobStatus.FAILED, failed.getStatus());
    verify(jobTerminalStore, never()).markJobSucceededMinimal(any(), any(), any(), any(), any());
    verify(jobTerminalStore)
        .commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.FAILED));

    ArgumentCaptor<Object> event = ArgumentCaptor.forClass(Object.class);
    verify(eventPublisher, times(3)).publish(event.capture());
    BatchCompletingEvent completingEvent =
        event.getAllValues().stream()
            .filter(BatchCompletingEvent.class::isInstance)
            .map(BatchCompletingEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(3, completingEvent.getTotalItems());
    assertEquals(2, completingEvent.getCompletedItems());
    assertEquals(1, completingEvent.getFailedItems());
    verify(deadLetterService).recordDlqTransition(failed, null);
  }

  @Test
  void completedBatchDoesNotFinalizeOrPublishWhenSyntheticPickupLosesRace() {
    when(jobTerminalStore.commitCompletion(any())).thenReturn(JobCompletionResult.notCommitted());
    UUID parentId = UUID.randomUUID();

    BatchProgress progress = new BatchProgress(parentId, 1, 1, 0, null);
    JobEntity parent = new JobEntity();
    parent.setId(parentId);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(BATCH_CREATED);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 1, 1, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));

    batchService.afterChildCompletion(progress);

    verify(jobTerminalStore, never()).markJobSucceededMinimal(any(), any(), any(), any(), any());
    verify(jobTerminalStore, never()).markJobFailedTerminal(any(), any(), anyInt(), isNull());
    verifyNoInteractions(metricsCollector);
    verify(eventPublisher, never()).publish(any());
    verify(deadLetterService, never()).recordDlqTransition(any(), any());
    verify(batchStore).findBatchById(parentId);
  }

  @Test
  void completedBatchResetsSyntheticPickupWhenTerminalTransitionDoesNotApply() {
    when(jobTerminalStore.commitCompletion(any())).thenReturn(JobCompletionResult.notCommitted());
    UUID parentId = UUID.randomUUID();

    BatchProgress progress = new BatchProgress(parentId, 1, 1, 0, null);
    JobEntity parent = new JobEntity();
    parent.setId(parentId);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(BATCH_CREATED);

    when(batchStore.findBatchById(parentId)).thenReturn(Optional.of(batch(parentId, 1, 1, 0)));
    when(jobCrudStore.findMetadataById(parentId))
        .thenReturn(Optional.of(JobMetadata.copyOf(parent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && parentId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED)))
        .thenReturn(JobCompletionResult.notCommitted());

    batchService.afterChildCompletion(progress);

    assertEquals(JobStatus.PENDING, parent.getStatus());
    verify(jobBatchStatusStore, never())
        .resetRunningJob(parentId, DefaultBatchBuilder.BATCH_LIFECYCLE_NODE_ID, 0L);
    verifyNoInteractions(metricsCollector);
    verify(eventPublisher, never()).publish(any());
  }

  @Test
  void recoveryCompletesEachFinishedBatchInItsOwnTransaction() {
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    when(batchStore.findRecoverableBatchIds(null, 100)).thenReturn(List.of(first, second));
    for (UUID id : List.of(first, second)) {
      when(batchStore.findBatchById(id)).thenReturn(Optional.of(batch(id, 1, 1, 0)));
      when(jobCrudStore.findMetadataById(id))
          .thenReturn(Optional.of(JobMetadata.copyOf(parent(id))));
    }

    assertEquals(2, batchService.recoverStuckBatches());

    InOrder order = inOrder(batchCompletionTransaction, batchStore, jobCrudStore, jobTerminalStore);
    for (UUID id : List.of(first, second)) {
      order.verify(batchCompletionTransaction).complete(any());
      order.verify(batchStore).findBatchById(id);
      order.verify(jobCrudStore).findMetadataById(id);
      order
          .verify(jobTerminalStore)
          .commitCompletion(ArgumentMatchers.argThat(plan -> id.equals(plan.jobId())));
    }
    verify(jobCrudStore, never()).findById(any());
    verify(jobCrudStore, never()).findByIds(any());
  }

  @Test
  void leaseLossStopsBeforeTheNextPageAndAllLaterScans() {
    var leases = mock(SingletonLeaseService.class);
    batchService.configureSubmissionLeases(leases, id -> false);
    BooleanSupplier held = mock(BooleanSupplier.class);
    when(held.getAsBoolean()).thenReturn(true, true, false);
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    when(batchStore.findCancelledOpenBatchIds(null, 100)).thenReturn(List.of(first));
    when(batchStore.findCancelledOpenBatchIds(first, 100)).thenReturn(List.of(second));

    assertEquals(0, batchService.recoverStuckBatches(held));

    InOrder order = inOrder(held, batchStore, jobCrudStore);
    for (UUID cursor : new UUID[] {null, first}) {
      order.verify(held).getAsBoolean();
      order.verify(batchStore).findCancelledOpenBatchIds(cursor, 100);
      order.verify(jobCrudStore).findMetadataById(cursor == null ? first : second);
    }
    order.verify(held).getAsBoolean();
    order.verifyNoMoreInteractions();
    verifyNoInteractions(leases);
  }

  @Test
  void recoveryDecidesAgainAfterAConditionCouldNotBeRead() {
    UUID batchId = new UUID(0L, 203L);
    BatchEntity batch = batch(batchId, 1, 1, 0);
    when(batchStore.findRecoverableBatchIds(null, 100)).thenReturn(List.of(batchId));
    when(batchStore.findBatchById(batchId)).thenReturn(Optional.of(batch));
    when(jobCrudStore.findMetadataById(batchId))
        .thenAnswer(call -> Optional.of(JobMetadata.copyOf(parent(batchId))));
    var planned = workflowScheduler.planCompletion(parent(batchId), false);
    when(workflowScheduler.planCompletion(any(), ArgumentMatchers.eq(false)))
        .thenThrow(new RatchetTransientStoreException("read failed"))
        .thenReturn(planned);
    lenient()
        .when(jobTerminalStore.commitCompletion(any()))
        .thenReturn(JobCompletionResult.joined(null));

    assertEquals(0, batchService.recoverStuckBatches());
    verify(jobTerminalStore, never()).commitCompletion(any());

    assertEquals(1, batchService.recoverStuckBatches());
    verify(jobTerminalStore).commitCompletion(any());
  }

  @Test
  void recoveryPagesPastUnreadableAndFailingFinishedBatches() {
    UUID failingId = new UUID(0L, 201L);
    UUID succeedingId = new UUID(0L, 202L);
    BatchEntity failingBatch = batch(failingId, 1, 1, 0);
    BatchEntity succeedingBatch = batch(succeedingId, 1, 1, 0);
    JobEntity failingParent = parent(failingId);
    JobEntity succeedingParent = parent(succeedingId);

    UUID unreadable = UUID.randomUUID();
    when(batchStore.findRecoverableBatchIds(null, 100)).thenReturn(List.of(unreadable, failingId));
    when(batchStore.findRecoverableBatchIds(failingId, 100)).thenReturn(List.of(succeedingId));
    when(batchStore.findBatchById(unreadable)).thenThrow(new IllegalStateException("read failed"));
    when(batchStore.findBatchById(failingId)).thenReturn(Optional.of(failingBatch));
    when(batchStore.findBatchById(succeedingId)).thenReturn(Optional.of(succeedingBatch));
    when(jobCrudStore.findMetadataById(failingId))
        .thenReturn(Optional.of(JobMetadata.copyOf(failingParent)));
    when(jobCrudStore.findMetadataById(succeedingId))
        .thenReturn(Optional.of(JobMetadata.copyOf(succeedingParent)));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && failingId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED)))
        .thenThrow(new IllegalStateException("store down"));
    when(jobTerminalStore.commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && succeedingId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED)))
        .thenReturn(JobCompletionResult.joined(null));

    assertEquals(1, batchService.recoverStuckBatches());
    verify(batchStore).findBatchById(unreadable);
    verify(batchStore).findRecoverableBatchIds(succeedingId, 100);

    verify(jobTerminalStore)
        .commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && failingId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED));
    verify(jobTerminalStore)
        .commitCompletion(
            ArgumentMatchers.argThat(
                plan ->
                    plan != null
                        && succeedingId.equals(plan.jobId())
                        && plan.terminalStatus() == JobStatus.SUCCEEDED));
  }

  private static BatchEntity batch(UUID id, int total, int completed, int failed) {
    BatchEntity batch = new BatchEntity();
    batch.setId(id);
    batch.setTotalItems(total);
    batch.setCompletedItems(completed);
    batch.setFailedItems(failed);
    return batch;
  }

  private static JobEntity parent(UUID id) {
    JobEntity parent = new JobEntity();
    parent.setId(id);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setPriority(JobPriority.NORMAL);
    parent.setCreatedAt(BATCH_CREATED);
    return parent;
  }

  @Test
  void withoutALockStoreRecoveryLeavesOpenBatchesAlone() {
    var leases = mock(SingletonLeaseService.class);
    var cancellation = mock(SystemJobCancellation.class);
    batchService.configureSubmissionLeases(leases, cancellation::cancel);
    assertNull(batchService.leaseSubmission(UUID.randomUUID()));
    assertEquals(0, batchService.recoverStuckBatches());
    verify(batchStore, never()).findUnsealedBatchIds(any(), anyInt());
    verify(batchStore, never()).closeOpenBatch(any());
    verifyNoInteractions(cancellation);
  }

  @Test
  void recoveryClosesThenReleasesBeforeCancelingAndSkipsAConcurrentSeal() {
    var leases = mock(SingletonLeaseService.class);
    var cancellation = mock(SystemJobCancellation.class);
    batchService.configureSubmissionLeases(leases, cancellation::cancel);
    when(leases.hasLockStore()).thenReturn(true);
    UUID open = UUID.randomUUID();
    UUID sealed = UUID.randomUUID();
    var locks = mock(LockStore.class);
    when(batchStore.findUnsealedBatchIds(null, 100)).thenReturn(List.of(open, sealed));
    for (UUID id : List.of(open, sealed)) {
      when(batchStore.findBatchById(id))
          .thenReturn(Optional.of(batch(id, BatchEntity.OPEN_TOTAL_ITEMS, 1, 0)));
    }
    when(leases.tryAcquireUnique("batch-submit-" + open, SubmissionLease.TTL))
        .thenReturn(Optional.of(new SingletonLease(locks, "open", "recovery-1")));
    when(leases.tryAcquireUnique("batch-submit-" + sealed, SubmissionLease.TTL))
        .thenReturn(Optional.of(new SingletonLease(locks, "sealed", "recovery-2")));
    when(batchStore.closeOpenBatch(open)).thenReturn(true);
    when(cancellation.cancel(open)).thenReturn(true);

    assertEquals(1, batchService.recoverStuckBatches());
    var order = inOrder(batchStore, locks, cancellation);
    order.verify(batchStore).closeOpenBatch(open);
    order.verify(locks).unlock("open", "recovery-1");
    order.verify(cancellation).cancel(open);
    verify(batchStore).closeOpenBatch(sealed);
    verify(locks).unlock("sealed", "recovery-2");
    verify(cancellation, never()).cancel(sealed);
  }

  @Test
  void recoveryPagesPastLiveAndFailingSubmissionsAndResumesAbandonedOnes() {
    var leases = mock(SingletonLeaseService.class);
    var cancellation = mock(SystemJobCancellation.class);
    batchService.configureSubmissionLeases(leases, cancellation::cancel);
    when(leases.hasLockStore()).thenReturn(true);
    UUID live = UUID.randomUUID();
    UUID broken = UUID.randomUUID();
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    when(batchStore.findUnsealedBatchIds(null, 100)).thenReturn(List.of(first, live));
    when(batchStore.findUnsealedBatchIds(live, 100)).thenReturn(List.of(broken));
    when(batchStore.findUnsealedBatchIds(broken, 100)).thenReturn(List.of(second));
    when(batchStore.findBatchById(live))
        .thenReturn(Optional.of(batch(live, BatchEntity.OPEN_TOTAL_ITEMS, 0, 0)));
    when(batchStore.findBatchById(broken)).thenThrow(new IllegalStateException("read failed"));
    for (UUID id : List.of(first, second)) {
      when(batchStore.findBatchById(id))
          .thenReturn(Optional.of(batch(id, BatchEntity.ABANDONED_TOTAL_ITEMS, 0, 0)));
      when(cancellation.cancel(id)).thenReturn(true);
    }

    assertEquals(2, batchService.recoverStuckBatches());
    verify(batchStore).findUnsealedBatchIds(second, 100);
    for (UUID id : List.of(first, live, broken, second)) verify(batchStore).findBatchById(id);
    verify(leases).tryAcquireUnique("batch-submit-" + live, SubmissionLease.TTL);
    verify(leases, times(1)).tryAcquireUnique(any(), any());
    verify(batchStore, never()).closeOpenBatch(any());
    verify(cancellation, never()).cancel(live);
    verify(cancellation).cancel(first);
    verify(cancellation).cancel(second);
  }
}
