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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** A streaming batch stays open until its submission has written every item. */
class DefaultJobCreationServiceOpenBatchTest {

  private UUID batchId;
  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final JobStore store = mock(JobStore.class);
  private final BatchStore batchStore = mock(BatchStore.class);
  private final BatchService batchService = mock(BatchService.class);
  private final JobWakeupService wakeupService = mock(JobWakeupService.class);
  private final SystemJobCancellation cancellation = mock(SystemJobCancellation.class);
  private final List<Runnable> afterCommit = new ArrayList<>();
  private final List<Integer> totalsWhenSaved = new ArrayList<>();
  private final List<Integer> totalsWhenCompletedEmpty = new ArrayList<>();
  private DefaultJobCreationService service;

  public static void consume(String item) {}

  @BeforeEach
  void setUp() {
    when(store.capability(any())).thenReturn(Optional.empty());
    service = newService();
    when(store.create(any()))
        .thenAnswer(
            invocation -> {
              JobEntity job = invocation.getArgument(0);
              if (job.getJobType() == JobExecutionType.BATCH_PARENT) {
                batchId = job.getId();
              }
              return job;
            });
    when(store.getJobStatus(any())).thenReturn(JobStatus.PENDING);
    when(batchStore.saveBatch(any()))
        .thenAnswer(
            invocation -> {
              BatchEntity batch = invocation.getArgument(0);
              totalsWhenSaved.add(batch.getTotalItems());
              return batch;
            });
    when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(true);
    when(batchService.completeEmptyBatch(any(), any()))
        .thenAnswer(
            invocation -> {
              BatchEntity batch = invocation.getArgument(1);
              totalsWhenCompletedEmpty.add(batch.getTotalItems());
              return false;
            });
  }

  private DefaultJobCreationService newService() {
    var created =
        new DefaultJobCreationService(
            batchService,
            store,
            store,
            batchStore,
            store,
            conditions,
            null,
            wakeupService,
            null,
            new DefaultJobInvocationResolver(),
            new JobPayloadInputValidator(),
            null,
            null,
            null,
            null,
            null,
            null,
            Clock.systemUTC(),
            true,
            null,
            null,
            action -> {
              afterCommit.add(action);
              return AfterCommitRegistrar.Result.REGISTERED;
            },
            null);
    created.configureCancellation(mock(WorkflowScheduler.class), cancellation::cancel);
    return created;
  }

  private DefaultStreamingBatchBuilder<String> batchOf(Stream<String> items) {
    var builder = new DefaultStreamingBatchBuilder<String>("open", service);
    builder.fromStream(items);
    builder.withChunkSize(2);
    builder.process(DefaultJobCreationServiceOpenBatchTest::consume);
    return builder;
  }

  private static BatchEntity counted(int total, int completed, int failed) {
    BatchEntity batch = new BatchEntity();
    batch.setTotalItems(total);
    batch.setCompletedItems(completed);
    batch.setFailedItems(failed);
    return batch;
  }

  @Test
  void theBatchIsSavedOpenAndSealedWithTheExactTotal() {
    var handle = service.submit(batchOf(Stream.of("a", "b", "c")));
    assertEquals(batchId, handle.id());

    assertEquals(List.of(BatchEntity.OPEN_TOTAL_ITEMS), totalsWhenSaved);
    InOrder order = inOrder(batchStore, store);
    order.verify(batchStore).saveBatch(any());
    order.verify(store, times(2)).bulkInsert(any());
    order.verify(batchStore).updateBatchTotalItems(batchId, 3);
    verifyNoInteractions(cancellation);
  }

  @Test
  void theCompletionCheckRunsAfterTheCommitAndWakesForNewWork() {
    when(batchService.completeIfFinished(any())).thenReturn(true);

    service.submit(batchOf(Stream.of("a", "b", "c")));

    verify(batchService, never()).completeIfFinished(any());
    assertEquals(1, afterCommit.size());
    afterCommit.get(0).run();
    verify(batchService).completeIfFinished(batchId);
    verify(wakeupService).notify(JobPriority.NORMAL, true, null);
  }

  @Test
  void aFailedCompletionCheckIsLeftToRecovery() {
    when(batchService.completeIfFinished(any())).thenThrow(new IllegalStateException("down"));

    service.submit(batchOf(Stream.of("a")));

    afterCommit.get(0).run();
    verify(wakeupService, never()).notify(any(), eq(true), any());
    verifyNoInteractions(cancellation);
  }

  @Test
  void aTransactionalStoreNeedsNoCompletionCheckAndNoCleanUp() {
    when(store.capability(TransactionalCompletionStore.class))
        .thenReturn(Optional.of(mock(TransactionalCompletionStore.class)));
    service = newService();

    service.submit(batchOf(Stream.of("a", "b", "c")));
    assertEquals(List.of(), afterCommit);

    IllegalStateException broken = new IllegalStateException("source failed");
    assertSame(
        broken,
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(failingAfter(2, broken)))));
    verifyNoInteractions(cancellation);
    assertEquals(0, broken.getSuppressed().length);
    verify(batchService, never()).leaseSubmission(any());
  }

  @Test
  void anEmptyStreamCompletesWithATotalOfZero() {
    service.submit(batchOf(Stream.empty()));

    verify(batchStore).updateBatchTotalItems(batchId, 0);
    assertEquals(List.of(0), totalsWhenCompletedEmpty);
    verifyNoInteractions(cancellation);
  }

  @Test
  void aLostSealIsAnErrorAndCancelsTheBatch() {
    when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(false);
    when(batchStore.findBatchById(any()))
        .thenReturn(Optional.of(counted(BatchEntity.OPEN_TOTAL_ITEMS, 3, 0)));

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(Stream.of("a", "b", "c"))));

    assertTrue(thrown.getMessage().contains(batchId.toString()), thrown.getMessage());
    verify(cancellation).cancel(batchId);
    assertEquals(List.of(), afterCommit);
  }

  @Test
  void aStreamThatFailsPartWayCancelsTheBatchAndKeepsItsOwnError() {
    IllegalStateException broken = new IllegalStateException("source failed");
    IllegalStateException cleanUp = new IllegalStateException("cancel failed");
    when(batchStore.findBatchById(any())).thenThrow(new IllegalStateException("read failed"));
    when(cancellation.cancel(any())).thenThrow(cleanUp);

    assertSame(
        broken,
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(failingAfter(2, broken)))));

    verify(cancellation).cancel(batchId);
    assertEquals(List.of(cleanUp), List.of(broken.getSuppressed()));
    verify(batchStore, never()).updateBatchTotalItems(any(), anyInt());
  }

  @Test
  void aStreamThatFailsAfterSomeoneElseCancelledAlsoCancelsLateItems() {
    IllegalStateException broken = new IllegalStateException("source failed");
    when(store.getJobStatus(any())).thenReturn(JobStatus.PENDING, JobStatus.CANCELED);

    assertSame(
        broken,
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(failingAfter(2, broken)))));

    verify(cancellation).cancel(batchId);
    verify(batchService).cancelBatch(argThat(parent -> batchId.equals(parent.getId())));
  }

  @Test
  void aCheckedExceptionFromTheStreamAlsoCancelsTheBatch() {
    IOException broken = new IOException("file went away");

    assertSame(
        broken,
        assertThrows(IOException.class, () -> service.submit(batchOf(failingAfter(2, broken)))));

    verify(cancellation).cancel(batchId);
  }

  @Test
  void aFailureWhileTheBatchRowIsSavedCancelsTheParent() {
    IllegalStateException broken = new IllegalStateException("batch row failed");
    doThrow(broken).when(batchStore).saveBatch(any());

    assertSame(
        broken,
        assertThrows(IllegalStateException.class, () -> service.submit(batchOf(Stream.of("a")))));

    verify(cancellation).cancel(batchId);
  }

  @Test
  void aCloseFailureCancelsABatchThatIsStillRunning() {
    IllegalStateException broken = new IllegalStateException("close failed");
    when(batchStore.findBatchById(any())).thenReturn(Optional.of(counted(3, 2, 0)));

    assertSame(broken, submitWithBrokenClose(broken));

    verify(batchStore).updateBatchTotalItems(batchId, 3);
    verify(cancellation).cancel(batchId);
    verify(batchService, never()).completeIfFinished(any());
  }

  @Test
  void aCloseFailureKeepsABatchWhoseItemsHaveAllFinished() {
    IllegalStateException broken = new IllegalStateException("close failed");
    when(batchStore.findBatchById(any())).thenReturn(Optional.of(counted(3, 2, 1)));

    assertSame(broken, submitWithBrokenClose(broken));

    verify(batchService).completeIfFinished(batchId);
    verifyNoInteractions(cancellation);
  }

  @Test
  void aCloseFailureNeverCancelsTheBatchOfAnEarlierSubmission() {
    UUID earlier = UUID.randomUUID();
    when(store.findOriginalJobIdByIdempotencyKey("key")).thenReturn(Optional.of(earlier));
    IllegalStateException broken = new IllegalStateException("close failed");
    var builder =
        batchOf(
            Stream.of("a")
                .onClose(
                    () -> {
                      throw broken;
                    }));
    builder.withIdempotencyKey("key");

    assertSame(broken, assertThrows(IllegalStateException.class, () -> service.submit(builder)));

    verifyNoInteractions(cancellation, batchStore);
    verify(batchService, never()).leaseSubmission(any());
  }

  @Test
  void aCancelledParentStopsTheStreamAndLateItemsAreCancelled() {
    List<String> read = new ArrayList<>();
    when(store.getJobStatus(any())).thenReturn(JobStatus.PENDING, JobStatus.CANCELED);

    var handle =
        service.submit(batchOf(Stream.of("a", "b", "c", "d", "e", "f", "g").peek(read::add)));

    assertEquals(batchId, handle.id());
    verify(store, times(1)).bulkInsert(any());
    assertTrue(read.size() <= 4, "read on after the cancel: " + read);
    verify(batchStore).updateBatchTotalItems(batchId, 2);
    verify(batchService).cancelBatch(argThat(parent -> batchId.equals(parent.getId())));
    assertEquals(List.of(), afterCommit);
    verifyNoInteractions(cancellation);
  }

  private Throwable submitWithBrokenClose(RuntimeException broken) {
    return assertThrows(
        RuntimeException.class,
        () ->
            service.submit(
                batchOf(
                    Stream.of("a", "b", "c")
                        .onClose(
                            () -> {
                              throw broken;
                            }))));
  }

  private static Stream<String> failingAfter(int items, Throwable failure) {
    return Stream.iterate(1, i -> i + 1)
        .map(
            i -> {
              if (i > items) {
                DefaultJobCreationServiceOpenBatchTest.<RuntimeException>sneak(failure);
              }
              return "item-" + i;
            });
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> void sneak(Throwable failure) throws E {
    throw (E) failure;
  }

  private LockStore leaseTheSubmission() {
    LockStore locks = mock(LockStore.class);
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .scheduleWithFixedDelay(any(), anyLong(), anyLong(), any());
    when(batchService.leaseSubmission(any()))
        .thenAnswer(
            invocation ->
                new SubmissionLease(
                    invocation.getArgument(0),
                    new SingletonLease(locks, "lease", "owner"),
                    executor));
    return locks;
  }

  @Test
  void leaseCoversTheBatchRowThroughTheSeal() {
    LockStore locks = leaseTheSubmission();
    service.submit(batchOf(Stream.of("a")));
    var order = inOrder(store, batchService, batchStore, locks);
    order.verify(batchService).leaseSubmission(batchId);
    order.verify(store).create(any());
    order.verify(batchStore).saveBatch(any());
    order.verify(batchStore).updateBatchTotalItems(batchId, 1);
    order.verify(locks).unlock("lease", "owner");
  }

  @Test
  void leaseClosesAfterCleanupAndCannotHideTheStreamFailure() {
    LockStore locks = leaseTheSubmission();
    doThrow(new IllegalStateException("close")).when(locks).unlock(any(), any());
    var broken = new IllegalStateException("source");
    assertSame(
        broken,
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(failingAfter(2, broken)))));
    var order = inOrder(cancellation, locks);
    order.verify(cancellation).cancel(batchId);
    order.verify(locks).unlock("lease", "owner");
  }

  @Test
  void outOfMemoryStillReleasesTheLease() {
    LockStore locks = leaseTheSubmission();
    var failure = new OutOfMemoryError();
    assertSame(
        failure,
        assertThrows(
            OutOfMemoryError.class, () -> service.submit(batchOf(failingAfter(2, failure)))));
    verify(locks).unlock("lease", "owner");
  }

  @Test
  void unavailableLeaseLeavesNothingToCancel() {
    when(batchService.leaseSubmission(any())).thenThrow(new IllegalStateException("busy"));
    assertThrows(IllegalStateException.class, () -> service.submit(batchOf(Stream.of("a"))));
    verify(store, never()).create(any());
    verifyNoInteractions(batchStore, cancellation);
    verify(batchService, never()).cancelBatch(any());
  }

  public static void callback() {}

  @Test
  void theLeaseCoversTheOpenBatchAndItsCallbacksBeforeTheFirstChunk() {
    LockStore locks = leaseTheSubmission();
    when(batchStore.createBatch(any())).thenReturn(true);
    var builder = batchOf(Stream.of("a"));
    builder.thenOnBatchSuccess(DefaultJobCreationServiceOpenBatchTest::callback);
    builder.thenOnBatchFailure(DefaultJobCreationServiceOpenBatchTest::callback);

    UUID id = service.submit(builder).id();

    var capture = ArgumentCaptor.forClass(BatchCreation.class);
    var order = inOrder(batchService, batchStore, store, locks);
    order.verify(batchService).leaseSubmission(id);
    order.verify(batchStore).createBatch(capture.capture());
    order.verify(store).bulkInsert(any());
    order.verify(batchStore).updateBatchTotalItems(id, 1);
    order.verify(locks).unlock("lease", "owner");
    var creation = capture.getValue();
    assertEquals(id, creation.parent().getId());
    assertEquals(id, creation.batch().getId());
    assertEquals(BatchEntity.OPEN_TOTAL_ITEMS, creation.batch().getTotalItems());
    assertTrue(creation.children().isEmpty());
    assertEquals(2, creation.callbacks().size());
    assertEquals(2, creation.conditions().size());
    assertEquals(ConditionType.BATCH_SUCCESS, creation.conditions().get(0).getConditionType());
    assertEquals(ConditionType.BATCH_FAILURE, creation.conditions().get(1).getConditionType());
    for (int i = 0; i < 2; i++) {
      var callback = creation.callbacks().get(i);
      var condition = creation.conditions().get(i);
      assertEquals(id, callback.getDependsOn());
      assertEquals(id, condition.getParentJobId());
      assertEquals(callback.getId(), condition.getChildJobId());
      assertEquals(i, condition.getDefinitionOrder());
    }
    verify(store, never()).create(any());
    verify(batchStore, never()).saveBatch(any());
    verify(conditions, never()).saveCondition(any());
  }

  @Test
  void aLaterChunkFailureCancelsTheAtomicallyStoredParent() {
    when(batchStore.createBatch(any())).thenReturn(true);
    var failure = new IllegalStateException("second chunk");
    doNothing().doThrow(failure).when(store).bulkInsert(any());
    var builder = batchOf(Stream.of("a", "b", "c"));

    assertSame(failure, assertThrows(IllegalStateException.class, () -> service.submit(builder)));

    var capture = ArgumentCaptor.forClass(BatchCreation.class);
    verify(batchStore).createBatch(capture.capture());
    verify(store, times(2)).bulkInsert(any());
    verify(cancellation).cancel(capture.getValue().parent().getId());
  }

  @Test
  void aFailedAtomicWriteReleasesTheLeaseWithoutCancelingAnything() {
    LockStore locks = leaseTheSubmission();
    var failure = new IllegalStateException("write");
    when(batchStore.createBatch(any())).thenThrow(failure);

    assertSame(
        failure,
        assertThrows(IllegalStateException.class, () -> service.submit(batchOf(Stream.of("a")))));

    verifyNoInteractions(cancellation);
    verify(batchService, never()).cancelBatch(any());
    verify(locks).unlock("lease", "owner");
  }

  @Test
  void aLostKeyRaceReleasesTheLeaseAndReturnsTheOriginalWithoutCanceling() {
    LockStore locks = leaseTheSubmission();
    UUID original = UUID.randomUUID();
    var builder = batchOf(Stream.of("a"));
    builder.withIdempotencyKey("key");
    when(store.findOriginalJobIdByIdempotencyKey("key"))
        .thenReturn(Optional.empty(), Optional.of(original));
    when(batchStore.createBatch(any())).thenThrow(new DuplicateIdempotencyKeyException("key"));

    assertEquals(original, service.submit(builder).id());

    verifyNoInteractions(cancellation);
    verify(batchService, never()).cancelBatch(any());
    verify(locks).unlock("lease", "owner");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void abandonedSubmissionCancelsLateWritesWhetherOrNotRecoveryCanceledTheParent(boolean canceled) {
    when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(false);
    when(batchStore.findBatchById(any()))
        .thenReturn(Optional.of(counted(BatchEntity.ABANDONED_TOTAL_ITEMS, 1, 0)));
    when(cancellation.cancel(any())).thenReturn(!canceled);
    if (canceled) when(store.getJobStatus(any())).thenReturn(JobStatus.PENDING, JobStatus.CANCELED);
    var error =
        assertThrows(
            IllegalStateException.class, () -> service.submit(batchOf(Stream.of("a", "b", "c"))));
    assertTrue(error.getMessage().contains("5 minutes"));
    assertTrue(error.getMessage().contains("as a new batch"));
    verify(cancellation).cancel(batchId);
    if (canceled)
      verify(batchService).cancelBatch(argThat(parent -> batchId.equals(parent.getId())));
  }
}
