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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.WorkflowConditionStore;

class DefaultJobCreationServiceAtomicBatchTest {

  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final JobStore store = mock(JobStore.class);
  private final BatchStore batchStore = mock(BatchStore.class);
  private final BatchService batchService = mock(BatchService.class);
  private final JobWakeupService wakeupService = mock(JobWakeupService.class);
  private final SystemJobCancellation cancellation = mock(SystemJobCancellation.class);
  private final List<Runnable> afterCommit = new ArrayList<>();
  private DefaultJobCreationService service;

  public static void consume(String item) {}

  public static void callback() {}

  @BeforeEach
  void setUp() {
    when(store.capability(any())).thenReturn(Optional.empty());
    when(batchStore.createBatch(any())).thenReturn(true);
    service = newService();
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

  private DefaultBatchBuilder batch() {
    var builder = new DefaultBatchBuilder("batch", service);
    builder.forEach(List.of("one", "two"), DefaultJobCreationServiceAtomicBatchTest::consume);
    builder.thenOnBatchFailure(DefaultJobCreationServiceAtomicBatchTest::callback);
    builder.thenOnBatchSuccess(DefaultJobCreationServiceAtomicBatchTest::callback);
    return builder;
  }

  @Test
  void oneWriteIncludesTheExactTotalOrderedCallbacksAndEveryChild() {
    UUID id = service.submit(batch()).id();

    var capture = ArgumentCaptor.forClass(BatchCreation.class);
    verify(batchStore).createBatch(capture.capture());
    var creation = capture.getValue();
    assertNotNull(id);
    assertEquals(id, creation.parent().getId());
    assertEquals(id, creation.batch().getId());
    assertEquals(2, creation.batch().getTotalItems());
    assertEquals(2, creation.children().size());
    for (var child : creation.children()) {
      assertEquals(id, child.getDependsOn());
    }
    assertEquals(2, creation.callbacks().size());
    assertEquals(2, creation.conditions().size());
    assertEquals(ConditionType.BATCH_FAILURE, creation.conditions().get(0).getConditionType());
    assertEquals(ConditionType.BATCH_SUCCESS, creation.conditions().get(1).getConditionType());
    for (int i = 0; i < 2; i++) {
      var callback = creation.callbacks().get(i);
      var condition = creation.conditions().get(i);
      assertNotNull(callback.getId());
      assertEquals(id, callback.getDependsOn());
      assertEquals(id, condition.getParentJobId());
      assertEquals(callback.getId(), condition.getChildJobId());
      assertEquals(i, condition.getDefinitionOrder());
    }
    verify(store, never()).create(any());
    verify(batchStore, never()).saveBatch(any());
    verify(conditions, never()).saveCondition(any());
    verify(store, never()).bulkInsert(any());
    verify(batchStore, never()).updateBatchTotalItems(any(), anyInt());
    verify(batchService, never()).leaseSubmission(any());
    assertTrue(afterCommit.isEmpty());
  }

  @Test
  void anEmptyBatchCompletesAfterTheWrite() {
    UUID id = service.submit(new DefaultBatchBuilder("empty", service)).id();

    var capture = ArgumentCaptor.forClass(BatchCreation.class);
    var order = inOrder(batchStore, batchService);
    order.verify(batchStore).createBatch(capture.capture());
    assertEquals(0, capture.getValue().batch().getTotalItems());
    assertTrue(capture.getValue().children().isEmpty());
    order.verify(batchService).completeEmptyBatch(id, capture.getValue().batch());
  }

  @Test
  void aFailedWritePropagatesWithoutCancelingOrWaking() {
    var failure = new IllegalStateException("write");
    when(batchStore.createBatch(any())).thenThrow(failure);

    assertSame(failure, assertThrows(IllegalStateException.class, () -> service.submit(batch())));

    verifyNoInteractions(batchService, cancellation, wakeupService);
    assertTrue(afterCommit.isEmpty());
  }

  @Test
  void aLostKeyRaceReturnsTheOriginalHandle() {
    UUID original = UUID.randomUUID();
    var builder = batch();
    builder.withIdempotencyKey("key");
    when(store.findOriginalJobIdByIdempotencyKey("key"))
        .thenReturn(Optional.empty(), Optional.of(original));
    when(batchStore.createBatch(any())).thenThrow(new DuplicateIdempotencyKeyException("key"));

    assertEquals(original, service.submit(builder).id());

    verify(store, never()).create(any());
    verifyNoInteractions(batchService, cancellation, wakeupService);
  }

  @Test
  void aStoreThatDeclinesGetsTheSameWritesInOrder() {
    when(batchStore.createBatch(any())).thenReturn(false);
    when(store.create(any())).thenAnswer(invocation -> invocation.getArgument(0));

    service.submit(batch());

    var capture = ArgumentCaptor.forClass(BatchCreation.class);
    var order = inOrder(batchStore, store, conditions);
    order.verify(batchStore).createBatch(capture.capture());
    var creation = capture.getValue();
    order.verify(store).create(creation.parent());
    order.verify(batchStore).saveBatch(creation.batch());
    for (int i = 0; i < 2; i++) {
      order.verify(store).create(creation.callbacks().get(i));
      order.verify(conditions).saveCondition(creation.conditions().get(i));
    }
    order.verify(store).bulkInsert(creation.children());
  }
}
