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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.store.spi.EventOutboxStore;

class OutboxDeleterTest {
  @Test
  void idleHasNoWakeupsAndEnqueuesCoalesceIntoBoundedBatches() {
    EventOutboxStore store = mock(EventOutboxStore.class);
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    OutboxDeleter deleter = new OutboxDeleter(store);
    deleter.start(executor);
    verifyNoInteractions(executor);
    List<UUID> ids = IntStream.range(0, 1001).mapToObj(i -> UUID.randomUUID()).toList();
    deleter.enqueue(ids.subList(0, 500));
    deleter.enqueue(ids.subList(500, 1001));
    verifyNoInteractions(store);
    ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .schedule(callback.capture(), eq(OutboxDeleter.COALESCE_MS), eq(TimeUnit.MILLISECONDS));
    callback.getValue().run();
    var order = inOrder(store);
    order.verify(store).deleteEvents(ids.subList(0, 500));
    order.verify(store).deleteEvents(ids.subList(500, 1000));
    order.verify(store).deleteEvents(ids.subList(1000, 1001));
    verifyNoMoreInteractions(executor);
    deleter.stop();
    verifyNoMoreInteractions(store);
  }

  @Test
  void failedDeletesRetainOnlyTheFirstHundredThousandIdsAndAcceptIdsAfterDraining() {
    EventOutboxStore store = mock(EventOutboxStore.class);
    OutboxDeleter deleter = new OutboxDeleter(store);
    List<UUID> ids = IntStream.range(0, 100_002).mapToObj(i -> new UUID(0, i)).toList();
    deleter.enqueue(ids.subList(0, 100_000));
    when(store.deleteEvents(any())).thenThrow(new IllegalStateException("offline"));
    deleter.drain();
    deleter.enqueue(ids);
    clearInvocations(store);
    doReturn(500).when(store).deleteEvents(any());
    for (int pass = 0; pass < 20; pass++) deleter.drain();
    ArgumentCaptor<Collection<UUID>> deleted = ArgumentCaptor.forClass(Collection.class);
    verify(store, times(200)).deleteEvents(deleted.capture());
    assertEquals(
        ids.subList(0, 100_000),
        deleted.getAllValues().stream().flatMap(Collection::stream).toList());
    clearInvocations(store);
    deleter.enqueue(ids.subList(100_000, 100_002));
    deleter.drain();
    verify(store).deleteEvents(ids.subList(100_000, 100_002));
  }

  @Test
  void continuousArrivalsYieldAndRescheduleTheRemainingIds() {
    EventOutboxStore store = mock(EventOutboxStore.class);
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    OutboxDeleter deleter = new OutboxDeleter(store);
    deleter.start(executor);
    deleter.enqueue(List.of(new UUID(0, 0)));
    AtomicInteger arrivals = new AtomicInteger();
    when(store.deleteEvents(any()))
        .thenAnswer(
            invocation -> {
              int next = arrivals.incrementAndGet();
              assertTrue(next <= 10, "A drain must yield even when every delete adds more ids");
              deleter.enqueue(List.of(new UUID(0, next)));
              return 1;
            });
    ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(callback.capture(), anyLong(), any(TimeUnit.class));

    callback.getValue().run();

    assertEquals(10, arrivals.get());
    verify(executor, times(2))
        .schedule(callback.capture(), eq(OutboxDeleter.COALESCE_MS), eq(TimeUnit.MILLISECONDS));
    doReturn(1).when(store).deleteEvents(any());
    callback.getValue().run();
    verify(store).deleteEvents(List.of(new UUID(0, 10)));
    verifyNoMoreInteractions(executor);
    deleter.stop();
  }

  @Test
  void failedBatchIsRetainedAndShutdownMakesFinalAttempt() {
    EventOutboxStore store = mock(EventOutboxStore.class);
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    List<UUID> ids = List.of(UUID.randomUUID());
    when(store.deleteEvents(ids)).thenThrow(new IllegalStateException("offline")).thenReturn(1);
    OutboxDeleter deleter = new OutboxDeleter(store);
    deleter.start(executor);
    deleter.enqueue(ids);
    deleter.drain();
    verify(executor, times(2)).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    deleter.stop();
    verify(store, times(2)).deleteEvents(ids);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void memoryFailureDeletingStopsClaimsAndRetriesWithBackoff(boolean wrapped) {
    var executor = mock(ScheduledExecutorService.class);
    var fixture = new PollerFixture(new DefaultDrainController());
    var engine = new EngineScheduler(executor, fixture.poller);
    fixture.poller.init(engine);
    var store = mock(EventOutboxStore.class);
    var ids = List.of(UUID.randomUUID());
    var oom = new OutOfMemoryError("fake");
    when(store.deleteEvents(ids))
        .thenThrow(wrapped ? new IllegalStateException(oom) : oom)
        .thenReturn(1);
    var deleter = new OutboxDeleter(store);
    deleter.start(engine);
    deleter.enqueue(ids);

    var callback = ArgumentCaptor.forClass(Runnable.class);
    verify(executor)
        .schedule(callback.capture(), eq(OutboxDeleter.COALESCE_MS), eq(TimeUnit.MILLISECONDS));
    assertThrows(OutOfMemoryError.class, callback.getValue()::run);
    verify(executor).schedule(callback.capture(), eq(2000L), eq(TimeUnit.MILLISECONDS));
    callback.getValue().run();
    verify(store, times(2)).deleteEvents(ids);
    verifyNoMoreInteractions(executor);
    fixture.assertClaims(0);
  }

  @Test
  void scheduledRetryDeletesTheSameFailedIdsAndReturnsToIdle() {
    EventOutboxStore store = mock(EventOutboxStore.class);
    ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    List<UUID> ids = List.of(UUID.randomUUID());
    when(store.deleteEvents(ids)).thenThrow(new IllegalStateException("offline")).thenReturn(1);
    OutboxDeleter deleter = new OutboxDeleter(store);
    deleter.start(executor);
    deleter.enqueue(ids);
    ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
    verify(executor).schedule(callback.capture(), anyLong(), any(TimeUnit.class));
    callback.getValue().run();
    verify(executor).schedule(any(Runnable.class), eq(2000L), eq(TimeUnit.MILLISECONDS));
    verify(executor, times(2)).schedule(callback.capture(), anyLong(), any(TimeUnit.class));
    callback.getValue().run();
    verify(store, times(2)).deleteEvents(ids);
    verifyNoMoreInteractions(executor);
  }
}
