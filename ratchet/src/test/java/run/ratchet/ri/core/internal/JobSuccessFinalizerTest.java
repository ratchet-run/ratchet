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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;

class JobSuccessFinalizerTest {

  private static final UUID JOB_ID = new UUID(0L, 42L);
  private static final Instant START = Instant.parse("2026-07-12T12:00:00Z");
  private static final Instant END = START.plusSeconds(1);

  private PostExecutionHandler lifecycleFacade;
  private ExecutionObserver observer;
  private JobEntity job;
  private List<Long> delays;

  @BeforeEach
  void setUp() {
    lifecycleFacade = mock(PostExecutionHandler.class);
    observer = mock(ExecutionObserver.class);
    job = new JobEntity();
    job.setId(JOB_ID);
    delays = new ArrayList<>();
  }

  @Test
  void reducerChildFallbackKeepsPartialResult() {
    BatchStore batches = mock(BatchStore.class);
    UUID batchId = UUID.randomUUID();
    BatchEntity batch = new BatchEntity();
    batch.setReducer("{}");
    job.setDependsOn(batchId);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    when(batches.findBatchById(batchId)).thenReturn(Optional.of(batch));
    when(lifecycleFacade.completeSuccess(job, "7", "java.lang.Long", START, END, 1000L, 0L, 2))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenThrow(new RatchetTransientStoreException("busy"))
        .thenReturn(true);
    JobSuccessFinalizer finalizer =
        new JobSuccessFinalizer(lifecycleFacade, observer, delays::add, () -> 0L);
    finalizer.configureBatchStore(batches);
    assertEquals(
        JobSuccessFinalizer.Outcome.COMPLETED_MINIMAL,
        finalizer.finalizeSuccess(
            job,
            "7",
            "java.lang.Long",
            START,
            END,
            1000L,
            0L,
            2,
            new JobSuccessFinalizer.PendingSuccess()));
    verify(lifecycleFacade, times(6))
        .completeSuccess(job, "7", "java.lang.Long", START, END, 1000L, 0L, 2);
    verify(lifecycleFacade, never()).completeSuccessMinimal(job, START, END, 1000L, 0L, 2);
  }

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  @Test
  void transientConflictRetriesAndPersistsTheFullResult() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"))
        .thenReturn(true);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);

    JobSuccessFinalizer.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(JobSuccessFinalizer.Outcome.COMPLETED_FULL, outcome);
    assertEquals(List.of(25L), delays);
    verify(lifecycleFacade, times(2))
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            any(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(observer).recordSuccessFinalizationRetry(job);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"08003", "40001"})
  void transactionBoundarySqlFailuresUseExistingBoundedRetries(String state) {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(
            new IllegalStateException("transaction failed", new SQLException("temporary", state)))
        .thenReturn(true);
    assertEquals(
        JobSuccessFinalizer.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));
    assertEquals(List.of(25L), delays);
    verify(lifecycleFacade, times(2))
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
  }

  @Test
  void poolClosedConnectionWithoutSqlStateUsesBoundedRetries() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(
            new IllegalStateException("rollback failed", new SQLException("Connection is closed")))
        .thenReturn(true);
    assertEquals(
        JobSuccessFinalizer.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));
    assertEquals(List.of(25L), delays);
  }

  @Test
  void unknownSqlErrorAndExplicitConstraintStateAreNotClosedConnectionSentinels() {
    assertFalse(JobSuccessFinalizer.isTransientStoreFailure(new SQLException("unknown")));
    assertFalse(
        JobSuccessFinalizer.isTransientStoreFailure(
            new SQLException("Connection is closed", "23505")));
  }

  @Test
  void permanentSqlConstraintFailureIsNotRetried() {
    var failure = new IllegalStateException("constraint", new SQLException("duplicate", "23505"));
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(failure);
    Assertions.assertSame(
        failure,
        assertThrows(
            IllegalStateException.class, () -> finalizeSuccess(finalizer(delays::add, 0L))));
    assertEquals(List.of(), delays);
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            any(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
  }

  @Test
  void exhaustedFullWritesFallBackToMinimalSuccess() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"));
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenReturn(true);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);

    JobSuccessFinalizer.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(JobSuccessFinalizer.Outcome.COMPLETED_MINIMAL, outcome);
    assertEquals(List.of(25L, 50L, 100L, 200L), delays);
    verify(lifecycleFacade, times(5))
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(observer, times(5)).recordSuccessFinalizationRetry(job);
    verify(observer).recordSuccessFinalizationMinimal(job);
  }

  @Test
  void minimalWriteConflictReportsStuckWithoutChangingTheOutcomeToFailure() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"));
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"));
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);

    JobSuccessFinalizer.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(JobSuccessFinalizer.Outcome.STUCK, outcome);
    verify(observer).recordSuccessFinalizationStuck(job);
    verify(observer, never()).recordSuccessFinalizationMinimal(any());
  }

  @Test
  void falseCompareAndSwapReturnsTerminalSkippedWithoutRetrying() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenReturn(false);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);

    JobSuccessFinalizer.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(JobSuccessFinalizer.Outcome.TERMINAL_SKIPPED, outcome);
    assertTrue(delays.isEmpty());
    verify(observer, never()).recordSuccessFinalizationRetry(any());
  }

  @Test
  void interruptedRetryReportsToCallerBeforeMinimalSuccess() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"));
    JobSuccessFinalizer finalizer =
        finalizer(
            delay -> {
              delays.add(delay);
              throw new InterruptedException("stop");
            },
            0L);

    JobSuccessFinalizer.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(JobSuccessFinalizer.Outcome.INTERRUPTED, outcome);
    assertEquals(List.of(25L), delays);
    assertFalse(Thread.currentThread().isInterrupted());
    verify(lifecycleFacade).completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(lifecycleFacade, never()).completeSuccessMinimal(job, START, END, 1_000L, 25L, null);
  }

  @Test
  void jitterIsAddedToTheConfiguredBackoff() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"))
        .thenReturn(true);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 7L);

    finalizeSuccess(finalizer);

    assertEquals(List.of(32L), delays);
  }

  @Test
  void nonTransientStoreFailureStillEscapesToTheJobFailurePath() {
    IllegalStateException storeFailure = new IllegalStateException("database unavailable");
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);

    IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> finalizeSuccess(finalizer));

    assertEquals(storeFailure, failure);
    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void minimalSuccessWritesOnceAndRecordsCompletion() {
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenReturn(true);
    assertEquals(JobSuccessFinalizer.Outcome.COMPLETED_MINIMAL, finalizeMinimalSuccess());
    verify(lifecycleFacade).completeSuccessMinimal(job, START, END, 1_000L, 25L, null);
    verify(observer).recordSuccessFinalizationMinimal(job);
    assertTrue(delays.isEmpty());
  }

  @Test
  void minimalSuccessReturnsTerminalSkipped() {
    assertEquals(JobSuccessFinalizer.Outcome.TERMINAL_SKIPPED, finalizeMinimalSuccess());
    verify(lifecycleFacade).completeSuccessMinimal(job, START, END, 1_000L, 25L, null);
    verify(observer, never()).recordSuccessFinalizationMinimal(any());
  }

  @Test
  void minimalSuccessReturnsStuckWithoutRepeatingStuckObservation() {
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("busy"));
    assertEquals(JobSuccessFinalizer.Outcome.STUCK, finalizeMinimalSuccess());
    verify(lifecycleFacade).completeSuccessMinimal(job, START, END, 1_000L, 25L, null);
    verify(observer, never()).recordSuccessFinalizationStuck(any());
    assertTrue(delays.isEmpty());
  }

  @Test
  void minimalSuccessPropagatesNonTransientFailure() {
    IllegalStateException failure = new IllegalStateException("invalid write");
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenThrow(failure);
    Assertions.assertSame(
        failure, assertThrows(IllegalStateException.class, this::finalizeMinimalSuccess));
  }

  @Test
  void minimalSuccessPreservesReducerResult() {
    BatchStore batches = mock(BatchStore.class);
    UUID batchId = UUID.randomUUID();
    BatchEntity batch = new BatchEntity();
    batch.setReducer("{}");
    job.setDependsOn(batchId);
    job.setJobType(JobExecutionType.BATCH_CHILD);
    when(batches.findBatchById(batchId)).thenReturn(Optional.of(batch));
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenReturn(true);
    JobSuccessFinalizer finalizer = finalizer(delays::add, 0L);
    finalizer.configureBatchStore(batches);
    assertEquals(
        JobSuccessFinalizer.Outcome.COMPLETED_MINIMAL,
        finalizer.finalizeMinimalSuccess(
            job,
            "json",
            "type",
            START,
            END,
            1_000L,
            25L,
            null,
            new JobSuccessFinalizer.PendingSuccess()));
    verify(lifecycleFacade).completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(any(), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(observer).recordSuccessFinalizationMinimal(job);
  }

  private JobSuccessFinalizer.Outcome finalizeMinimalSuccess() {
    return finalizer(delays::add, 0L)
        .finalizeMinimalSuccess(
            job,
            "json",
            "type",
            START,
            END,
            1_000L,
            25L,
            null,
            new JobSuccessFinalizer.PendingSuccess());
  }

  private JobSuccessFinalizer finalizer(JobSuccessFinalizer.Sleeper sleeper, long jitter) {
    return new JobSuccessFinalizer(lifecycleFacade, observer, sleeper, () -> jitter);
  }

  private JobSuccessFinalizer.Outcome finalizeSuccess(JobSuccessFinalizer finalizer) {
    return finalizer.finalizeSuccess(
        job,
        "json",
        "type",
        START,
        END,
        1_000L,
        25L,
        null,
        new JobSuccessFinalizer.PendingSuccess());
  }
}
