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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.store.entity.JobEntity;

class AttemptCompletionsTest {

  private static final UUID JOB_ID = new UUID(0L, 42L);
  private static final Instant START = Instant.parse("2026-07-12T12:00:00Z");
  private static final Instant END = START.plusSeconds(1);

  private PostExecutionHandler lifecycleFacade;
  private ExecutionObserver observer;
  private JobEntity job;
  private List<Long> delays;
  private AttemptOutcome pending;

  @BeforeEach
  void setUp() {
    lifecycleFacade = mock(PostExecutionHandler.class);
    observer = mock(ExecutionObserver.class);
    job = new JobEntity();
    job.setId(JOB_ID);
    delays = new ArrayList<>();
    pending = new AttemptOutcome();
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
    AttemptCompletions finalizer = finalizer(delays::add, 0L);

    AttemptCompletions.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(AttemptCompletions.Outcome.COMPLETED_FULL, outcome);
    assertEquals(List.of(25L), delays);
    verify(lifecycleFacade, times(2))
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            any(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
    verify(observer).recordSuccessFinalizationRetry(job);
  }

  @ParameterizedTest
  @ValueSource(strings = {"08003", "40001"})
  void transactionBoundarySqlFailuresUseExistingBoundedRetries(String state) {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(
            new IllegalStateException("transaction failed", new SQLException("temporary", state)))
        .thenReturn(true);
    assertEquals(
        AttemptCompletions.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));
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
        AttemptCompletions.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));
    assertEquals(List.of(25L), delays);
  }

  @Test
  void unknownSqlErrorAndExplicitConstraintStateAreNotClosedConnectionSentinels() {
    assertFalse(AttemptCompletions.isTransientStoreFailure(new SQLException("unknown")));
    assertFalse(
        AttemptCompletions.isTransientStoreFailure(
            new SQLException("Connection is closed", "23505")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"25006", "57P01", "23505", "none"})
  void everyOtherStoreFailureIsRetriedWithTheFullResult(String state) {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(
            state.equals("none")
                ? new IllegalStateException("database unavailable")
                : storeFailure(state))
        .thenReturn(true);

    assertEquals(
        AttemptCompletions.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));

    assertEquals(List.of(25L), delays);
    verifyNoMinimalWrite();
  }

  @Test
  void exhaustedTriesReportStuckAndKeepTheResult() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure("25006"))
        .thenThrow(storeFailure("25006"))
        .thenThrow(storeFailure("25006"))
        .thenThrow(storeFailure("25006"))
        .thenThrow(storeFailure("25006"))
        .thenThrow(storeFailure("25006"))
        .thenReturn(true);

    assertEquals(AttemptCompletions.Outcome.STUCK, finalizeSuccess(finalizer(delays::add, 0L)));
    assertEquals(List.of(25L, 50L, 100L, 200L), delays);
    verify(observer, times(5)).recordSuccessFinalizationRetry(job);
    verify(observer).recordSuccessFinalizationStuck(job);

    assertEquals(AttemptCompletions.Outcome.STUCK, retrySuccess());
    verify(observer).recordSuccessFinalizationStuck(job);
    assertEquals(AttemptCompletions.Outcome.COMPLETED_FULL, retrySuccess());
    verifyNoMinimalWrite();
    verify(observer, never()).recordSuccessFinalizationMinimal(any());
  }

  @Test
  void aRefusedValueIsFollowedByAWriteWithoutTheResult() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure("22P05"));
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenReturn(true);

    assertEquals(
        AttemptCompletions.Outcome.COMPLETED_MINIMAL, finalizeSuccess(finalizer(delays::add, 0L)));

    assertEquals(List.of(25L), delays);
    verify(observer).recordSuccessFinalizationMinimal(job);
    verify(observer, never()).recordSuccessFinalizationStuck(any());
  }

  /** The second write says nothing about the result, so the third one carries it again. */
  @ParameterizedTest
  @ValueSource(strings = {"25006", "22003"})
  void aFailedWriteWithoutTheResultGoesBackToTheFullResult(String state) {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure("22003"))
        .thenReturn(true);
    when(lifecycleFacade.completeSuccessMinimal(job, START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure(state));

    assertEquals(
        AttemptCompletions.Outcome.COMPLETED_FULL, finalizeSuccess(finalizer(delays::add, 0L)));

    var writes = inOrder(lifecycleFacade);
    writes
        .verify(lifecycleFacade)
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    writes.verify(lifecycleFacade).completeSuccessMinimal(job, START, END, 1_000L, 25L, null);
    writes
        .verify(lifecycleFacade)
        .completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verify(observer, never()).recordSuccessFinalizationMinimal(any());
  }

  @Test
  void aRefusedValueCannotBeTheResultWhenTheJobHasNone() {
    when(lifecycleFacade.completeSuccess(job, null, null, START, END, 1_000L, 25L, null))
        .thenThrow(storeFailure("22003"))
        .thenReturn(true);

    assertEquals(
        AttemptCompletions.Outcome.COMPLETED_FULL,
        finalizer(delays::add, 0L)
            .finalizeSuccess(job, null, null, START, END, 1_000L, 25L, null, pending));

    verifyNoMinimalWrite();
  }

  @Test
  void onlyADataExceptionRefusesAValue() {
    assertTrue(AttemptCompletions.refusesValue(storeFailure("22P05")));
    assertFalse(AttemptCompletions.refusesValue(storeFailure("25006")));
    assertFalse(AttemptCompletions.refusesValue(new IllegalStateException("no SQL cause")));
    assertFalse(
        AttemptCompletions.refusesValue(
            new RatchetTransientStoreException("unavailable", storeFailure("22P05"))));
  }

  @Test
  void falseCompareAndSwapReturnsTerminalSkippedWithoutRetrying() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenReturn(false);
    AttemptCompletions finalizer = finalizer(delays::add, 0L);

    AttemptCompletions.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(AttemptCompletions.Outcome.TERMINAL_SKIPPED, outcome);
    assertTrue(delays.isEmpty());
    verify(observer, never()).recordSuccessFinalizationRetry(any());
  }

  @Test
  void interruptedRetryReportsToCallerBeforeTheNextWrite() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenThrow(new RatchetTransientStoreException("deadlock"));
    AttemptCompletions finalizer =
        finalizer(
            delay -> {
              delays.add(delay);
              throw new InterruptedException("stop");
            },
            0L);

    AttemptCompletions.Outcome outcome = finalizeSuccess(finalizer);

    assertEquals(AttemptCompletions.Outcome.INTERRUPTED, outcome);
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
    AttemptCompletions finalizer = finalizer(delays::add, 7L);

    finalizeSuccess(finalizer);

    assertEquals(List.of(32L), delays);
  }

  @Test
  void retrySuccessWritesTheFullResultOnce() {
    when(lifecycleFacade.completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null))
        .thenReturn(true);
    assertEquals(AttemptCompletions.Outcome.COMPLETED_FULL, retrySuccess());
    verify(lifecycleFacade).completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
    verifyNoMinimalWrite();
    assertTrue(delays.isEmpty());
  }

  @Test
  void onlyDataThatStaysUnreadableCannotBeDecoded() {
    var keyGone = new KeyNotFoundException("key k1 was removed");
    assertTrue(AttemptCompletions.cannotDecode(new IllegalStateException(keyGone)));
    assertTrue(
        AttemptCompletions.cannotDecode(new RatchetTransientStoreException("read failed", keyGone)),
        "the key is gone, whatever the store calls it");
    assertTrue(AttemptCompletions.cannotDecode(new PayloadDecryptionException("damaged value")));
    assertTrue(AttemptCompletions.cannotDecode(new EncryptionConfigurationException("no key")));
    assertTrue(AttemptCompletions.cannotDecode(new IllegalArgumentException("damaged JSON")));
    assertTrue(AttemptCompletions.cannotDecode(new ClassCastException("wrong type")));

    assertFalse(AttemptCompletions.cannotDecode(new KeyProviderUnavailableException("away")));
    assertFalse(AttemptCompletions.cannotDecode(new UnsupportedEnvelopeVersionException(9, 1)));
    assertFalse(AttemptCompletions.cannotDecode(storeFailure("25006")));
    assertFalse(
        AttemptCompletions.cannotDecode(
            new RatchetTransientStoreException(
                "connection lost", new IllegalArgumentException("driver"))));
    assertFalse(AttemptCompletions.cannotDecode(new IllegalStateException("unknown")));

    var first = new IllegalStateException("first");
    first.initCause(new IllegalStateException("second", first));
    assertFalse(AttemptCompletions.cannotDecode(first), "a cycle of causes must end");
  }

  @Test
  void retrySuccessReturnsTerminalSkipped() {
    assertEquals(AttemptCompletions.Outcome.TERMINAL_SKIPPED, retrySuccess());
    verify(lifecycleFacade).completeSuccess(job, "json", "type", START, END, 1_000L, 25L, null);
  }

  private static RuntimeException storeFailure(String state) {
    return new IllegalStateException("write refused", new SQLException("refused", state));
  }

  private void verifyNoMinimalWrite() {
    verify(lifecycleFacade, never())
        .completeSuccessMinimal(
            nullable(JobEntity.class), any(), any(), anyLong(), anyLong(), nullable(Integer.class));
  }

  private AttemptCompletions.Outcome retrySuccess() {
    return finalizer(delays::add, 0L)
        .retrySuccess(job, "json", "type", START, END, 1_000L, 25L, null, pending);
  }

  private AttemptCompletions finalizer(AttemptCompletions.Sleeper sleeper, long jitter) {
    return new AttemptCompletions(lifecycleFacade, observer, sleeper, () -> jitter);
  }

  private AttemptCompletions.Outcome finalizeSuccess(AttemptCompletions finalizer) {
    return finalizer.finalizeSuccess(job, "json", "type", START, END, 1_000L, 25L, null, pending);
  }
}
