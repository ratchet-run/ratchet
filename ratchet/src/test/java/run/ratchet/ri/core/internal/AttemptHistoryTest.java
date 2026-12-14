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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;

class AttemptHistoryTest {
  private final UUID id = UUID.randomUUID();
  private final Instant endedAt = Instant.EPOCH.plusSeconds(30);
  private final Attempt attempt = new Attempt(id, endedAt, 30, Instant.EPOCH, 0, 7L, "node-1");
  private final AttemptHistory history = attempt.history;
  private final ExecutionObserver observer = mock(ExecutionObserver.class);
  private final AttemptWrites writes = mock(AttemptWrites.class);
  private final ClaimExecutionAuditStore audit = mock(ClaimExecutionAuditStore.class);

  private AttemptHistory.Claim beginTracked() {
    var services = new AttemptHistory.Services(mock(JobStore.class), observer, writes, audit);
    var claim =
        new AttemptHistory.Claim(
            UUID.randomUUID(),
            id,
            7L,
            "node-1",
            1,
            Instant.EPOCH,
            Clock.fixed(endedAt, ZoneOffset.UTC));
    when(audit.beginClaimExecution(claim.id(), id, 7L, "node-1", 1, Instant.EPOCH))
        .thenReturn(true);
    assertTrue(
        history.beginTracked(
            services,
            claim,
            Supplier::get,
            ignored -> {
              throw new AssertionError("unexpected cancellation");
            }));
    return claim;
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void lostFailureReplyCannotAuthorizeSuccessOrProveFailure(boolean committed) {
    var claim = beginTracked();
    List<FailedExecution> durable = new ArrayList<>();
    when(audit.finishFailedExecution(any(), eq(7L)))
        .thenAnswer(
            call -> {
              FailedExecution failure = call.getArgument(0);
              assertEquals(claim.id(), failure.id());
              if (committed) durable.add(failure);
              throw new RatchetTransientStoreException("reply lost");
            })
        .thenReturn(false);
    history.finishTimeout("timeout", "deadline");
    var retry = ArgumentCaptor.forClass(Runnable.class);
    verify(writes).deferGuardedOutcome(anyString(), retry.capture());
    retry.getValue().run();
    history.succeed();

    var writesToStore = ArgumentCaptor.forClass(FailedExecution.class);
    verify(audit, times(2)).finishFailedExecution(writesToStore.capture(), eq(7L));
    assertEquals(writesToStore.getAllValues().get(0), writesToStore.getValue());
    assertEquals(committed ? List.of(writesToStore.getValue()) : List.of(), durable);
    // An already finished row and a genuine miss both return false. Neither proves acceptance.
    assertEquals(ExecutionStatus.RUNNING, history.execution().getStatus());
    verifyNoInteractions(observer);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void deferredReceiptSurvivesLateSuccess(boolean canceled) {
    var claim = beginTracked();
    var unavailable = new RatchetTransientStoreException("reply unavailable");
    if (canceled) {
      when(audit.finishCanceledExecution(claim.id(), id, 7L, endedAt))
          .thenThrow(unavailable)
          .thenReturn(true);
      history.cancel(new JobEntity(), Instant.EPOCH, endedAt);
    } else {
      when(audit.finishFailedExecution(any(), eq(7L))).thenThrow(unavailable).thenReturn(true);
      history.finishTimeout("timeout", "deadline");
    }

    assertEquals(ExecutionStatus.RUNNING, history.execution().getStatus());
    var retry = ArgumentCaptor.forClass(Runnable.class);
    verify(writes).deferGuardedOutcome(anyString(), retry.capture());
    retry.getValue().run();
    history.succeed();

    assertEquals(
        canceled ? ExecutionStatus.CANCELED : ExecutionStatus.FAILED,
        history.execution().getStatus());
    assertEquals(endedAt, history.execution().getEndedAt());
    if (canceled) {
      verify(audit, times(2)).finishCanceledExecution(claim.id(), id, 7L, endedAt);
    } else {
      var failed = ArgumentCaptor.forClass(FailedExecution.class);
      verify(audit, times(2)).finishFailedExecution(failed.capture(), eq(7L));
      assertEquals(claim.id(), failed.getValue().id());
      assertEquals(failed.getAllValues().get(0), failed.getValue());
    }
    verifyNoInteractions(observer);
  }

  @Test
  void cooperativeTimeoutRetriesOnlyTheUnfinishedStep() {
    var services = new AttemptHistory.Services(mock(JobStore.class), observer, writes, null);
    var row = JobExecutionEntity.start(id, 1, "node-1");
    row.markFailed("timeout", "deadline");
    when(observer.startExecution(id, 1, "node-1")).thenReturn(row);
    history.beginUntracked(services, id, 1, "node-1");
    List<String> events = new ArrayList<>();
    doAnswer(
            call -> {
              assertTrue(history.finishLockHeldByCurrentThread());
              assertFalse(Thread.holdsLock(attempt));
              events.add("save");
              if (events.size() == 1) throw new RatchetTransientStoreException("save failed");
              return null;
            })
        .when(observer)
        .saveExecution(row);
    var finish =
        history.cooperativeTimeoutFinisher(
            false,
            () -> {
              assertFalse(history.finishLockHeldByCurrentThread());
              assertFalse(Thread.holdsLock(attempt));
              events.add("process");
              if (events.size() == 3) throw new RatchetTransientStoreException("process failed");
            });
    assertThrows(RatchetTransientStoreException.class, finish::run);
    assertEquals(List.of("save"), events);
    assertThrows(RatchetTransientStoreException.class, finish::run);
    finish.run();
    assertEquals(List.of("save", "save", "process", "process"), events);
  }
}
