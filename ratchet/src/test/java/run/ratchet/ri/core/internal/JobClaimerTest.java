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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static run.ratchet.store.entity.JobExecutionType.SINGLE;
import static run.ratchet.store.spi.ClaimSettlement.BUSY;
import static run.ratchet.store.spi.ClaimSettlement.NOT_HELD;
import static run.ratchet.store.spi.ClaimSettlement.RELEASED;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.logging.Handler;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.TransactionalCompletionStore;

class JobClaimerTest {
  private final JobClaimStore store = mock(JobClaimStore.class);
  private final TransactionalCompletionStore completion = mock(TransactionalCompletionStore.class);
  private final Boundary tx = new Boundary();
  private final JobClaimer claimer = new JobClaimer(store, tx, completion);
  private final ExecutionTargetFilter targets = ExecutionTargetFilter.any();
  private final JobClaimDto first = job(UUID.randomUUID(), 1);
  private final JobClaimDto second = job(UUID.randomUUID(), 1);

  private static JobClaimDto job(UUID id, long seq) {
    return new JobClaimDto(
        id,
        JobStatus.RUNNING,
        SINGLE,
        JobPriority.NORMAL,
        Instant.now(),
        1,
        30,
        "node",
        Instant.now(),
        null,
        0,
        0,
        "platform",
        null,
        seq);
  }

  private List<JobClaimDto> claim() {
    return claimer.claim(SINGLE, 2, "node", NodeTagFilter.NONE, targets);
  }

  private List<JobClaimDto> batch() {
    return store.claimNextBatchOptimized(SINGLE, 2, "node", NodeTagFilter.NONE, targets);
  }

  private void loseCommit(JobClaimDto... jobs) {
    when(batch()).thenReturn(List.of(jobs));
    tx.end = new IllegalStateException("commit");
    assertSame(tx.end, assertThrows(IllegalStateException.class, this::claim));
    tx.end = null;
  }

  @Test
  void failedCommitReturnsNothingAndBothClaimsAreReleasedOnce() {
    loseCommit(first, second);
    when(completion.settleClaim(any(), any(), anyLong())).thenReturn(RELEASED);
    claimer.settle("node");
    claimer.settle("node");
    verify(completion).settleClaim(first.id(), "node", 1);
    verify(completion).settleClaim(second.id(), "node", 1);
  }

  @Test
  void dispatchAfterRollbackRemovesReusedSequence() {
    loseCommit(first);
    claimer.dispatching(claim().get(0));
    claimer.settle("node");
    verify(completion, never()).settleClaim(any(), any(), anyLong());
  }

  @Test
  void newerClaimReplacesBusyEntryBeforeDispatch() {
    loseCommit(first);
    when(completion.settleClaim(first.id(), "node", 1)).thenReturn(BUSY);
    claimer.settle("node");
    when(batch()).thenReturn(List.of(job(first.id(), 2)));
    claimer.dispatching(claim().get(0));
    claimer.settle("node");
    verify(completion).settleClaim(any(), any(), anyLong());
  }

  @Test
  void busyDoesNotBlockLaterEntries() {
    loseCommit(first, second);
    when(completion.settleClaim(first.id(), "node", 1)).thenReturn(BUSY, NOT_HELD);
    when(completion.settleClaim(second.id(), "node", 1)).thenReturn(RELEASED);
    claimer.settle("node");
    verify(completion).settleClaim(second.id(), "node", 1);
    claimer.settle("node");
    claimer.settle("node");
    verify(completion, times(2)).settleClaim(first.id(), "node", 1);
  }

  @Test
  void lostSettlementReplyStopsTickAndMovesEntryBehindOthers() {
    loseCommit(first, second);
    when(completion.settleClaim(first.id(), "node", 1))
        .thenThrow(new IllegalStateException("reply"))
        .thenReturn(NOT_HELD);
    when(completion.settleClaim(second.id(), "node", 1)).thenReturn(RELEASED);
    claimer.settle("node");
    verify(completion, never()).settleClaim(second.id(), "node", 1);
    claimer.settle("node");
    var order = inOrder(completion);
    order.verify(completion).settleClaim(first.id(), "node", 1);
    order.verify(completion).settleClaim(second.id(), "node", 1);
    order.verify(completion).settleClaim(first.id(), "node", 1);
  }

  @Test
  void noCapabilityClaimsDirectly() {
    var direct = new JobClaimer(store, tx, null);
    when(batch()).thenReturn(List.of(first));
    assertEquals(List.of(first), direct.claim(SINGLE, 2, "node", NodeTagFilter.NONE, targets));
    direct.settle("node");
    assertEquals(0, tx.calls);
    verifyNoInteractions(completion);
  }

  @Test
  void failedJoinClaimsOutsideTransactionAndWarnsOnce() {
    doThrow(new IllegalStateException("different manager"))
        .when(completion)
        .requireJoinedTransaction();
    when(batch())
        .thenAnswer(
            invocation -> {
              assertFalse(JobTransaction.active());
              return List.of(first);
            });
    var logger = Logger.getLogger(JobClaimer.class.getName());
    var handler = mock(Handler.class);
    logger.addHandler(handler);
    try {
      assertEquals(List.of(first), claim());
      assertEquals(List.of(first), claim());
    } finally {
      logger.removeHandler(handler);
    }
    verify(handler)
        .publish(
            argThat(
                record -> record.getMessage().contains("Lost claim commits cannot be recovered")));
    assertEquals(2, tx.calls);
  }

  @Test
  void recoveryWorksAgainOnceTheStoreJoins() {
    doThrow(new IllegalStateException("closed"))
        .doNothing()
        .when(completion)
        .requireJoinedTransaction();
    when(batch()).thenReturn(List.of(first));
    when(completion.settleClaim(second.id(), "node", 1)).thenReturn(RELEASED);
    claimer.dispatching(claim().get(0));
    loseCommit(second);
    claimer.settle("node");
    verify(completion).settleClaim(second.id(), "node", 1);
  }

  @Test
  void beginFailureDoesNotDisableRecovery() {
    tx.begin = new IllegalStateException("offline");
    assertSame(tx.begin, assertThrows(IllegalStateException.class, this::claim));
    verifyNoInteractions(store, completion);
    tx.begin = null;
    loseCommit(first);
    verify(completion).requireJoinedTransaction();
  }

  @Test
  void settlingRethrowsWrappedOutOfMemory() {
    loseCommit(first);
    var oom = new OutOfMemoryError("store");
    when(completion.settleClaim(first.id(), "node", 1)).thenThrow(new IllegalStateException(oom));
    assertSame(oom, assertThrows(OutOfMemoryError.class, () -> claimer.settle("node")));
  }

  @Test
  void transientFailureRetainsDifferentBoundaryFailure() {
    var transientFailure = new RatchetTransientStoreException("deadlock");
    when(batch()).thenThrow(transientFailure);
    tx.end = new Exception("rollback");
    assertSame(transientFailure, assertThrows(RatchetTransientStoreException.class, this::claim));
    assertEquals(List.of(tx.end), List.of(transientFailure.getSuppressed()));
  }

  @Test
  void outOfMemoryDuringCleanupReplacesTransientFailure() {
    when(batch()).thenThrow(new RatchetTransientStoreException("deadlock"));
    var oom = new OutOfMemoryError("rollback");
    tx.end = new IllegalStateException(oom);
    assertSame(oom, assertThrows(OutOfMemoryError.class, this::claim));
  }

  @Test
  void transientFailureDoesNotSuppressItself() {
    var failure = new RatchetTransientStoreException("deadlock");
    when(batch()).thenThrow(failure);
    assertSame(failure, assertThrows(RatchetTransientStoreException.class, this::claim));
    assertEquals(0, failure.getSuppressed().length);
  }

  private static class Boundary extends JobTransaction {
    int calls;
    RuntimeException begin;
    Exception end;

    @Override
    public <T> T run(Callable<T> work) throws Exception {
      calls++;
      if (begin != null) throw begin;
      T result;
      try {
        result = super.run(work);
      } catch (Exception failure) {
        if (end != null) throw end;
        throw failure;
      }
      if (end != null) throw end;
      return result;
    }
  }
}
