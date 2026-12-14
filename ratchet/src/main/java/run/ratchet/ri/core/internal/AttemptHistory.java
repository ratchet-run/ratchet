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

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.ObjLongConsumer;
import java.util.function.Predicate;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;

/** The execution recorded for one attempt. It never grants authority to finish a claim. */
final class AttemptHistory {
  /** The watchdog uses the same identity as every try of the worker's start write. */
  record Claim(
      UUID id,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int number,
      Instant startedAt,
      Clock clock,
      ObjLongConsumer<FailedExecution> finishTimeout) {

    Claim(
        UUID jobId,
        long claimSeq,
        String nodeId,
        int number,
        Clock clock,
        ObjLongConsumer<FailedExecution> finishTimeout) {
      this(
          UuidV7Factory.create(),
          jobId,
          claimSeq,
          nodeId,
          number,
          clock.instant(),
          clock,
          finishTimeout);
    }

    boolean writeTo(ClaimExecutionAuditStore store) {
      return store.beginClaimExecution(id, jobId, claimSeq, nodeId, number, startedAt);
    }

    FailedExecution timeout(String errorClass, String error) {
      return new FailedExecution(
          id, jobId, number, nodeId, startedAt, clock.instant(), errorClass, error, true);
    }
  }

  private enum Reply {
    UNTRACKED,
    PENDING,
    CONFIRMED,
    UNKNOWN,
    REJECTED,
    CANCELED
  }

  record Start(@Nullable Claim claim, @Nullable JobExecutionEntity row, Reply reply) {
    boolean confirmed() {
      return reply == Reply.CONFIRMED;
    }

    Start withReply(Reply result) {
      return new Start(claim, row, result);
    }

    @Nullable JobExecutionEntity execution() {
      return reply == Reply.PENDING || reply == Reply.REJECTED ? null : row;
    }

    boolean existingOnly() {
      return reply == Reply.UNKNOWN || reply == Reply.CANCELED;
    }
  }

  private final @Nullable Attempt attempt;

  AttemptHistory(@Nullable Attempt attempt) {
    this.attempt = attempt;
  }

  // Only the worker publishes. The watchdog can finish the reserved row even before the worker
  // receives its reply. Publishing the result keeps that same row, including any accepted failure.
  private volatile Start start = new Start(null, null, Reply.UNTRACKED);
  // Serialize deferred saves with cancellation and acknowledgements. Neither reservation nor
  // the start write takes this lock, and acknowledgement never needs the attempt monitor.
  final ReentrantLock finishLock = new ReentrantLock();

  void untracked(@Nullable JobExecutionEntity execution) {
    start = new Start(null, execution, Reply.UNTRACKED);
  }

  /** A null result means the worker lost the reservation without attempting the store write. */
  @Nullable Start begin(Claim claim, Predicate<Claim> write) {
    if (attempt == null) throw new IllegalStateException("Claim audit requires an attempt");
    JobExecutionEntity execution =
        JobExecutionEntity.start(claim.jobId(), claim.number(), claim.nodeId());
    execution.setId(claim.id());
    execution.setStartedAt(claim.startedAt());
    var pending = new Start(claim, execution, Reply.PENDING);
    synchronized (attempt) {
      if (attempt.isSuperseded() || start.claim() != null) return null;
      start = pending;
    }
    boolean recorded;
    try {
      recorded = write.test(claim);
    } catch (RuntimeException | Error failure) {
      // A lost reply permits an update of this exact RUNNING row, never an insert.
      start = pending.withReply(Reply.UNKNOWN);
      throw failure;
    }
    start = pending.withReply(recorded ? Reply.CONFIRMED : Reply.REJECTED);
    return start;
  }

  Start published() {
    return start;
  }

  void confirmCancellation() {
    if (start.reply() != Reply.REJECTED) throw new IllegalStateException("No rejected start");
    start = start.withReply(Reply.CANCELED);
  }

  @Nullable JobExecutionEntity execution() {
    return start.execution();
  }

  boolean tracked() {
    return start.claim() != null;
  }

  @Nullable FailedExecution timeout(String errorClass, String error) {
    var claim = start.claim();
    return claim == null ? null : claim.timeout(errorClass, error);
  }

  void finishTimeout(String errorClass, String error) {
    var claim = start.claim();
    if (claim != null)
      claim.finishTimeout().accept(claim.timeout(errorClass, error), claim.claimSeq());
  }

  @Nullable FailedExecution failure(@Nullable String errorClass, String error, @Nullable Instant endedAt) {
    finishLock.lock();
    try {
      var published = start;
      var execution = published.execution();
      if (execution == null
          || execution.getId() == null
          || execution.getStatus() != ExecutionStatus.RUNNING) return null;
      if (endedAt == null)
        endedAt = published.claim() == null ? Instant.now() : published.claim().clock().instant();
      return new FailedExecution(
          execution.getId(),
          execution.getJobId(),
          execution.getAttempt(),
          execution.getNodeId(),
          execution.getStartedAt(),
          endedAt,
          errorClass,
          error,
          published.existingOnly());
    } finally {
      finishLock.unlock();
    }
  }

  void acknowledge(FailedExecution history) {
    finishLock.lock();
    try {
      var execution = start.row();
      if (execution != null
          && history.id().equals(execution.getId())
          && execution.getStatus() == ExecutionStatus.RUNNING)
        execution.markFailed(history.errorClass(), history.errorMessage(), history.endedAt());
    } finally {
      finishLock.unlock();
    }
  }
}
