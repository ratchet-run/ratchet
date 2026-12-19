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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.TerminalOutcome;
import run.ratchet.store.spi.TransactionalCompletionStore;

/**
 * A database can accept connections and refuse every write, for example the old primary after a
 * failover. The store must report such a refusal as {@link RatchetTransientStoreException}: the
 * engine gives a job back without charging an attempt, and repeats a write, only for an error that
 * passes.
 *
 * <p>The contract applies to stores whose test database can be made read-only and writable again.
 */
public abstract class AbstractReadOnlyDatabaseContract {

  private static final String NODE = "read-only-node";
  private static final String LOCK = "read-only-lock";

  /** A dropped session can hide the refusal until the pool has replaced it. */
  private static final int SESSIONS_TO_REPLACE = 10;

  protected abstract JobStoreContractFixture fixture();

  /** Makes the whole database refuse writes, or accept them again, as an administrator does. */
  protected abstract void setReadOnly(boolean readOnly) throws Exception;

  /** Whether this is the driver's own error for a write that a read-only database refused. */
  protected abstract boolean isRefusedWrite(Throwable cause);

  @BeforeEach
  void startClean() {
    fixture().cleanupStore();
  }

  @AfterEach
  void acceptWrites() throws Exception {
    setReadOnly(false);
    onLiveSession(
        () -> {
          fixture().cleanupStore();
          return null;
        });
  }

  @Test
  void reportsEveryRefusedWriteAsTransient() throws Exception {
    JobEntity claim = claim();
    fixture().persist(fixture().newPendingJob());
    Map<String, Runnable> writes = writes(claim);

    setReadOnly(true);

    assertAll(
        writes.entrySet().stream()
            .map(write -> () -> assertRefused(write.getKey(), write.getValue())));
  }

  @Test
  void reportsARefusedCompletionCheckAsTransient() throws Exception {
    JobEntity running = claim();
    JobEntity done = claim();
    UUID token = UUID.randomUUID();
    assertTrue(store().commitCompletion(success(done, token)).committed());

    setReadOnly(true);

    // The check locks the rows it reads. Some databases accept that and can answer. A wrong answer
    // for the finished job would make its body run again.
    assertAll(
        () -> assertAnswersOrRefused(false, () -> wasCommitted(running, token)),
        () -> assertAnswersOrRefused(true, () -> wasCommitted(done, token)),
        () -> {
          var transactional = store().capability(TransactionalCompletionStore.class);
          if (transactional.isEmpty()) return;
          assertAnswersOrRefused(
              TerminalOutcome.ROLLED_BACK,
              () -> transactional.get().terminalOutcome(running.getId(), running.getClaimSeq()));
          assertAnswersOrRefused(
              TerminalOutcome.COMMITTED,
              () -> transactional.get().terminalOutcome(done.getId(), done.getClaimSeq()));
        });
  }

  @Test
  void refusedWritesSucceedOnceTheDatabaseAcceptsThem() throws Exception {
    JobEntity claim = claim();
    UUID waiting = fixture().persist(fixture().newPendingJob()).getId();
    UUID token = UUID.randomUUID();
    JobCompletionPlan success = success(claim, token);
    setReadOnly(true);
    assertRefused("commitCompletion", () -> store().commitCompletion(success));
    assertRefused("claimNextBatchOptimized", this::claimNext);

    setReadOnly(false);

    assertTrue(onLiveSession(() -> store().commitCompletion(success)).committed());
    assertEquals(JobStatus.SUCCEEDED, store().getJobStatus(claim.getId()));
    assertTrue(wasCommitted(claim, token));
    assertEquals(List.of(waiting), onLiveSession(this::claimNext));
  }

  private JobStore store() {
    return fixture().store();
  }

  private JobEntity claim() {
    JobEntity job = fixture().persist(fixture().newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), NODE));
    return store().findById(job.getId()).orElseThrow();
  }

  private boolean wasCommitted(JobEntity claim, UUID token) {
    return store()
        .wasCompletionCommitted(claim.getId(), JobStatus.SUCCEEDED, claim.getClaimSeq(), token);
  }

  private List<UUID> claimNext() {
    return store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, NODE).stream()
        .map(JobClaimDto::id)
        .toList();
  }

  private static JobCompletionPlan success(JobEntity claim, UUID token) {
    Instant now = Instant.now();
    return new JobCompletionPlan(
            claim.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            claim.getAttempts(),
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(),
            claim.getClaimSeq(),
            claim.getAttempts(),
            List.of(),
            null,
            null)
        .withCommitToken(token);
  }

  /** What a node writes while it runs a job. */
  private Map<String, Runnable> writes(JobEntity claim) {
    UUID id = claim.getId();
    long claimSeq = claim.getClaimSeq();
    int attempts = claim.getAttempts();
    Instant now = Instant.now();
    Map<String, Runnable> writes = new LinkedHashMap<>();
    writes.put("upsertHeartbeat", () -> store().upsertHeartbeat(NODE, now));
    writes.put("create", () -> store().create(fixture().newPendingJob()));
    writes.put("claimNextBatchOptimized", this::claimNext);
    writes.put(
        "commitCompletion", () -> store().commitCompletion(success(claim, UUID.randomUUID())));
    writes.put(
        "retryClaim",
        () ->
            store().retryClaim(new ClaimRetry(id, claimSeq, attempts, false, "failed", now, null)));
    writes.put(
        "releaseClaim", () -> store().releaseClaim(id, "not started", now, attempts, claimSeq));
    writes.put("cancelJob", () -> store().cancelJob(id));
    store()
        .capability(ClaimExecutionAuditStore.class)
        .ifPresent(
            audit -> {
              UUID execution = UUID.randomUUID();
              writes.put(
                  "beginClaimExecution",
                  () -> audit.beginClaimExecution(execution, id, claimSeq, NODE, 1, now));
              writes.put(
                  "releaseClaimWithFailedExecution",
                  () ->
                      audit.releaseClaimWithFailedExecution(
                          new FailedExecution(
                              execution, id, 1, NODE, now, now, "Error", "not started", true),
                          "not started",
                          now,
                          attempts,
                          claimSeq));
            });
    store()
        .capability(TransactionalCompletionStore.class)
        .ifPresent(
            transactional ->
                writes.put(
                    "writeClaimState",
                    () ->
                        fixture()
                            .inOwnerTransaction(
                                () ->
                                    transactional.writeClaimState(
                                        id, "read.only", "{}", claimSeq, null))));
    store()
        .capability(LockStore.class)
        .ifPresent(
            locks -> {
              assertTrue(locks.tryLock(LOCK, Duration.ofMinutes(5), NODE));
              writes.put("tryLock", () -> locks.tryLock("other", Duration.ofMinutes(5), NODE));
              writes.put("renewLock", () -> locks.renewLock(LOCK, Duration.ofMinutes(5), NODE));
            });
    return writes;
  }

  private void assertRefused(String operation, Runnable write) {
    RuntimeException failure = null;
    for (int session = 0; session < SESSIONS_TO_REPLACE; session++) {
      failure = assertThrows(RuntimeException.class, write::run, operation);
      if (isRefusal(failure)) {
        assertInstanceOf(RatchetTransientStoreException.class, failure, operation);
        return;
      }
    }
    fail(operation + " failed for another reason than the read-only database", failure);
  }

  private <T> void assertAnswersOrRefused(T expected, Supplier<T> check) {
    for (int session = 0; ; session++) {
      try {
        assertEquals(expected, check.get());
        return;
      } catch (RuntimeException failure) {
        if (isRefusal(failure)) {
          assertInstanceOf(RatchetTransientStoreException.class, failure);
          return;
        }
        if (session == SESSIONS_TO_REPLACE) throw failure;
      }
    }
  }

  private boolean isRefusal(Throwable failure) {
    return Stream.iterate(failure, cause -> cause != null, Throwable::getCause)
        .anyMatch(this::isRefusedWrite);
  }

  private static <T> T onLiveSession(Supplier<T> work) throws InterruptedException {
    for (int session = 0; ; session++) {
      try {
        return work.get();
      } catch (RuntimeException droppedSession) {
        if (session == SESSIONS_TO_REPLACE) throw droppedSession;
        Thread.sleep(250);
      }
    }
  }
}
