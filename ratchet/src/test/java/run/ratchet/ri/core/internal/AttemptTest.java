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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.management.ManagementFactory;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.AttemptToken;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.cdi.DefaultRetryPolicy;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;

class AttemptTest {
  @Test
  void revocationSetsBothFlagsWhileFenceBounceOnlySupersedes() {
    Attempt attempt = newAttempt();
    assertFalse(attempt.isRevoked());
    attempt.markSuperseded();
    assertTrue(attempt.isSuperseded());
    assertFalse(attempt.isRevoked());
    attempt.revoke();
    assertTrue(attempt.isRevoked());
    assertTrue(attempt.isSuperseded());

    Attempt fresh = newAttempt();
    fresh.revoke();
    fresh.markSuperseded();
    assertTrue(fresh.isRevoked());
    assertTrue(fresh.isSuperseded());
  }

  @Test
  void finalizationAdmissionClosesWithoutWaitingForAnExistingOperation() throws Exception {
    Attempt attempt = newAttempt();
    var admission = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(admission);
    attempt.enableClaimAudit();
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var executor = Executors.newSingleThreadExecutor();
    try {
      var worker =
          executor.submit(
              () -> {
                try (var permit = attempt.enterFreshFinalization()) {
                  assertNotNull(permit);
                  entered.countDown();
                  return finish.await(5, TimeUnit.SECONDS);
                }
              });
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertEquals(1, admission.close());
      assertNull(attempt.enterFreshFinalization());
      assertFalse(worker.isDone());
      finish.countDown();
      assertTrue(worker.get(5, TimeUnit.SECONDS));
      assertEquals(0, admission.close());
    } finally {
      finish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void watchdogStartingAfterClosureDoesNotInterruptBeforeShutdownReset() {
    Attempt attempt = newAttempt();
    var admission = new FinalizationAdmission();
    attempt.bindFinalizationAdmission(admission);
    attempt.enableClaimAudit();
    admission.close();
    var future = mock(Future.class);
    var handler = mock(JobTimeoutHandler.class);

    var jobs = mock(JobCrudStore.class);
    var registry = new Attempts(30);
    var services =
        new AttemptTimeout.Services(
            jobs,
            mock(JobRetryStore.class),
            mock(PostExecutionHandler.class),
            new DefaultRetryPolicy(),
            failure -> false,
            Clock.systemUTC(),
            null);
    attempt.hardDeadlineReached(future, registry, null, services, handler);

    verifyNoInteractions(future, handler, jobs);
    assertFalse(registry.isWatchdogCancelled(attempt.jobId()));
    assertFalse(attempt.isCancellationRequested());
  }

  @Test
  void checkpointFlushWithoutHookIsHarmless() {
    newAttempt().flushStateQuietly();
  }

  @Test
  void checkpointFlushRunsAttachedHook() {
    Attempt attempt = newAttempt();
    Runnable hook = mock(Runnable.class);
    attempt.attachStateFlush(hook);
    attempt.flushStateQuietly();
    verify(hook).run();
  }

  @Test
  void checkpointFlushCatchesThrowable() {
    Attempt attempt = newAttempt();
    attempt.attachStateFlush(
        () -> {
          throw new AssertionError("flush failed");
        });
    attempt.flushStateQuietly();
  }

  private Attempt newAttempt() {
    return new Attempt(
        new UUID(0L, 42L), Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 0L, "node-1");
  }

  private Attempt claimedAttempt() {
    return new Attempt(
        new UUID(0L, 42L), Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 7L, "node-1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lostClaimCannotReserveOrWriteExecutionHistory(boolean revoked) {
    var attempt = claimedAttempt();
    if (revoked) attempt.revoke();
    else attempt.markSuperseded();
    var audit = mock(ClaimExecutionAuditStore.class);
    var services =
        new AttemptHistory.Services(
            mock(JobStore.class), mock(ExecutionObserver.class), null, audit);
    var claim = new AttemptHistory.Claim(attempt.jobId(), 7L, "node-1", 1, Clock.systemUTC());
    assertFalse(
        attempt.history.beginTracked(
            services,
            claim,
            Supplier::get,
            ignored -> {
              throw new AssertionError("unexpected cancellation");
            }));
    assertNull(attempt.history.execution());
    assertNull(attempt.history.timeout("timeout", "deadline"));
    attempt.history.finishTimeout("timeout", "deadline");
    verifyNoInteractions(audit, services.store());
  }

  @Test
  void lateStartReplyKeepsTheWatchdogsAcknowledgedFailure() {
    var attempt = claimedAttempt();
    var clock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
    var audit = mock(ClaimExecutionAuditStore.class);
    var services =
        new AttemptHistory.Services(
            mock(JobStore.class), mock(ExecutionObserver.class), null, audit);
    var claim = new AttemptHistory.Claim(attempt.jobId(), 7L, "node-1", 1, clock);
    when(audit.finishFailedExecution(any(), eq(7L)))
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(attempt));
              FailedExecution failure = call.getArgument(0);
              assertEquals(7L, (long) call.getArgument(1));
              assertTrue(failure.existingClaimOnly());
              return true;
            });
    when(audit.beginClaimExecution(claim.id(), claim.jobId(), 7L, "node-1", 1, Instant.EPOCH))
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(attempt));
              assertFalse(attempt.history.finishLockHeldByCurrentThread());
              assertNull(attempt.history.execution());
              assertTrue(attempt.claimTimeoutForWatchdog());
              attempt.history.finishTimeout("timeout", "deadline");
              return true;
            });
    assertTrue(
        attempt.history.beginTracked(
            services,
            claim,
            Supplier::get,
            ignored -> {
              throw new AssertionError("unexpected cancellation");
            }));
    var row = attempt.history.execution();
    assertEquals(claim.id(), row.getId());
    assertEquals(ExecutionStatus.FAILED, row.getStatus());
    assertEquals("deadline", row.getErrorMessage());
    assertNull(attempt.history.failure("worker", "late", null));
  }

  @Test
  void tokensRequirePositiveClaimSequence() {
    assertTrue(newAttempt().token().isEmpty());
    Attempt attempt = claimedAttempt();
    assertEquals(Optional.of(new AttemptToken(attempt.jobId(), 7)), attempt.token());
    JobClaimStore store = mock(JobClaimStore.class);
    assertFalse(newAttempt().isCurrent(store));
    attempt.markSuperseded();
    assertTrue(attempt.isSuperseded());
    assertFalse(attempt.isCurrent(store));
    attempt.requestCancellation();
    assertTrue(attempt.isSuperseded());
    verifyNoInteractions(store);
  }

  @Test
  void currentReadTracksRunningWithoutStickingOnPaused() {
    Attempt attempt = claimedAttempt();
    JobClaimStore store = mock(JobClaimStore.class);
    when(store.currentClaim(attempt.jobId()))
        .thenReturn(
            Optional.of(new ClaimState(JobStatus.RUNNING, 7, 0)),
            Optional.of(new ClaimState(JobStatus.PAUSED, 7, 0)),
            Optional.of(new ClaimState(JobStatus.RUNNING, 7, 0)));
    assertTrue(attempt.isCurrent(store));
    assertFalse(attempt.isCurrent(store));
    assertFalse(attempt.isSuperseded());
    assertTrue(attempt.isCurrent(store));
    verify(store, times(3)).currentClaim(attempt.jobId());
  }

  @Test
  void missingAndDifferentClaimsAreSticky() {
    for (Optional<ClaimState> state :
        List.of(
            Optional.<ClaimState>empty(), Optional.of(new ClaimState(JobStatus.RUNNING, 8, 0)))) {
      Attempt attempt = claimedAttempt();
      JobClaimStore store = mock(JobClaimStore.class);
      when(store.currentClaim(attempt.jobId())).thenReturn(state);
      assertFalse(attempt.isCurrent(store));
      assertTrue(attempt.isSuperseded());
      assertFalse(attempt.isCurrent(store));
      verify(store).currentClaim(attempt.jobId());
    }
  }

  @Test
  void storeErrorsPropagateWithoutSuperseding() {
    Attempt attempt = claimedAttempt();
    JobClaimStore store = mock(JobClaimStore.class);
    IllegalStateException failure = new IllegalStateException("store down");
    when(store.currentClaim(attempt.jobId()))
        .thenThrow(failure)
        .thenReturn(Optional.of(new ClaimState(JobStatus.RUNNING, 7, 0)));
    assertSame(failure, assertThrows(IllegalStateException.class, () -> attempt.isCurrent(store)));
    assertFalse(attempt.isSuperseded());
    assertTrue(attempt.isCurrent(store));
  }

  @Test
  void supersedingDuringReadWins() {
    Attempt attempt = claimedAttempt();
    JobClaimStore store = mock(JobClaimStore.class);
    when(store.currentClaim(attempt.jobId()))
        .thenAnswer(
            invocation -> {
              attempt.markSuperseded();
              return Optional.of(new ClaimState(JobStatus.RUNNING, 7, 0));
            });
    assertFalse(attempt.isCurrent(store));
    assertTrue(attempt.isSuperseded());
  }

  @Test
  void revokeCanFinishWhileAClaimReadIsInFlight() throws Exception {
    Attempt attempt = claimedAttempt();
    JobClaimStore store = mock(JobClaimStore.class);
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch finishRead = new CountDownLatch(1);
    when(store.currentClaim(attempt.jobId()))
        .thenAnswer(
            invocation -> {
              reading.countDown();
              assertTrue(finishRead.await(5, TimeUnit.SECONDS));
              return Optional.of(new ClaimState(JobStatus.RUNNING, 7, 0));
            });
    FutureTask<Boolean> read = new FutureTask<>(() -> attempt.isCurrent(store));
    Thread reader = new Thread(read);
    reader.start();
    try {
      assertTrue(reading.await(5, TimeUnit.SECONDS));
      attempt.revoke();
    } finally {
      finishRead.countDown();
      reader.join(5000);
    }
    assertFalse(reader.isAlive());
    assertFalse(read.get());
    assertTrue(attempt.isRevoked());
  }

  @Test
  void retainsClaimFenceAndNullableNode() {
    Attempt attempt =
        new Attempt(
            new UUID(0L, 42L), Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 7L, "node-1");
    assertEquals(7L, attempt.claimSeq());
    assertEquals("node-1", attempt.nodeId());
    Attempt withoutNode =
        new Attempt(
            new UUID(0L, 42L), Instant.EPOCH.plusSeconds(30), 30, Instant.EPOCH, 0, 7L, null);
    assertNull(withoutNode.nodeId());
  }

  @Test
  void cancellationIdentitiesAreStableAndDistinct() {
    Attempt first = newAttempt();
    Attempt second = newAttempt();
    assertNotNull(first.cancellationIdentity());
    assertNotNull(second.cancellationIdentity());
    assertSame(first.cancellationIdentity(), first.cancellationIdentity());
    assertNotSame(first.cancellationIdentity(), second.cancellationIdentity());
  }

  @Test
  void workerCanHandTimeoutBackForWatchdogToClaim() {
    Attempt attempt = newAttempt();
    assertFalse(attempt.isTimeoutHandedBack());
    assertFalse(attempt.handBackTimeoutToWatchdog());
    assertTrue(attempt.claimTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWorker());
    assertTrue(attempt.handBackTimeoutToWatchdog());
    assertTrue(attempt.isTimeoutHandedBack());
    assertFalse(attempt.claimTimeoutForWorker());
    assertFalse(attempt.handBackTimeoutToWatchdog());
    assertTrue(attempt.claimTimeoutForWatchdog());
    assertTrue(attempt.isRevoked());
    assertTrue(attempt.isSuperseded());
    assertFalse(attempt.isTimeoutHandedBack());
    assertFalse(attempt.claimTimeoutForWatchdog());
  }

  @Test
  void acknowledgedWriteBeforeHandbackKeepsWorkerOwnership() throws Exception {
    Attempt attempt = newAttempt();
    assertTrue(attempt.holdTimeoutForWorker());
    FutureTask<Boolean> decision = new FutureTask<>(attempt::needsCancelRecheckAfterFailure);
    Thread worker = new Thread(decision);
    var threads = ManagementFactory.getThreadMXBean();
    long owner = Thread.currentThread().getId();
    try {
      synchronized (attempt) {
        worker.start();
        await()
            .atMost(5, TimeUnit.SECONDS)
            .until(
                () -> {
                  var waiting = threads.getThreadInfo(worker.getId());
                  return waiting != null && waiting.getLockOwnerId() == owner;
                });
        attempt.outcome().recordWrite();
      }
      assertFalse(decision.get(5, TimeUnit.SECONDS));
      assertFalse(attempt.isTimeoutHandedBack());
      assertFalse(attempt.claimTimeoutForWatchdog());
    } finally {
      worker.join(5000);
    }
  }

  @Test
  void confirmedCancelMissAfterTheWatchdogPassedNeedsNoSecondRead() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWatchdog());
    attempt.outcome().recordRetryMiss(AttemptOutcome.Miss.CANCELED);

    assertFalse(attempt.needsCancelRecheckAfterFailure());
    assertEquals(AttemptOutcome.Miss.CANCELED, attempt.outcome().retryMiss());
    assertFalse(attempt.isTimeoutHandedBack());
  }

  @Test
  void watchdogCanClaimUnclaimedTimeoutAndExcludeWorker() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWatchdog());
    assertTrue(attempt.isRevoked());
    assertTrue(attempt.isSuperseded());
    assertFalse(attempt.claimTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWatchdog());
    assertFalse(attempt.handBackTimeoutToWatchdog());
    assertFalse(attempt.isTimeoutHandedBack());
  }

  @Test
  void watchdogPassingWorkerPreventsHandBack() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWatchdog());
    assertFalse(attempt.isRevoked());
    assertFalse(attempt.claimTimeoutForWatchdog());
    assertFalse(attempt.isRevoked());
    assertFalse(attempt.handBackTimeoutToWatchdog());
    assertFalse(attempt.isTimeoutHandedBack());
    assertFalse(attempt.claimTimeoutForWorker());
  }

  @Test
  void holdTimeoutForWorkerClaimsUnclaimedTimeout() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.holdTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWatchdog());
    assertFalse(attempt.isRevoked());
  }

  @Test
  void holdTimeoutForWorkerKeepsWorkerOwnership() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWorker());
    assertTrue(attempt.holdTimeoutForWorker());
  }

  @Test
  void holdTimeoutForWorkerKeepsOwnershipAfterWatchdogPassed() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWorker());
    assertFalse(attempt.claimTimeoutForWatchdog());
    assertTrue(attempt.holdTimeoutForWorker());
  }

  @Test
  void holdTimeoutForWorkerRejectsWatchdogOwnership() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWatchdog());
    assertFalse(attempt.holdTimeoutForWorker());
  }

  @Test
  void holdTimeoutForWorkerRejectsHandedBackTimeout() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.claimTimeoutForWorker());
    assertTrue(attempt.handBackTimeoutToWatchdog());
    assertFalse(attempt.holdTimeoutForWorker());
  }

  @Test
  void requestUserCancel_setsUserAndGeneralCancelFlags() {
    // A user stop sets both the user flag and the general cancellation flag.
    Attempt attempt = newAttempt();
    assertFalse(attempt.isUserCancelRequested());
    attempt.requestUserCancel();
    attempt.requestCancellation();
    assertTrue(attempt.isUserCancelRequested());
    assertTrue(attempt.isCancellationRequested());
  }

  @Test
  void requestCancellation_isNotAUserCancel() {
    // A timeout stop does not masquerade as a user cancellation.
    Attempt attempt = newAttempt();
    attempt.requestCancellation();
    assertTrue(attempt.isCancellationRequested());
    assertFalse(attempt.isUserCancelRequested());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void revocationDuringFailureCancelCheckPreservesTheDurableVerdict(boolean confirmed) {
    Attempt attempt = newAttempt();
    attempt.requestUserCancel();
    AtomicInteger reads = new AtomicInteger();
    var source =
        attempt.classifyFailure(
            true,
            new InterruptedException(),
            () -> {
              assertFalse(Thread.holdsLock(attempt));
              reads.incrementAndGet();
              attempt.revoke();
              return confirmed;
            });
    assertEquals(1, reads.get());
    assertEquals(
        confirmed ? Attempt.FailureSource.USER_CANCEL : Attempt.FailureSource.SUPERSEDED, source);
  }

  @Test
  void timeoutRequestExaminesTheFailureOutsideTheClaimMonitor() {
    Attempt attempt = newAttempt();
    attempt.requestCancellation();
    RuntimeException failure = mock(RuntimeException.class);
    when(failure.getCause())
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(attempt));
              return null;
            });
    assertEquals(
        Attempt.FailureSource.WORKER,
        attempt.classifyFailure(
            true,
            failure,
            () -> {
              throw new AssertionError("unexpected cancel read");
            }));
    verify(failure).getCause();
  }

  @Test
  void shutdownRevokesBeforeCancelingTheFutureOutsideTheClaimMonitor() {
    Attempt attempt = newAttempt();
    assertTrue(attempt.markBodyStarted());
    Future<?> future = mock(Future.class);
    when(future.cancel(true))
        .thenAnswer(
            call -> {
              assertFalse(Thread.holdsLock(attempt));
              assertTrue(attempt.isRevoked());
              return true;
            });
    attempt.stopForShutdown(future);
    verify(future).cancel(true);
  }

  @Test
  void cancellationBeforeStartPreventsBodyAndNeverInterrupts() {
    Attempt attempt = newAttempt();
    Future<?> future = mock(Future.class);
    when(future.cancel(false)).thenReturn(true, false);
    assertTrue(attempt.cancelExecution(future));
    assertFalse(attempt.cancelExecution(future));
    assertFalse(attempt.markBodyStarted());
    verify(future, times(2)).cancel(false);
  }

  @Test
  void onlyRunningBodyCanBeInterrupted() {
    Attempt attempt = newAttempt();
    Future<?> future = mock(Future.class);
    when(future.cancel(true)).thenReturn(true);
    assertTrue(attempt.markBodyStarted());
    assertTrue(attempt.cancelExecution(future));
    verify(future).cancel(true);
    attempt.markBodyFinished();
    assertFalse(attempt.markBodyStarted());
    assertFalse(attempt.cancelExecution(future));
    verify(future).cancel(false);
  }

  @Test
  void finishedBodyCanStartAgainUntilCancelledBetweenBodies() {
    Attempt attempt = newAttempt();
    Future<?> future = mock(Future.class);
    assertTrue(attempt.markBodyStarted());
    attempt.markBodyFinished();
    assertTrue(attempt.markBodyStarted());
    attempt.markBodyFinished();
    attempt.cancelExecution(future);
    assertFalse(attempt.markBodyStarted());
    verify(future).cancel(false);
  }

  @Test
  void cancellationAfterLastBodyPreventsAnyLaterStart() {
    Attempt attempt = newAttempt();
    Future<?> future = mock(Future.class);
    assertTrue(attempt.markBodyStarted());
    attempt.markBodyFinished();
    attempt.cancelExecution(future);
    attempt.markBodyFinished();
    assertFalse(attempt.markBodyStarted());
    verify(future).cancel(false);
  }

  @Test
  void racingCancellationCannotInterruptAfterGateCloses() throws Exception {
    for (int iteration = 0; iteration < 100; iteration++) {
      Attempt attempt = newAttempt();
      CountDownLatch bodyStarted = new CountDownLatch(1);
      CountDownLatch race = new CountDownLatch(1);
      CountDownLatch finished = new CountDownLatch(1);
      boolean cancelDuringBody = iteration % 3 == 0;
      boolean cancelAfterBody = iteration % 3 == 1;
      CountDownLatch cancelled = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      FutureTask<Void> future =
          new FutureTask<>(
              () -> {
                try {
                  assertTrue(attempt.markBodyStarted());
                  bodyStarted.countDown();
                  if (cancelDuringBody) cancelled.await();
                  else race.await();
                } catch (InterruptedException expected) {
                  // Cancellation wins while the body is waiting.
                } catch (Throwable thrown) {
                  failure.set(thrown);
                } finally {
                  attempt.markBodyFinished();
                  Thread.interrupted();
                  finished.countDown();
                }
                try {
                  cancelled.await();
                  assertFalse(Thread.currentThread().isInterrupted());
                } catch (Throwable thrown) {
                  failure.set(thrown);
                }
                return null;
              });
      Thread worker = new Thread(future);
      Thread canceller =
          new Thread(
              () -> {
                try {
                  assertTrue(bodyStarted.await(5, TimeUnit.SECONDS));
                  race.countDown();
                  if (cancelAfterBody) assertTrue(finished.await(5, TimeUnit.SECONDS));
                  attempt.cancelExecution(future);
                } catch (Throwable thrown) {
                  failure.set(thrown);
                } finally {
                  cancelled.countDown();
                }
              });
      worker.setUncaughtExceptionHandler((thread, thrown) -> failure.set(thrown));
      worker.start();
      canceller.start();
      worker.join(5000);
      canceller.join(5000);
      assertFalse(worker.isAlive());
      assertFalse(canceller.isAlive());
      assertNull(failure.get(), () -> String.valueOf(failure.get()));
    }
  }

  @Test
  void cancelFoundBeforeTheWorkerStarts_onlyReleasesTheHold() {
    // No body can start once the watchdog cancelled execution, so the hold can go at once. A
    // worker that still starts handles the cancel itself.
    Attempt attempt = newAttempt();
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.cancelExecution(new FutureTask<>(() -> null));

    attempt.finishCancelFoundByTimeout();

    verify(release).run();
    verifyNoInteractions(record);
    attempt.workerStarted();
    assertFalse(attempt.markBodyStarted());
    assertTrue(attempt.claimCancelFinish());
  }

  @Test
  void cancelFoundBeforeTheWorkerStarts_keepsTheHoldUntilExecutionIsCancelled() {
    // Without cancelExecution a worker could still start the body, so the hold must stay.
    Attempt attempt = newAttempt();
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);

    attempt.finishCancelFoundByTimeout();

    verifyNoInteractions(record, release);
    attempt.workerStarted();
    assertTrue(attempt.markBodyStarted());
  }

  @Test
  void cancelFoundAfterTheWorkerEnded_isFinishedOnceByTheWatchdog() {
    Attempt attempt = newAttempt();
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    assertFalse(attempt.workerEnded());

    attempt.finishCancelFoundByTimeout();
    attempt.finishCancelFoundByTimeout();

    verify(record).run();
    verify(release).run();
    assertFalse(attempt.claimCancelFinish());
  }

  @Test
  void cancelFoundWhileTheWorkerRuns_isLeftToTheWorker() {
    Attempt attempt = newAttempt();
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();

    attempt.finishCancelFoundByTimeout();

    verifyNoInteractions(record, release);
    AtomicInteger deliveries = new AtomicInteger();
    Runnable finish =
        () -> {
          assertFalse(Thread.holdsLock(attempt));
          deliveries.incrementAndGet();
        };
    attempt.workerEnded(finish);
    assertEquals(1, deliveries.get());
    attempt.workerEnded(finish);
    assertEquals(1, deliveries.get());
    attempt.finishCancelFoundByTimeout();
    verifyNoInteractions(record, release);
  }

  @Test
  void cancelLeftToTheWorker_canBeClaimedByItsOwnCancelHandlingOnce() {
    Attempt attempt = newAttempt();
    attempt.workerStarted();
    attempt.finishCancelFoundByTimeout();

    assertTrue(attempt.claimCancelFinish());
    assertFalse(attempt.claimCancelFinish());
    assertFalse(attempt.workerEnded());
  }

  @Test
  void cancelTheWorkerHandled_isNotFinishedAgain() {
    Attempt attempt = newAttempt();
    Runnable record = mock(Runnable.class);
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(record, release);
    attempt.workerStarted();
    assertTrue(attempt.claimCancelFinish());

    attempt.finishCancelFoundByTimeout();

    assertFalse(attempt.workerEnded());
    attempt.finishCancelFoundByTimeout();
    verifyNoInteractions(record, release);
  }

  @Test
  void failingRecordStillReleasesTheHold() {
    Attempt attempt = newAttempt();
    Runnable release = mock(Runnable.class);
    attempt.attachCancelFinish(
        () -> {
          throw new IllegalStateException("store down");
        },
        release);
    attempt.workerStarted();
    attempt.workerEnded();

    attempt.finishCancelFoundByTimeout();

    verify(release).run();
  }

  @Test
  void workerAndWatchdogRacingOverACancel_finishItExactlyOnce() throws Exception {
    for (int iteration = 0; iteration < 500; iteration++) {
      Attempt attempt = newAttempt();
      AtomicInteger finishes = new AtomicInteger();
      attempt.attachCancelFinish(finishes::incrementAndGet, () -> {});
      attempt.workerStarted();
      boolean workerSeesCancel = iteration % 2 == 0;
      CountDownLatch go = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      Thread worker =
          new Thread(
              () -> {
                try {
                  assertTrue(go.await(5, TimeUnit.SECONDS));
                  if (workerSeesCancel && attempt.claimCancelFinish()) finishes.incrementAndGet();
                  if (attempt.workerEnded()) finishes.incrementAndGet();
                } catch (Throwable thrown) {
                  failure.set(thrown);
                }
              });
      Thread watchdog =
          new Thread(
              () -> {
                try {
                  assertTrue(go.await(5, TimeUnit.SECONDS));
                  attempt.finishCancelFoundByTimeout();
                } catch (Throwable thrown) {
                  failure.set(thrown);
                }
              });
      worker.start();
      watchdog.start();
      go.countDown();
      worker.join(5000);
      watchdog.join(5000);
      assertFalse(worker.isAlive());
      assertFalse(watchdog.isAlive());
      assertNull(failure.get(), () -> String.valueOf(failure.get()));
      assertEquals(1, finishes.get(), "iteration " + iteration);
    }
  }
}
