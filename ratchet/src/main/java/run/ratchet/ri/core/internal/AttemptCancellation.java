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

import java.time.Instant;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.store.spi.JobCrudStore;

/** Settles a cancellation against this worker's claim and the outcome it has acknowledged. */
final class AttemptCancellation {
  private static final Logger log = Logger.getLogger(JobTask.class);

  private final AttemptOutcome owner;
  private final JobTask worker;
  private final @Nullable Attempt attempt;
  private final JobCrudStore store;

  AttemptCancellation(
      AttemptOutcome owner, JobTask worker, @Nullable Attempt attempt, JobCrudStore store) {
    this.owner = owner;
    this.worker = worker;
    this.attempt = attempt;
    this.store = store;
  }

  boolean stopBeforeStart(UUID jobId, @Nullable JobStatus status) {
    if (canceledUnderClaim(jobId, status)) {
      confirmed(worker.effective().instant());
      return true;
    }
    if (status != null && status != JobStatus.CANCELED) return false;
    log.infof(
        "Job %s %s before execution; not running it",
        jobId, status == null ? "no longer exists" : "was canceled under another claim");
    if (attempt != null) attempt.markSuperseded();
    return true;
  }

  boolean canceledUnderClaim(UUID jobId, @Nullable JobStatus status) {
    return status == JobStatus.CANCELED
        && AttemptOutcome.classifyMiss(store, jobId, worker.expectedClaimSeq())
            == AttemptOutcome.Miss.CANCELED;
  }

  void confirmed(Instant start) {
    if (owner.claimWorkerCancel()) worker.recordCanceledAttempt(start);
  }

  /** The watchdog or exiting worker has already claimed this cancellation. */
  void foundByWatchdog() {
    if (!owner.outcomeWritten()) worker.recordCanceledAttempt(worker.cancelStart());
  }

  void releaseEndedHold(UUID jobId, @Nullable String businessKey) {
    // The exiting worker releases the hold when it finishes a cancellation left to it.
    if (attempt != null && attempt.isCancelLeftToWorker()) return;
    if (businessKey != null
        && (owner.cancelHandled() || (attempt != null && attempt.isSuperseded()))) {
      worker.releaseHeldBusinessKey(jobId, businessKey, worker.expectedClaimSeq());
    }
  }

  /**
   * The job is already CANCELED. Retry its history once inline and retain a transient failure for
   * the history drain.
   */
  static void saveHistory(UUID jobId, Runnable save, @Nullable Runnable defer) {
    try {
      save.run();
    } catch (RuntimeException failure) {
      log.warnf(failure, "Job %s could not save its canceled execution; retrying", jobId);
      try {
        save.run();
      } catch (RuntimeException retryFailure) {
        if (defer != null && AttemptCompletions.isTransientStoreFailure(retryFailure)) {
          defer.run();
          return;
        }
        log.errorf(
            retryFailure,
            "Job %s could not save its canceled execution; its history keeps the earlier status",
            jobId);
      }
    }
  }
}
