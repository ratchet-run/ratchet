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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.RetryBufferManager.BufferedClaim;
import run.ratchet.ri.core.internal.EngineScheduler;
import run.ratchet.ri.core.internal.ExecutionTargetClaimPlanner;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.PoolRegistry;
import run.ratchet.store.entity.JobExecutionType;

/**
 * Periodically drains retry buffers by resubmitting jobs when executor capacity becomes available.
 * Runs on a configurable interval, defaulting to 1 second with a 50 ms floor, while respecting
 * priority ordering and drain mode.
 */
@ApplicationScoped
public class RetryBufferDrainer {

  private static final Logger log = Logger.getLogger(RetryBufferDrainer.class);

  private final AtomicBoolean started = new AtomicBoolean();
  private final Object lifecycleLock = new Object();

  private final RetryBufferManager retryBufferManager;
  private final JobSubmissionService jobSubmissionService;
  private final PoolRegistry poolRegistry;
  private final ExecutionTargetClaimPlanner claimPlanner;
  private final DrainController drainController;
  private final long drainIntervalMs;
  private final JobStateFlusher jobStateFlusher;

  @SuppressWarnings("java:S3077")
  private volatile ScheduledFuture<?> drainerTask;

  protected RetryBufferDrainer() {
    this.retryBufferManager = null;
    this.jobSubmissionService = null;
    this.poolRegistry = null;
    this.claimPlanner = null;
    this.drainController = null;
    this.jobStateFlusher = null;
    this.drainIntervalMs = 1000L;
  }

  @Inject
  public RetryBufferDrainer(
      RetryBufferManager retryBufferManager,
      JobSubmissionService jobSubmissionService,
      PoolRegistry poolRegistry,
      DrainController drainController,
      RatchetOptions options,
      JobStateFlusher jobStateFlusher) {
    this.jobStateFlusher = jobStateFlusher;
    this.retryBufferManager = retryBufferManager;
    this.jobSubmissionService = jobSubmissionService;
    this.poolRegistry = poolRegistry;
    this.claimPlanner = new ExecutionTargetClaimPlanner(poolRegistry, options);
    this.drainController = drainController;
    this.drainIntervalMs = Math.max(50L, options.retryBuffer().drainIntervalMs());
  }

  public void start(ScheduledExecutorService scheduler) {
    startPeriodic(scheduler, null);
  }

  /**
   * Each tick also retries one due guarded outcome and one due claim release inline. The release
   * executor drains the rest once it starts running tasks.
   */
  public void startWithGuardedOutcomeRecovery(
      ScheduledExecutorService scheduler, Runnable recoverGuardedOutcome) {
    startPeriodic(scheduler, recoverGuardedOutcome);
  }

  private void startPeriodic(
      ScheduledExecutorService scheduler, @Nullable Runnable recoverGuardedOutcome) {
    synchronized (lifecycleLock) {
      if (!started.compareAndSet(false, true)) {
        return;
      }

      drainerTask =
          scheduler.scheduleAtFixedRate(
              () -> tick(recoverGuardedOutcome),
              drainIntervalMs,
              drainIntervalMs,
              TimeUnit.MILLISECONDS);
    }
  }

  public void shutdown() {
    synchronized (lifecycleLock) {
      started.set(false);
      ScheduledFuture<?> task = drainerTask;
      drainerTask = null;
      if (task != null && !task.isCancelled()) {
        task.cancel(false);
        log.info("RetryBufferDrainer shutdown complete");
      }
    }
  }

  private void tick(@Nullable Runnable recoverGuardedOutcome) {
    try {
      retryRejectedFlushSafely();
    } finally {
      try {
        recoverGuardedOutcomeSafely(recoverGuardedOutcome);
      } finally {
        drainRetryBuffersSafely();
      }
    }
  }

  private void recoverGuardedOutcomeSafely(@Nullable Runnable recoverGuardedOutcome) {
    if (started.get() && recoverGuardedOutcome != null) {
      try {
        recoverGuardedOutcome.run();
      } catch (VirtualMachineError | ThreadDeath fatal) {
        throw fatal;
      } catch (RuntimeException | Error failure) {
        EngineScheduler.rethrowOutOfMemory(failure);
        log.warn("Guarded outcome recovery failed", failure);
      }
    }
  }

  private void retryRejectedFlushSafely() {
    if (jobStateFlusher == null) return;
    try {
      jobStateFlusher.retryRejectedSchedule();
    } catch (Exception e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.warn("Job state flush retry failed", e);
    }
  }

  private void drainRetryBuffersSafely() {
    try {
      drainRetryBuffers();
    } catch (Exception e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.error("Retry buffer drain failed", e);
    }
  }

  private void drainRetryBuffers() {
    if (drainController.isDraining()) {
      return;
    }

    for (JobExecutionType jobType : JobExecutionType.values()) {
      for (ExecutionTargetClaimPlanner.PoolClaimBudget budget : claimPlanner.budgets(jobType)) {
        drainRetryBufferForPool(jobType, budget);
      }
    }
  }

  private void drainRetryBufferForPool(
      JobExecutionType jobType, ExecutionTargetClaimPlanner.PoolClaimBudget budget) {
    if (drainController.isDraining()) {
      return;
    }
    int capacity = poolRegistry.availableCapacity(jobType, budget.poolName());
    if (capacity <= 0) {
      return;
    }
    // Take one snapshot per tick. Rejected/rate-limited claims can be reoffered by submission;
    // leave those for the next tick rather than polling the same claim in a tight loop.
    List<BufferedClaim> bufferedJobs =
        retryBufferManager.pollBatchFromBuffer(jobType, budget.executionTargetFilter(), capacity);
    for (int i = 0; i < bufferedJobs.size(); i++) {
      BufferedClaim buffered = bufferedJobs.get(i);
      if (drainController.isDraining() || !poolRegistry.canAcceptWork(jobType, budget.poolName())) {
        Throwable failure = requeueRemaining(bufferedJobs, i);
        if (failure instanceof Error error) throw error;
        if (failure instanceof RuntimeException exception) throw exception;
        return;
      }
      try {
        jobSubmissionService.submitBuffered(buffered.toClaimDto());
      } catch (Exception | Error e) {
        // requeueRemaining logs each claim it cannot keep, with its failure.
        OutOfMemoryError restoreOom =
            EngineScheduler.outOfMemory(requeueRemaining(bufferedJobs, i));
        if (restoreOom != null && EngineScheduler.outOfMemory(e) == null) {
          // The guard must see the memory error. It cannot carry the submit failure, because the
          // JVM can reuse OutOfMemoryError instances, so report the submit failure on its own.
          try {
            log.errorf(e, "Could not submit buffered claim %s", buffered.jobId());
          } catch (RuntimeException | OutOfMemoryError ignored) {
            // Reporting is best effort while memory is scarce.
          }
          throw restoreOom;
        }
        throw e;
      }
    }
  }

  private @Nullable Throwable requeueRemaining(List<BufferedClaim> bufferedJobs, int fromIndex) {
    Throwable firstFailure = null;
    for (int i = fromIndex; i < bufferedJobs.size(); i++) {
      BufferedClaim claim = bufferedJobs.get(i);
      Throwable failure = null;
      try {
        if (retryBufferManager.forceOffer(claim.toClaimDto())) continue;
      } catch (RuntimeException | Error ex) {
        failure = ex;
        firstFailure = preferredFailure(firstFailure, ex);
      }
      try {
        log.errorf(failure, "Could not retain claim %s; restart required", claim.jobId());
      } catch (RuntimeException | OutOfMemoryError loggingFailure) {
        firstFailure = preferredFailure(firstFailure, loggingFailure);
      }
    }
    return firstFailure;
  }

  private static Throwable preferredFailure(@Nullable Throwable kept, Throwable next) {
    if (kept == null) return next;
    if (EngineScheduler.outOfMemory(kept) != null) return kept;
    return EngineScheduler.outOfMemory(next) != null ? next : kept;
  }
}
