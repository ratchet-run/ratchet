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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;
import org.jboss.logging.Logger;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.JobStateManager;
import run.ratchet.ri.core.JobSubmissionService;
import run.ratchet.ri.core.RetryBufferDrainer;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;

/** Coordinates job submission, retry-buffer draining, and shutdown reset. */
@ApplicationScoped
public class JobExecutionCoordinator {

  private static final Logger log = Logger.getLogger(JobExecutionCoordinator.class);

  private final JobSubmissionService jobSubmissionService;
  private final JobStateManager jobStateManager;
  private final RetryBufferDrainer retryBufferDrainer;
  private final JobExecutorService jobExecutorService;
  private final JobStateFlusher jobStateFlusher;

  protected JobExecutionCoordinator() {
    this.jobSubmissionService = null;
    this.jobStateManager = null;
    this.retryBufferDrainer = null;
    this.jobExecutorService = null;
    this.jobStateFlusher = null;
  }

  @Inject
  public JobExecutionCoordinator(
      JobSubmissionService jobSubmissionService,
      JobStateManager jobStateManager,
      RetryBufferDrainer retryBufferDrainer,
      JobExecutorService jobExecutorService,
      JobStateFlusher jobStateFlusher) {
    this.jobSubmissionService = jobSubmissionService;
    this.jobStateManager = jobStateManager;
    this.retryBufferDrainer = retryBufferDrainer;
    this.jobExecutorService = jobExecutorService;
    this.jobStateFlusher = jobStateFlusher;
  }

  public void submit(JobEntity job) {
    jobSubmissionService.submit(job);
  }

  public void submit(JobClaimDto claim) {
    jobSubmissionService.submit(claim);
  }

  public void retainUnsubmittedClaim(JobClaimDto claim) {
    jobSubmissionService.retainUnsubmittedClaim(claim);
  }

  public void prepareGuardedOutcomeRecovery() {
    if (jobExecutorService instanceof DefaultJobExecutorService service) {
      service.startGuardedOutcomeRecovery();
    }
  }

  public void initRetryBufferDrainer(ScheduledExecutorService scheduler) {
    if (jobExecutorService instanceof DefaultJobExecutorService service) {
      try {
        service.watchForUnstartedTasks(scheduler);
        retryBufferDrainer.startWithGuardedOutcomeRecovery(
            scheduler, service::recoverGuardedOutcome);
      } catch (RuntimeException | Error failure) {
        service.stopStartCheck();
        service.stopGuardedOutcomeRecovery();
        throw failure;
      }
    } else {
      retryBufferDrainer.start(scheduler);
    }
  }

  public void shutdown() {
    shutdown(Duration.ZERO);
  }

  /** Stops submissions, drains accepted work, releases its claims, then cancels what is left. */
  public void shutdown(Duration timeout) {
    boolean interrupted = Thread.interrupted();
    try {
      try {
        retryBufferDrainer.shutdown();
      } finally {
        if (jobExecutorService instanceof DefaultJobExecutorService service) {
          service.stopStartCheck();
          service.stopGuardedOutcomeRecovery();
        }
      }
      if (!timeout.isZero() && !timeout.isNegative()) {
        try {
          jobExecutorService.awaitIdle(timeout);
        } catch (InterruptedException awaitInterrupted) {
          interrupted = true;
        }
      }
      if (jobExecutorService instanceof DefaultJobExecutorService service) {
        service.closeFinalizationAdmission();
        service.cancelUnstarted();
      }
      try {
        jobStateFlusher.flushAll();
      } catch (Throwable failure) {
        log.warn("Checkpoint flush during shutdown failed", failure);
      }
      // Attempt to release claims before interrupting. A successful reset fences any outcome
      // the interrupted worker tries to write and leaves attempt and crash counts unchanged.
      try {
        int reset = jobStateManager.resetRunningJobsForNode();
        log.infof("JobExecutionCoordinator shutdown - reset %s RUNNING jobs to PENDING", reset);
      } catch (RuntimeException | Error resetFailure) {
        try {
          shutdownActiveExecutions();
        } catch (RuntimeException | Error executorFailure) {
          if (executorFailure != resetFailure) resetFailure.addSuppressed(executorFailure);
        }
        throw resetFailure;
      }
      shutdownActiveExecutions();
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private void shutdownActiveExecutions() {
    int activeExecutions = jobExecutorService.shutdownActiveExecutions();
    if (activeExecutions > 0) {
      log.warnf(
          "JobExecutionCoordinator shutdown - %s active execution(s) did not stop",
          activeExecutions);
    }
  }
}
