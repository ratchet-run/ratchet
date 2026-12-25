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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.jboss.logging.Logger;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.ResourcePermitService;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.NodeStore;
import run.ratchet.store.spi.OrphanRecovery;

/**
 * Timer that periodically recovers orphaned jobs from crashed nodes.
 *
 * <p>An orphaned job is one stuck in RUNNING status on a node whose heartbeat has gone stale.
 * Without periodic recovery, these jobs would remain stuck until a node restart.
 *
 * <p>Each scan charges a separate crash budget. Exhausted claims are failed through the fenced
 * completion path, including failure callbacks when payload hydration succeeds. Each page's
 * exhausted claims are tried in a random order.
 *
 * <p>A node killed during its own scan leaves the lease held. Other nodes release it once the
 * holder's heartbeat is older than the orphan grace, instead of waiting for the lease TTL.
 *
 * @see BatchRecoveryTimer
 */
public class OrphanRecoveryTimer {

  private static final Logger log = Logger.getLogger(OrphanRecoveryTimer.class);
  private static final int MAX_STARTUP_CLEANUP_ATTEMPTS = 3;
  private static final String LEASE_NAME = "orphanRecovery";

  static final int EXPIRED_HOLD_LIMIT = 500;
  static final int ORPHAN_PAGE_SIZE = 500;
  static final int MAX_ORPHAN_PAGES_PER_SCAN = 20;
  static final Duration ORPHAN_SCAN_BUDGET = Duration.ofSeconds(10);
  private static final Duration SUBMIT_SCAN_BUDGET = Duration.ofSeconds(5);
  private static final Duration MIN_SUBMIT_GRACE = Duration.ofMinutes(10);
  static final int STALE_EXECUTION_LIMIT = 500;
  private final JobBulkStore jobBulkStore;
  private final JobCrudStore jobCrudStore;
  private final PostExecutionHandler lifecycleFacade;
  private final BiConsumer<JobEntity, Throwable> failureCallback;
  private final ErrorSanitizer errorSanitizer;
  private final int maxCrashRedeliveries;
  private final NodeStore nodeStore;
  private final ResourcePermitService resourcePermitService;
  private final SingletonLeaseService singletonLeaseService;
  private final long orphanGraceSeconds;
  private final Clock clock;
  private final Random random;
  private JobQueryStore queryStore;
  private Consumer<JobMetadata> cancelChain;
  private Predicate<UUID> cancelJob;
  private final Object scanMonitor = new Object();

  /** Submissions that could not be cancelled, oldest failure first. Guarded by scanMonitor. */
  private final List<UUID> failedSubmissions = new ArrayList<>();

  private volatile ScheduledFuture<?> handle;
  private volatile String localNodeId;
  private final Duration leaseTtl;

  protected OrphanRecoveryTimer() {
    this.jobBulkStore = null;
    this.jobCrudStore = null;
    this.lifecycleFacade = null;
    this.failureCallback = null;
    this.errorSanitizer = null;
    this.maxCrashRedeliveries = 0;
    this.nodeStore = null;
    this.resourcePermitService = null;
    this.singletonLeaseService = null;
    this.orphanGraceSeconds = 0;
    this.clock = null;
    this.random = null;
    this.leaseTtl = null;
  }

  public OrphanRecoveryTimer(
      JobBulkStore jobBulkStore,
      JobCrudStore jobCrudStore,
      NodeStore nodeStore,
      ResourcePermitService resourcePermitService,
      SingletonLeaseService singletonLeaseService,
      PostExecutionHandler lifecycleFacade,
      BiConsumer<JobEntity, Throwable> failureCallback,
      ErrorSanitizer errorSanitizer,
      int maxCrashRedeliveries,
      long orphanGraceSeconds,
      long leaseTtlSeconds,
      Clock clock) {
    this(
        jobBulkStore,
        jobCrudStore,
        nodeStore,
        resourcePermitService,
        singletonLeaseService,
        lifecycleFacade,
        failureCallback,
        errorSanitizer,
        maxCrashRedeliveries,
        orphanGraceSeconds,
        leaseTtlSeconds,
        clock,
        new Random());
  }

  OrphanRecoveryTimer(
      JobBulkStore jobBulkStore,
      JobCrudStore jobCrudStore,
      NodeStore nodeStore,
      ResourcePermitService resourcePermitService,
      SingletonLeaseService singletonLeaseService,
      PostExecutionHandler lifecycleFacade,
      BiConsumer<JobEntity, Throwable> failureCallback,
      ErrorSanitizer errorSanitizer,
      int maxCrashRedeliveries,
      long orphanGraceSeconds,
      long leaseTtlSeconds,
      Clock clock,
      Random random) {
    this.jobBulkStore = Objects.requireNonNull(jobBulkStore, "jobBulkStore must not be null");
    this.jobCrudStore = Objects.requireNonNull(jobCrudStore, "jobCrudStore must not be null");
    this.nodeStore = Objects.requireNonNull(nodeStore, "nodeStore must not be null");
    this.resourcePermitService =
        Objects.requireNonNull(resourcePermitService, "resourcePermitService must not be null");
    this.lifecycleFacade =
        Objects.requireNonNull(lifecycleFacade, "lifecycleFacade must not be null");
    this.failureCallback =
        Objects.requireNonNull(failureCallback, "failureCallback must not be null");
    this.errorSanitizer = Objects.requireNonNull(errorSanitizer, "errorSanitizer must not be null");
    this.maxCrashRedeliveries = maxCrashRedeliveries;
    this.singletonLeaseService = singletonLeaseService;
    this.orphanGraceSeconds = orphanGraceSeconds;
    this.leaseTtl = Duration.ofSeconds(leaseTtlSeconds);
    this.clock = clock;
    this.random = Objects.requireNonNull(random, "random must not be null");
  }

  /** Enables interrupted submission cleanup when the store supports job searches. */
  public void configureSubmitRecovery(
      JobQueryStore queryStore, Consumer<JobMetadata> cancelChain, Predicate<UUID> cancelJob) {
    this.queryStore = queryStore;
    this.cancelChain = cancelChain;
    this.cancelJob = cancelJob;
  }

  /** Runs once at start-up before the node claims work. Each attempt is its own store call. */
  public int cleanupOwnPermitsAtStartup(String nodeId) {
    if (resourcePermitService == null) {
      throw new IllegalStateException("OrphanRecoveryTimer dependencies are not initialized");
    }
    for (int attempt = 1; ; attempt++) {
      try {
        int deleted = resourcePermitService.cleanupOrphanedPermits(List.of(nodeId));
        localNodeId = nodeId;
        if (deleted > 0) {
          log.infof("Deleted %s permit(s) left under node %s by an earlier run", deleted, nodeId);
        }
        return deleted;
      } catch (RatchetTransientStoreException e) {
        log.warnf(
            e,
            "Transient startup permit cleanup failure for node %s on attempt %s/%s",
            nodeId,
            attempt,
            MAX_STARTUP_CLEANUP_ATTEMPTS);
        if (attempt == MAX_STARTUP_CLEANUP_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  public int releaseOwnBusinessKeyHoldsAtStartup(String nodeId) {
    if (jobBulkStore == null) {
      throw new IllegalStateException("OrphanRecoveryTimer dependencies are not initialized");
    }
    for (int attempt = 1; ; attempt++) {
      try {
        int deleted = jobBulkStore.releaseBusinessKeyHolds(List.of(nodeId));
        if (deleted > 0) {
          log.infof(
              "Released %s business-key hold(s) left under node %s by an earlier run",
              deleted, nodeId);
        }
        return deleted;
      } catch (RatchetTransientStoreException e) {
        log.warnf(
            e,
            "Transient startup business-key hold cleanup failure for node %s on attempt %s/%s",
            nodeId,
            attempt,
            MAX_STARTUP_CLEANUP_ATTEMPTS);
        if (attempt == MAX_STARTUP_CLEANUP_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  public synchronized void start(ScheduledExecutorService executor, long intervalSeconds) {
    if (handle != null) {
      handle.cancel(false);
    }
    handle =
        executor.scheduleAtFixedRate(
            this::recoverNow, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    log.infof(
        "Initialized orphan recovery timer — scanning every %ss (grace=%ss)",
        intervalSeconds, orphanGraceSeconds);
  }

  public synchronized void stop() {
    ScheduledFuture<?> current = handle;
    handle = null;
    if (current != null) {
      current.cancel(false);
    }
  }

  /**
   * Runs one recovery scan immediately through the same path used by the scheduled timer.
   *
   * @apiNote Internal orchestration seam for deterministic runtime diagnostics and integration
   *     tests. Applications must not invoke this method.
   */
  public void recoverNow() {
    synchronized (scanMonitor) {
      // Only the owner knows which of its worker bodies are still running. Every live node
      // sweeps its own permits, including nodes that did not win the orphan-recovery lease.
      if (localNodeId != null) {
        try {
          resourcePermitService.sweepUnownedPermits(localNodeId);
        } catch (RuntimeException e) {
          EngineScheduler.rethrowOutOfMemory(e);
          log.warn("Local resource permit sweep failed; the next scan will retry", e);
        }
      }
      try {
        if (singletonLeaseService != null) {
          Optional<SingletonLease> lease = singletonLeaseService.tryAcquire(LEASE_NAME, leaseTtl);
          if (lease.isEmpty()) {
            List<String> releasedNodeIds = releaseLeaseHeldByStaleNodes();
            if (!releasedNodeIds.isEmpty()) {
              lease = singletonLeaseService.tryAcquire(LEASE_NAME, leaseTtl);
              if (lease.isPresent()) {
                log.infof(
                    "Orphan recovery lease acquired after releasing holds by stale node(s) %s",
                    releasedNodeIds);
              }
            }
          }
          if (lease.isEmpty()) {
            log.debug("Orphan recovery skipped - singleton lease held by another node");
            return;
          }

          try (SingletonLease ignored = lease.get()) {
            recoverOrphansWithLease();
          }
          return;
        }

        recoverOrphansWithLease();
      } catch (RatchetTransientStoreException e) {
        EngineScheduler.rethrowOutOfMemory(e);
        log.warn("Orphan recovery scan hit a transient store failure; the next scan will retry", e);
      } catch (Exception e) {
        EngineScheduler.rethrowOutOfMemory(e);
        log.error("Orphan recovery scan failed", e);
      }
    }
  }

  private List<String> releaseLeaseHeldByStaleNodes() {
    Instant cutoff = effective().instant().minusSeconds(orphanGraceSeconds);
    List<String> releasedNodeIds = new ArrayList<>();
    for (NodeEntity staleNode : nodeStore.findInactiveNodesSince(cutoff)) {
      String nodeId = staleNode.getId();
      if (singletonLeaseService.releaseHeldByInactiveNode(LEASE_NAME, nodeId, cutoff)) {
        releasedNodeIds.add(nodeId);
      }
    }
    return releasedNodeIds;
  }

  private void recoverOrphansWithLease() {
    if (jobBulkStore == null || nodeStore == null || resourcePermitService == null) {
      throw new IllegalStateException("OrphanRecoveryTimer dependencies are not initialized");
    }

    Instant now = effective().instant();
    Instant cutoff = now.minusSeconds(orphanGraceSeconds);
    Instant deadline = now.plus(ORPHAN_SCAN_BUDGET);
    try {
      recoverOrphans(cutoff, deadline);
      recoverInterruptedSubmissions();
    } finally {
      try {
        resourcePermitService.sweepWaiters();
      } catch (RuntimeException e) {
        EngineScheduler.rethrowOutOfMemory(e);
        log.warn("Resource waiter sweep failed; the next scan will retry", e);
      } finally {
        try {
          jobBulkStore.deleteExpiredBusinessKeyHolds(effective().instant(), EXPIRED_HOLD_LIMIT);
        } catch (RuntimeException e) {
          EngineScheduler.rethrowOutOfMemory(e);
          log.warn("Expired business-key hold cleanup failed; the next scan will retry", e);
        } finally {
          // Runs after a failed recovery step too; it only touches execution rows.
          closeStaleExecutions(cutoff);
        }
      }
    }
  }

  private record SubmissionPage(List<JobEntity> jobs, int skipped) {}

  // Isolate unreadable submissions so one bad row cannot stop recovery of every other job.
  // Finish reading before changing any rows so offsets stay valid.
  private SubmissionPage readSubmissions(
      JobFilter filter, int limit, int offset, Instant deadline) {
    try {
      return new SubmissionPage(new ArrayList<>(queryStore.searchJobs(filter, limit, offset)), 0);
    } catch (RuntimeException failure) {
      EngineScheduler.rethrowOutOfMemory(failure);
      if (!AttemptCompletions.cannotDecode(failure)
          && JobTask.findUpgradePending(failure) == null) {
        throw failure;
      }
      if (limit == 1) return new SubmissionPage(new ArrayList<>(), 1);
      if (!effective().instant().isBefore(deadline)) {
        return new SubmissionPage(new ArrayList<>(), 0);
      }
      int half = limit / 2;
      SubmissionPage left = readSubmissions(filter, half, offset, deadline);
      if (!effective().instant().isBefore(deadline)) return left;
      SubmissionPage right = readSubmissions(filter, limit - half, offset + half, deadline);
      left.jobs().addAll(right.jobs());
      return new SubmissionPage(left.jobs(), left.skipped() + right.skipped());
    }
  }

  private void recoverInterruptedSubmissions() {
    if (queryStore == null) {
      return;
    }
    Instant now = effective().instant();
    Instant deadline = now.plus(SUBMIT_SCAN_BUDGET);
    // The heartbeat grace can be a few seconds. Allow time for even a large, slow submission.
    Instant cutoff = now.minusSeconds(Math.max(orphanGraceSeconds, MIN_SUBMIT_GRACE.toSeconds()));
    JobFilter filter =
        JobFilter.builder()
            .statuses(JobStatus.PENDING, JobStatus.WAITING, JobStatus.PAUSED)
            .types(JobType.SINGLE)
            .scheduledAfter(ChainScheduler.RECOVERY_LOCK_TIME.minusMillis(1))
            .createdBefore(cutoff)
            .build();
    SubmissionPage page = readSubmissions(filter, ORPHAN_PAGE_SIZE, 0, deadline);
    if (page.skipped() > 0) {
      log.warnf(
          "Skipped %d unreadable submissions. Each job can be canceled by its ID", page.skipped());
    }
    List<JobEntity> candidates = page.jobs();
    failedSubmissions.retainAll(candidates.stream().map(JobEntity::getId).toList());
    // New candidates go first, then the oldest failure, so a slow failure cannot block the rest.
    candidates.sort(Comparator.comparingInt(job -> failedSubmissions.indexOf(job.getId())));
    boolean attempted = false;
    for (JobEntity job : candidates) {
      if (attempted && !effective().instant().isBefore(deadline)) {
        break;
      }
      if (!ChainScheduler.isLocked(job.getScheduledTime())) {
        continue;
      }
      attempted = true;
      try {
        JobEntity parent = jobCrudStore.findByIdLatest(job.getId()).orElse(null);
        if (parent == null
            || parent.getJobType() != JobExecutionType.SINGLE
            || !filter.statuses().contains(parent.getStatus())
            || !ChainScheduler.isLocked(parent.getScheduledTime())) {
          continue;
        }
        if (ChainScheduler.CHAIN_LOCK_TIME.equals(parent.getScheduledTime())) {
          parent.setScheduledTime(ChainScheduler.RECOVERY_LOCK_TIME);
          try {
            jobCrudStore.save(parent);
          } catch (RatchetOptimisticLockException conflict) {
            EngineScheduler.rethrowOutOfMemory(conflict);
            log.debugf("Submission %s changed during recovery, deferring", job.getId());
            continue;
          }
        }
        // A locked parent cannot finish and release or keep a child. Cancel children first
        // so the marked parent remains retryable if a child cancellation fails.
        cancelChain.accept(parent);
        if (cancelJob.test(job.getId())) {
          log.warnf("Canceled interrupted submission %s and its dependants", job.getId());
        }
      } catch (RuntimeException failure) {
        EngineScheduler.rethrowOutOfMemory(failure);
        failedSubmissions.remove(job.getId());
        failedSubmissions.add(job.getId());
        log.warnf(failure, "Could not cancel interrupted submission %s", job.getId());
      }
    }
  }

  private void recoverOrphans(Instant cutoff, Instant deadline) {
    int resetJobs = 0;
    int failedJobs = 0;
    int attemptedFailures = 0;
    int pages = 0;
    String stopReason = null;
    scan:
    for (int page = 0; page < MAX_ORPHAN_PAGES_PER_SCAN; page++) {
      if (page > 0 && effective().instant().isAfter(deadline)) {
        stopReason = "budget";
        break;
      }
      OrphanRecovery recovery =
          jobBulkStore.resetOrphanJobsBefore(cutoff, maxCrashRedeliveries, ORPHAN_PAGE_SIZE);
      pages++;
      resetJobs += recovery.reset();
      // A page defers all its exhausted claims with one timestamp, so they return together in the
      // same order. A random order stops a slow failure at the head from using the budget on
      // every scan while the claims behind it are never tried.
      List<ExhaustedOrphan> exhausted = new ArrayList<>(recovery.exhausted());
      Collections.shuffle(exhausted, random);
      for (ExhaustedOrphan orphan : exhausted) {
        if (attemptedFailures > 0 && effective().instant().isAfter(deadline)) {
          stopReason = "budget";
          break scan;
        }
        if (failExhausted(orphan)) {
          failedJobs++;
        }
        attemptedFailures++;
      }
      if (recovery.scanned() < ORPHAN_PAGE_SIZE
          || recovery.reset() + recovery.exhausted().size() == 0) {
        break;
      }
      if (pages == MAX_ORPHAN_PAGES_PER_SCAN) {
        stopReason = "page cap";
      }
    }
    if (stopReason != null) {
      log.infof(
          "Orphan recovery stopped at %s: read %s page(s), reset %s row(s), failed %s exhausted"
              + " row(s); more orphans may remain. Deferred rows return after one grace period;"
              + " the next scan continues",
          stopReason, pages, resetJobs, failedJobs);
    }
    List<NodeEntity> staleNodes = nodeStore.findInactiveNodesSince(cutoff);

    int cleanedPermits = 0;
    int deletedNodes = 0;

    if (!staleNodes.isEmpty()) {
      List<String> staleNodeIds = staleNodes.stream().map(NodeEntity::getId).toList();
      cleanedPermits = resourcePermitService.cleanupOrphanedPermits(staleNodeIds, cutoff);
      jobBulkStore.releaseBusinessKeyHolds(staleNodeIds, cutoff);
      deletedNodes = nodeStore.deleteInactiveNodesByIds(staleNodeIds, cutoff);
    }

    cleanedPermits += resourcePermitService.cleanupPermitsOfMissingNodes(cutoff);

    if (resetJobs > 0 || failedJobs > 0 || cleanedPermits > 0 || deletedNodes > 0) {
      log.infof(
          "Orphan recovery: reset %s job(s), failed %s exhausted job(s), cleaned %s permit(s),"
              + " removed %s stale node(s)",
          resetJobs, failedJobs, cleanedPermits, deletedNodes);
    }
  }

  private void closeStaleExecutions(Instant cutoff) {
    try {
      int closed = jobBulkStore.closeStaleExecutions(cutoff, STALE_EXECUTION_LIMIT);
      if (closed > 0) {
        log.infof("Orphan recovery: closed %s stale execution(s)", closed);
      }
    } catch (RuntimeException e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.warn("Stale execution cleanup failed", e);
    }
  }

  private boolean failExhausted(ExhaustedOrphan orphan) {
    boolean completed = false;
    try {
      JobEntity job;
      boolean hydrated = true;
      try {
        Optional<JobEntity> loaded = jobCrudStore.findById(orphan.jobId());
        if (loaded.isEmpty()) {
          return false;
        }
        job = loaded.get();
      } catch (Exception hydrationError) {
        EngineScheduler.rethrowOutOfMemory(hydrationError);
        log.warnf(
            hydrationError,
            "Cannot hydrate exhausted orphan %s; failing from metadata",
            orphan.jobId());
        Optional<JobMetadata> snapshot = jobCrudStore.findMetadataById(orphan.jobId());
        if (snapshot.isEmpty() || snapshot.get().getStatus() != JobStatus.RUNNING) {
          return false;
        }
        JobMetadata metadata = snapshot.get();
        job = PostExecutionHandler.completionSnapshot(metadata, metadata.getStatus());
        hydrated = false;
      }
      job.setClaimSeq(orphan.claimSeq());
      IllegalStateException failure =
          new IllegalStateException(
              "Node "
                  + (orphan.pickedBy() == null ? "unknown" : orphan.pickedBy())
                  + " stopped while running this job; crash redelivery limit ("
                  + maxCrashRedeliveries
                  + ") reached");
      String error;
      try {
        error = errorSanitizer.sanitize(failure);
      } catch (Throwable sanitizerError) {
        EngineScheduler.rethrowOutOfMemory(sanitizerError);
        log.warnf(sanitizerError, "Cannot sanitize crash failure for %s", orphan.jobId());
        error = failure.getClass().getName();
      }
      job.setLastError(error == null ? failure.getClass().getName() : error);
      job.setExecutionDurationMs(null);
      if (!lifecycleFacade.completeFailure(job, JobStatus.RUNNING, false, null)) {
        log.warnf(
            "Rejected orphan failure for job %s, stale claimSeq %s, node %s",
            orphan.jobId(), orphan.claimSeq(), orphan.pickedBy());
        return false;
      }
      completed = true;
      if (hydrated) {
        job.setStatus(JobStatus.FAILED);
        failureCallback.accept(job, failure);
      }
    } catch (Exception failure) {
      EngineScheduler.rethrowOutOfMemory(failure);
      log.errorf(failure, "Cannot fail exhausted orphan %s; next scan will retry", orphan.jobId());
    }
    return completed;
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
