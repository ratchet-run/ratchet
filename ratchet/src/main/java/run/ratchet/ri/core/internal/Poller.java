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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import org.jboss.logging.Logger;
import run.ratchet.api.CircuitBreakerProfile;
import run.ratchet.api.KeyRule;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.CircuitBreakerOpenException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.resilience.CircuitBreaker;
import run.ratchet.ri.resilience.CircuitBreakerRegistry;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.NodeTagAffinityProvider;
import run.ratchet.spi.PollingConfig;
import run.ratchet.spi.PollingDelayStrategy;
import run.ratchet.spi.PollingStrategyProvider;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.TransactionalCompletionStore;

/**
 * Claims pending jobs from the store in batches and submits them to {@link
 * JobExecutionCoordinator}. Polling frequency adapts based on job availability and thread-pool
 * utilization; see {@link PollingStrategy} for details.
 */
public class Poller {

  private static final Logger log = Logger.getLogger(Poller.class);
  private static final String CLAIM_BREAKER_NAME = "store.claim";
  private static final JobExecutionType[] POLLER_EXECUTABLE_TYPES = {
    JobExecutionType.SINGLE,
    JobExecutionType.BATCH_CHILD,
    JobExecutionType.CHAIN_STEP,
    JobExecutionType.WORKFLOW_BRANCH
  };

  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean claimingStopped = new AtomicBoolean();
  private final AtomicBoolean running = new AtomicBoolean();

  private final JobTimeoutHandler timeoutHandler;
  private final JobClaimer claimer;
  private final JobExecutionCoordinator jobExecutionCoordinator;
  private final NodeIdentityProvider nodeIdProvider;
  private final PoolRegistry poolRegistry;
  private final ExecutionTargetClaimPlanner claimPlanner;
  private final DrainController drainController;
  private final PollerScheduler pollerScheduler;
  private final RatchetOptions options;
  private final MetricsCollector metricsCollector;
  private final PollingStrategyProvider pollingStrategyProvider;
  private final NodeTagAffinityProvider tagAffinityProvider;
  private final CircuitBreaker claimCircuitBreaker;
  private final boolean claimCircuitBreakerEnabled;
  private final int batchSize;
  private final int claimHeadroomFactor;
  private final LongSupplier clockMillis;

  @SuppressWarnings("java:S3077")
  private volatile PollingDelayStrategy strategy;

  protected Poller() {
    this.timeoutHandler = null;
    this.claimer = null;
    this.jobExecutionCoordinator = null;
    this.nodeIdProvider = null;
    this.poolRegistry = null;
    this.claimPlanner = null;
    this.drainController = null;
    this.pollerScheduler = null;
    this.options = null;
    this.metricsCollector = null;
    this.pollingStrategyProvider = null;
    this.tagAffinityProvider = null;
    this.claimCircuitBreaker = null;
    this.claimCircuitBreakerEnabled = false;
    this.batchSize = 0;
    this.claimHeadroomFactor = 0;
    this.clockMillis = System::currentTimeMillis;
  }

  public Poller(
      JobClaimStore jobClaimStore,
      JobTransaction jobTransaction,
      @Nullable TransactionalCompletionStore completionStore,
      JobExecutionCoordinator jobExecutionCoordinator,
      NodeIdentityProvider nodeIdProvider,
      PoolRegistry poolRegistry,
      DrainController drainController,
      PollerScheduler pollerScheduler,
      RatchetOptions options,
      MetricsCollector metricsCollector,
      CircuitBreakerRegistry circuitBreakerRegistry,
      boolean claimCircuitBreakerEnabled,
      PollingStrategyProvider pollingStrategyProvider,
      NodeTagAffinityProvider tagAffinityProvider,
      int batchSize,
      JobTimeoutHandler timeoutHandler) {
    this(
        jobClaimStore,
        jobTransaction,
        completionStore,
        jobExecutionCoordinator,
        nodeIdProvider,
        poolRegistry,
        drainController,
        pollerScheduler,
        options,
        metricsCollector,
        circuitBreakerRegistry,
        claimCircuitBreakerEnabled,
        pollingStrategyProvider,
        tagAffinityProvider,
        batchSize,
        timeoutHandler,
        System::currentTimeMillis);
  }

  Poller(
      JobClaimStore jobClaimStore,
      JobTransaction jobTransaction,
      @Nullable TransactionalCompletionStore completionStore,
      JobExecutionCoordinator jobExecutionCoordinator,
      NodeIdentityProvider nodeIdProvider,
      PoolRegistry poolRegistry,
      DrainController drainController,
      PollerScheduler pollerScheduler,
      RatchetOptions options,
      MetricsCollector metricsCollector,
      CircuitBreakerRegistry circuitBreakerRegistry,
      boolean claimCircuitBreakerEnabled,
      PollingStrategyProvider pollingStrategyProvider,
      NodeTagAffinityProvider tagAffinityProvider,
      int batchSize,
      JobTimeoutHandler timeoutHandler,
      LongSupplier clockMillis) {
    this.timeoutHandler = timeoutHandler;
    this.claimer = new JobClaimer(jobClaimStore, jobTransaction, completionStore);
    this.jobExecutionCoordinator = jobExecutionCoordinator;
    this.nodeIdProvider = nodeIdProvider;
    this.poolRegistry = poolRegistry;
    this.claimPlanner = new ExecutionTargetClaimPlanner(poolRegistry, options);
    this.drainController = drainController;
    this.pollerScheduler = pollerScheduler;
    this.options = options;
    this.metricsCollector = metricsCollector;
    this.claimCircuitBreakerEnabled = claimCircuitBreakerEnabled;
    this.claimCircuitBreaker =
        claimCircuitBreakerEnabled && circuitBreakerRegistry != null
            ? circuitBreakerRegistry.getBreaker(
                CLAIM_BREAKER_NAME, CircuitBreakerProfile.CLAIM_PATH)
            : null;
    this.pollingStrategyProvider = pollingStrategyProvider;
    this.tagAffinityProvider = tagAffinityProvider;
    this.batchSize = batchSize;
    this.claimHeadroomFactor = Math.max(0, options.polling().claimHeadroomFactor());
    this.clockMillis = clockMillis;
  }

  public PollingStrategy.PollingStats getPollingStats() {
    PollingDelayStrategy local = strategy;
    return local instanceof PollingStrategy pollingStrategy ? pollingStrategy.getStats() : null;
  }

  /** Must be called after database migrations complete. */
  public void init(ScheduledExecutorService scheduler) {
    if (!started.compareAndSet(false, true)) {
      log.warn("Poller already initialized; skipping re-init");
      return;
    }

    this.strategy =
        pollingStrategyProvider.create(
            new PollingConfig(
                options.polling().burstDelayMs(),
                options.polling().minDelayMs(),
                options.polling().maxDelayMs(),
                options.polling().deepIdleDelayMs(),
                options.polling().deepIdleThresholdMs(),
                options.polling().idleThreshold(),
                batchSize));

    pollerScheduler.start(scheduler);
    publishClaimBreakerState();

    log.infof("Poller initialized (batch=%s)", batchSize);
  }

  public void onWakeup() {
    if (strategy != null) {
      boolean wasInDeepIdle = strategy.isInDeepIdle();
      strategy.onWakeup();
      if (wasInDeepIdle) {
        log.debug("Wakeup received - exited deep idle mode");
      } else {
        log.debug("Wakeup received - reset to minimum delay");
      }
    }
  }

  public void stop() {
    started.set(false);
    pollerScheduler.stop();
    log.info("Poller marked as stopped");
  }

  public boolean awaitCurrentCycle(Duration timeout) {
    return pollerScheduler.awaitCurrentCycle(timeout);
  }

  @SuppressWarnings("java:S1181")
  public long tick() {
    if (!started.get()) {
      return strategy != null ? strategy.getCurrentDelay() : 1000;
    }

    if (!running.compareAndSet(false, true)) {
      log.warn("tick() already running, skipping overlapping call");
      PollingDelayStrategy local = strategy;
      return local != null ? local.getCurrentDelay() : 1000;
    }

    try {
      return pollOnce();
    } catch (Throwable t) {
      if (!stopOnOutOfMemory(t)) log.error("Poller tick failed", t);
      return 5000;
    } finally {
      running.set(false);
    }
  }

  /** Returns true for memory failures, including repeats after the first report. */
  public boolean stopOnOutOfMemory(Throwable failure) {
    OutOfMemoryError oom = EngineScheduler.outOfMemory(failure);
    if (oom == null) return false;
    if (claimingStopped.compareAndSet(false, true)) {
      try {
        log.error(
            "Ratchet engine ran out of memory. This node has stopped claiming jobs and must be"
                + " restarted.",
            oom);
      } catch (RuntimeException | OutOfMemoryError ignored) {
        // Reporting is best effort while memory is scarce.
      }
      try {
        if (metricsCollector != null) metricsCollector.pollerClaimingStopped();
      } catch (RuntimeException | OutOfMemoryError ignored) {
        // A failed metric must not cancel a periodic task.
      }
    }
    return true;
  }

  private void handleJobsFound(List<JobClaimDto> claims, int jobCount) {
    for (JobClaimDto claim : claims) {
      try {
        claimer.dispatching(claim);
        jobExecutionCoordinator.submit(claim);
      } catch (RuntimeException | Error failure) {
        if (!stopOnOutOfMemory(failure)) {
          logClaimFailure(failure, "Dispatch failed for claim %s; retaining it for retry", claim);
        }
        try {
          jobExecutionCoordinator.retainUnsubmittedClaim(claim);
        } catch (RuntimeException | Error retentionFailure) {
          stopOnOutOfMemory(retentionFailure);
          logClaimFailure(retentionFailure, "Could not retain claim %s; restart required", claim);
        }
      }
    }
    log.debugv("Claimed {0} job(s) for execution", jobCount);
  }

  private void logClaimFailure(Throwable failure, String message, JobClaimDto claim) {
    try {
      log.errorf(failure, message, claim.id());
    } catch (RuntimeException | OutOfMemoryError loggingFailure) {
      stopOnOutOfMemory(loggingFailure);
    }
  }

  private long pollOnce() {
    String nodeId = KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdProvider.getNodeId());
    claimer.settle(nodeId);
    // Claims skip locked BUSY rows. If one unlocks and we claim it again, the new entry
    // replaces the old one.
    if (drainController.isDraining()) {
      log.debug("Poller skipping due to drain mode");
      return strategy.getCurrentDelay();
    }

    long pollStartTime = clockMillis.getAsLong();
    if (!hasAvailableCapacity()) {
      updateSystemLoadFactor();
      return strategy.recordPollResult(0, pollStartTime);
    }

    List<JobClaimDto> claims = new ArrayList<>();
    try {
      if (!claimingStopped.get()) claimJobsWithCircuitBreaker(claims, nodeId);
    } catch (RatchetTransientStoreException e) {
      if (stopOnOutOfMemory(e)) return 5000;
      publishClaimBreakerState();
      return handleTransientClaimFailure(pollStartTime, e);
    } catch (CircuitBreakerOpenException e) {
      if (stopOnOutOfMemory(e)) return 5000;
      publishClaimBreakerState();
      return handleOpenCircuit(pollStartTime, e);
    } finally {
      // Each store claim commits independently. A later claim failure must not discard earlier
      // work.
      if (!claims.isEmpty()) {
        handleJobsFound(claims, claims.size());
      }
    }
    publishClaimBreakerState();

    int jobCount = claims.size();

    updateSystemLoadFactor();

    if (timeoutHandler != null) {
      try {
        timeoutHandler.scanSignalTimeouts();
      } catch (Exception e) {
        if (stopOnOutOfMemory(e)) return 5000;
        log.warn("Signal timeout scan failed", e);
      }
    }

    long nextDelay = strategy.recordPollResult(jobCount, pollStartTime);

    log.debugf("Poll completed: claimed %d job(s), next delay %d ms", (long) jobCount, nextDelay);

    return nextDelay;
  }

  private boolean hasAvailableCapacity() {
    for (JobExecutionType jobType : POLLER_EXECUTABLE_TYPES) {
      if (!claimPlanner.budgets(jobType).isEmpty()) {
        return true;
      }
    }
    return false;
  }

  private List<JobClaimDto> claimJobsByTypeBudget(List<JobClaimDto> claims, String nodeId) {
    NodeTagFilter tagFilter =
        tagAffinityProvider != null ? tagAffinityProvider.tagFilter() : NodeTagFilter.NONE;
    for (JobExecutionType jobType : POLLER_EXECUTABLE_TYPES) {
      for (ExecutionTargetClaimPlanner.PoolClaimBudget budget : claimPlanner.budgets(jobType)) {
        int claimLimit = computeClaimLimit(budget.availableCapacity());
        try {
          if (claimingStopped.get()) return claims;
          List<JobClaimDto> claimed =
              claimer.claim(jobType, claimLimit, nodeId, tagFilter, budget.executionTargetFilter());
          claims.addAll(claimed);
          if (metricsCollector != null && !claimed.isEmpty()) {
            metricsCollector.jobsClaimed(jobType.name(), claimed.size());
          }
        } catch (RuntimeException | Error e) {
          if (!stopOnOutOfMemory(e)
              && e instanceof RatchetTransientStoreException
              && metricsCollector != null) {
            metricsCollector.claimTransientFailure(jobType.name());
          }
          throw e;
        }
      }
    }
    return claims;
  }

  private List<JobClaimDto> claimJobsWithCircuitBreaker(List<JobClaimDto> claims, String nodeId) {
    if (!claimCircuitBreakerEnabled || claimCircuitBreaker == null) {
      return claimJobsByTypeBudget(claims, nodeId);
    }
    try {
      return claimCircuitBreaker.execute(() -> claimJobsByTypeBudget(claims, nodeId));
    } catch (Exception e) {
      if (e instanceof RatchetTransientStoreException transientStoreException) {
        throw transientStoreException;
      }
      if (e instanceof CircuitBreakerOpenException circuitBreakerOpenException) {
        throw circuitBreakerOpenException;
      }
      if (e instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      throw new RuntimeException("Unexpected checked exception while claiming jobs", e);
    }
  }

  private long handleTransientClaimFailure(long pollStartTime, RatchetTransientStoreException e) {
    updateSystemLoadFactor();
    log.warnf("Transient claim store failure: %s", e.getMessage());
    long baseDelay = strategy.recordPollResult(0, pollStartTime);
    return Math.min(options.polling().maxDelayMs(), Math.max(baseDelay, 1L) * 2L);
  }

  private long handleOpenCircuit(long pollStartTime, CircuitBreakerOpenException e) {
    updateSystemLoadFactor();
    log.warnf("Claim path circuit breaker open: %s", e.getMessage());
    long baseDelay = strategy.recordPollResult(0, pollStartTime);
    long breakerDelay =
        claimCircuitBreaker != null ? claimCircuitBreaker.getWaitDurationMs() : baseDelay;
    return Math.min(options.polling().maxDelayMs(), Math.max(baseDelay, breakerDelay));
  }

  private int computeClaimLimit(int availableCapacity) {
    int immediateLimit = Math.min(batchSize, availableCapacity);
    if (claimHeadroomFactor <= 0 || immediateLimit >= batchSize) {
      return immediateLimit;
    }
    int reserve = Math.min(batchSize - immediateLimit, availableCapacity * claimHeadroomFactor);
    return immediateLimit + reserve;
  }

  private void updateSystemLoadFactor() {
    double totalUtilization = 0;
    int poolCount = 0;

    var healthMap = poolRegistry.getThreadPoolHealth();
    for (var health : healthMap.values()) {
      if (!health.isVirtual()) {
        totalUtilization += health.getUtilizationPercent();
        poolCount++;
      }
    }

    if (poolCount > 0) {
      double avgUtilization = totalUtilization / poolCount;
      strategy.updateSystemLoadFactor(avgUtilization);
    }
  }

  private void publishClaimBreakerState() {
    if (metricsCollector != null && claimCircuitBreakerEnabled && claimCircuitBreaker != null) {
      metricsCollector.pollerBreakerState(
          CLAIM_BREAKER_NAME, claimCircuitBreaker.getState().name());
    }
  }
}
