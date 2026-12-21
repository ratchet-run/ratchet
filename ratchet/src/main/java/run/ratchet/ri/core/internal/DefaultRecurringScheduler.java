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
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RecurringJobExecutor;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.SchedulerUtils;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.RecurringJobStore;

/**
 * Polls for due recurring masters and delegates to {@link RecurringJobExecutor} to spawn children.
 * Uses a singleton lease so only one node processes recurring jobs at a time.
 */
@ApplicationScoped
public class DefaultRecurringScheduler implements RecurringScheduler {

  private static final long RETRY_DELAY_MS = 5000;
  private static final Logger log = Logger.getLogger(DefaultRecurringScheduler.class);
  private static final String LEASE_NAME = "recurringScheduler";
  private final RepeatedFailureLog cycleFailures = new RepeatedFailureLog(log);
  private final RepeatedFailureLog cleanupFailures = new RepeatedFailureLog(log);
  private final Duration leaseTtl;
  private final long renewalPeriodSeconds;

  private final AtomicBoolean started = new AtomicBoolean();
  private final Object scheduleLock = new Object();
  private final RecurringJobStore recurringJobStore;
  private final SingletonLeaseService singletonLeaseService;
  private final NodeIdentityProvider nodeIdentityProvider;
  private final RecurringJobExecutor recurringJobExecutor;
  private final RecurringRegistrationState registrationState;
  private final PollerScheduler pollerScheduler;
  private final Clock clock;

  private volatile Config config = new Config(1000, 60000, 20);
  private volatile long currentDelayMs;

  private boolean planRefused;
  private boolean cycleRunning;
  private boolean wakeupPending;

  @SuppressWarnings("java:S3077")
  private volatile Future<?> handle;

  @SuppressWarnings("java:S3077")
  private volatile ScheduledExecutorService executor;

  protected DefaultRecurringScheduler() {
    this.recurringJobStore = null;
    this.singletonLeaseService = null;
    this.nodeIdentityProvider = null;
    this.recurringJobExecutor = null;
    this.registrationState = null;
    this.pollerScheduler = null;
    this.clock = null;
    this.leaseTtl = null;
    this.renewalPeriodSeconds = 0;
  }

  @Inject
  public DefaultRecurringScheduler(
      Instance<RecurringJobStore> recurringJobStore,
      SingletonLeaseService singletonLeaseService,
      NodeIdentityProvider nodeIdentityProvider,
      RecurringJobExecutor recurringJobExecutor,
      RecurringRegistrationState registrationState,
      PollerScheduler pollerScheduler,
      Clock clock,
      RatchetOptions options) {
    this(
        recurringJobStore.isResolvable() ? recurringJobStore.get() : null,
        singletonLeaseService,
        nodeIdentityProvider,
        recurringJobExecutor,
        registrationState,
        pollerScheduler,
        clock,
        options.recurring().leaseTtlSeconds());
  }

  /** Constructor for tests that supply a store directly (or {@code null} to disable scheduling). */
  public DefaultRecurringScheduler(
      RecurringJobStore recurringJobStore,
      SingletonLeaseService singletonLeaseService,
      NodeIdentityProvider nodeIdentityProvider,
      RecurringJobExecutor recurringJobExecutor,
      RecurringRegistrationState registrationState,
      PollerScheduler pollerScheduler,
      Clock clock,
      long leaseTtlSeconds) {
    this.leaseTtl = Duration.ofSeconds(leaseTtlSeconds);
    this.renewalPeriodSeconds = Math.max(1, leaseTtlSeconds * 2 / 5);
    this.recurringJobStore = recurringJobStore;
    this.singletonLeaseService = singletonLeaseService;
    this.nodeIdentityProvider = nodeIdentityProvider;
    this.recurringJobExecutor = recurringJobExecutor;
    this.registrationState = registrationState;
    this.pollerScheduler = pollerScheduler;
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  @Override
  public long getCurrentDelayMs() {
    return currentDelayMs;
  }

  @Override
  public void configure(long minPollMs, long maxPollMs, int batchLimit) {
    this.config = new Config(minPollMs, maxPollMs, batchLimit);
  }

  @Override
  public void init(ScheduledExecutorService scheduler) {
    if (recurringJobStore == null) {
      log.info(
          "RecurringJobStore capability not advertised by the store — recurring job scheduling"
              + " is disabled");
      return;
    }
    if (!started.compareAndSet(false, true)) {
      log.warn("RecurringScheduler already initialized; skipping re-run");
      return;
    }

    executor = scheduler;
    Config snapshot = config;
    currentDelayMs = snapshot.minPollMs();
    synchronized (scheduleLock) {
      // A wake-up from another thread waits for the first scan to be planned, and replaces it.
      registrationState.schedulerStarted(this::kick);
      scheduleNextLocked(snapshot.minPollMs());
    }
    log.infof(
        "RecurringScheduler started (minPoll=%s ms, maxPoll=%s ms)",
        snapshot.minPollMs(), snapshot.maxPollMs());
  }

  /** Forces an immediate poll cycle. */
  @Override
  public void kick() {
    if (!started.get()) {
      return;
    }
    synchronized (scheduleLock) {
      if (!started.get()) {
        return;
      }
      if (cycleRunning) {
        wakeupPending = true;
        log.debug("RecurringScheduler kick coalesced into running scan");
        return;
      }
      scheduleNextLocked(config.minPollMs());
    }
    log.debug("RecurringScheduler kicked — immediate scan scheduled");
  }

  @Override
  public void stop() {
    started.set(false);
    registrationState.schedulerStopped();
    synchronized (scheduleLock) {
      wakeupPending = false;
      cancelCurrentScheduleLocked();
    }
  }

  void run() {
    Future<?> current;
    synchronized (scheduleLock) {
      if (!started.get()) {
        return;
      }
      if (cycleRunning) {
        wakeupPending = true;
        return;
      }
      cycleRunning = true;
      current = handle;
      handle = null;
    }

    long nextDelay = config.minPollMs();
    boolean reschedule = true;
    ScheduledFuture<?> renewalTask = null;
    Optional<SingletonLease> lease = Optional.empty();
    Throwable memoryFailure = null;
    try {
      lease = singletonLeaseService.tryAcquire(LEASE_NAME, leaseTtl);
      if (lease.isPresent()) {
        SingletonLease acquiredLease = lease.get();
        AtomicBoolean leaseValid = new AtomicBoolean(true);
        renewalTask =
            executor.scheduleWithFixedDelay(
                () -> renewLease(acquiredLease, leaseValid),
                renewalPeriodSeconds,
                renewalPeriodSeconds,
                TimeUnit.SECONDS);

        int processedCount =
            recurringJobExecutor.process(
                config.batchLimit(),
                KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()));

        if (!leaseValid.get()) {
          // A renewal failed mid-scan (e.g. a transient lock-store error): abandon this lease but
          // keep polling so the next cycle re-acquires the lease rather than halting the node.
          nextDelay = config.minPollMs();
        } else {
          if (processedCount > 0) {
            pollerScheduler.wakeup();
          }
          nextDelay = calculateNextDelay(processedCount);
        }
      }
      cycleFailures.succeeded();
    } catch (Exception | Error ex) {
      if (EngineScheduler.outOfMemory(ex) != null) {
        memoryFailure = ex;
        throw ex;
      }
      if (!started.get()) {
        reschedule = false;
      } else if (SchedulerUtils.isCdiContextGone(ex)) {
        // CDI context gone (e.g. Arquillian undeploy) — stop permanently, next deploy starts fresh
        started.set(false);
        reschedule = false;
        log.info("RecurringScheduler detected inactive CDI context — stopping permanently");
      } else {
        cycleFailures.failed("RecurringScheduler failed", ex);
        nextDelay = config.minPollMs();
      }
    } finally {
      try {
        cancelRenewal(renewalTask);
      } catch (Throwable failure) {
        memoryFailure = handleCleanupFailure(memoryFailure, failure);
      }
      try {
        if (lease.isPresent()) lease.get().close();
      } catch (Throwable failure) {
        memoryFailure = handleCleanupFailure(memoryFailure, failure);
      }
      finishCycle(current, nextDelay, reschedule && memoryFailure == null);
    }

    EngineScheduler.rethrowOutOfMemory(memoryFailure);
  }

  private Throwable handleCleanupFailure(Throwable memoryFailure, Throwable failure) {
    if (memoryFailure != null) {
      suppressCleanupFailure(memoryFailure, failure);
      return memoryFailure;
    }
    if (EngineScheduler.outOfMemory(failure) != null) return failure;
    try {
      cleanupFailures.failed("RecurringScheduler lease cleanup failed", failure);
    } catch (RuntimeException | Error loggingFailure) {
      return EngineScheduler.outOfMemory(loggingFailure);
    }
    return null;
  }

  private static void suppressCleanupFailure(Throwable original, Throwable failure) {
    if (failure == original) return;
    try {
      original.addSuppressed(failure);
    } catch (OutOfMemoryError ignored) {
      // Recording a suppressed failure can itself require memory.
    }
  }

  private void cancelRenewal(ScheduledFuture<?> renewalTask) {
    if (renewalTask != null && !renewalTask.isCancelled()) {
      renewalTask.cancel(false);
    }
  }

  private void finishCycle(Future<?> current, long nextDelayMs, boolean reschedule) {
    synchronized (scheduleLock) {
      cycleRunning = false;
      if (!reschedule || !started.get()) {
        wakeupPending = false;
        if (current != null) current.cancel(false);
        // A lost CDI context stops the scheduler without stop().
        if (!started.get()) cancelCurrentScheduleLocked();
        return;
      }
      long delayMs = wakeupPending ? config.minPollMs() : nextDelayMs;
      wakeupPending = false;
      try {
        scheduleNextLocked(delayMs);
      } catch (RuntimeException e) {
        EngineScheduler.rethrowOutOfMemory(e);
        if (handle == null) {
          handle = current;
          current = null;
        }
        String message = "Could not plan the next recurring scan; trying again in %s ms";
        if (planRefused || ReleaseRetries.isStopping(e, executor)) {
          log.debugf(e, message, RETRY_DELAY_MS);
        } else {
          planRefused = true;
          log.warnf(e, message, RETRY_DELAY_MS);
        }
      } finally {
        if (current != null) current.cancel(false);
      }
    }
  }

  private long calculateNextDelay(int processedCount) {
    Config snapshot = config;
    if (processedCount > 0) {
      return snapshot.minPollMs();
    }

    Optional<Instant> earliestNextFire =
        recurringJobStore.findEarliestRecurringNextFire(registrationState.firableKeys());

    if (earliestNextFire.isEmpty()) {
      return snapshot.maxPollMs();
    }

    long msUntilNextFire =
        Duration.between(Instant.now(effective()), earliestNextFire.get()).toMillis();

    long targetDelay = Math.max(msUntilNextFire - 500, snapshot.minPollMs());
    return Math.min(targetDelay, snapshot.maxPollMs());
  }

  private Clock effective() {
    if (clock == null) {
      throw new IllegalStateException("RecurringScheduler clock was not initialized");
    }
    return clock;
  }

  private void renewLease(SingletonLease lease, AtomicBoolean leaseValid) {
    // Don't close the lease here — the run() finally block holds the sole close site to avoid
    // double-unlock on stores that don't ownership-verify (which could release a peer node's
    // lock between our first close and the redundant second one).
    try {
      if (!lease.renew(leaseTtl)) {
        log.warnf("RecurringScheduler could not renew singleton lease %s", lease.name());
        leaseValid.set(false);
      }
    } catch (Exception | Error e) {
      leaseValid.set(false);
      EngineScheduler.rethrowOutOfMemory(e);
      log.warnf(e, "RecurringScheduler lease renewal failed for %s", lease.name());
    }
  }

  private void scheduleNextLocked(long delayMs) {
    if (!started.get()) {
      return;
    }
    currentDelayMs = delayMs;
    Future<?> previous = handle;
    // Repeat until the next plan is accepted so a refusal does not end the scans.
    handle =
        executor.scheduleWithFixedDelay(this::run, delayMs, RETRY_DELAY_MS, TimeUnit.MILLISECONDS);
    planRefused = false;
    if (previous != null) previous.cancel(false);
  }

  private void cancelCurrentScheduleLocked() {
    Future<?> currentHandle = handle;
    if (currentHandle != null && !currentHandle.isDone()) {
      currentHandle.cancel(false);
    }
    handle = null;
  }

  private record Config(long minPollMs, long maxPollMs, int batchLimit) {}
}
