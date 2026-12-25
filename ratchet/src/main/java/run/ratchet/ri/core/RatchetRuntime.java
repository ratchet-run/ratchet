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

import com.cronutils.model.Cron;
import jakarta.annotation.Priority;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.core.internal.BatchRecoveryTimer;
import run.ratchet.ri.core.internal.CancelRequestRelay;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.EngineScheduler;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.LogPurgeTimer;
import run.ratchet.ri.core.internal.NodeLiveness;
import run.ratchet.ri.core.internal.OrphanRecoveryTimer;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.migration.SchemaInitializationException;
import run.ratchet.store.spi.JobAuditStore;

/** Framework-neutral owner of one scheduler runtime. A stopped runtime is terminal. */
public final class RatchetRuntime implements RatchetLifecycle, AutoCloseable {
  private static final Logger log = Logger.getLogger(RatchetRuntime.class);

  private final Poller poller;
  private final RecurringScheduler recurringScheduler;
  private final OrphanRecoveryTimer orphanRecoveryTimer;
  private final BatchRecoveryTimer batchRecoveryTimer;
  private final CancelRequestRelay cancelRequestRelay;
  private final JobStateFlusher jobStateFlusher;
  private final DeadLetterService deadLetterService;
  private final DurableTerminalEvents durable;
  private final JobArchivingService jobArchivingService;
  private final LogPurgeTimer logPurgeTimer;
  private final PollerWakeupListener pollerWakeupListener;
  private final ExecutorProvider executorProvider;
  private final NodeIdentityProvider nodeIdentityProvider;
  private final NodeLiveness nodeLiveness;
  private final DrainController drainController;
  private final RatchetOptions options;
  private final JobExecutionCoordinator jobExecutionCoordinator;
  private final ClusterCoordinator clusterCoordinator;
  private final Supplier<List<SchedulerLifecycleHook>> lifecycleHooks;
  private final Consumer<SchedulerLifecycleHook> releaseHook;
  private final Runnable beforeWorkers;
  private Runnable engineReady = () -> {};
  private volatile List<SchedulerLifecycleHook> resolvedHooks;
  private volatile List<SchedulerLifecycleHook> startedHooks = List.of();
  private volatile boolean shutdownComplete;
  private Error firstStopError;
  private volatile boolean started;
  private boolean startupAttempted;
  private JobLogBuffer logs;

  private volatile Duration shutdownTimeout = Duration.ZERO;

  private static final Comparator<SchedulerLifecycleHook> HOOK_ORDER =
      Comparator.comparingInt(RatchetRuntime::priorityValue)
          .thenComparing(RatchetRuntime::hookSortName);

  public RatchetRuntime(
      Poller poller,
      RecurringScheduler recurringScheduler,
      OrphanRecoveryTimer orphanRecoveryTimer,
      BatchRecoveryTimer batchRecoveryTimer,
      CancelRequestRelay cancelRequestRelay,
      JobStateFlusher jobStateFlusher,
      DeadLetterService deadLetterService,
      @Nullable DurableTerminalEvents durable,
      JobArchivingService jobArchivingService,
      LogPurgeTimer logPurgeTimer,
      PollerWakeupListener pollerWakeupListener,
      ExecutorProvider executorProvider,
      NodeIdentityProvider nodeIdentityProvider,
      NodeLiveness nodeLiveness,
      DrainController drainController,
      RatchetOptions options,
      JobExecutionCoordinator jobExecutionCoordinator,
      ClusterCoordinator clusterCoordinator,
      Supplier<List<SchedulerLifecycleHook>> lifecycleHooks,
      Consumer<SchedulerLifecycleHook> releaseHook,
      Runnable beforeWorkers) {
    this.poller = poller;
    this.recurringScheduler = recurringScheduler;
    this.orphanRecoveryTimer = orphanRecoveryTimer;
    this.batchRecoveryTimer = batchRecoveryTimer;
    this.cancelRequestRelay = cancelRequestRelay;
    this.jobStateFlusher = jobStateFlusher;
    this.deadLetterService = deadLetterService;
    this.durable = durable;
    this.jobArchivingService = jobArchivingService;
    this.logPurgeTimer = logPurgeTimer;
    this.pollerWakeupListener = pollerWakeupListener;
    this.executorProvider = executorProvider;
    this.nodeIdentityProvider = nodeIdentityProvider;
    this.nodeLiveness = nodeLiveness;
    this.drainController = drainController;
    this.options = options;
    this.jobExecutionCoordinator = jobExecutionCoordinator;
    this.clusterCoordinator = clusterCoordinator;
    this.lifecycleHooks = lifecycleHooks;
    this.releaseHook = releaseHook;
    this.beforeWorkers = beforeWorkers;
  }

  public void configureLogs(
      JobLoggerFactory factory,
      JobAuditStore store,
      BatchCompletionTransaction transactions,
      MetricsCollector metrics) {
    if (factory instanceof DefaultJobLoggerFactory defaults)
      logs = defaults.configure(options.maintenance(), store, transactions, metrics);
  }

  /** Lets the startup thread submit work as soon as the engine can serve afterStart hooks. */
  public synchronized void setEngineReady(Runnable engineReady) {
    if (started || shutdownComplete)
      throw new IllegalStateException("Runtime already started or stopped");
    this.engineReady = engineReady;
  }

  /** Sets the drain deadline before the first start. */
  public synchronized void setShutdownTimeout(Duration timeout) {
    if (started || shutdownComplete)
      throw new IllegalStateException("Runtime already started or stopped");
    if (timeout == null || timeout.isNegative())
      throw new IllegalArgumentException("Shutdown timeout must be non-negative");
    shutdownTimeout = timeout;
  }

  @Override
  public synchronized void start() {
    if (shutdownComplete) {
      throw new IllegalStateException(
          "A stopped Ratchet runtime cannot be restarted; create a new runtime");
    }
    if (started) {
      return;
    }
    startupAttempted = true;
    String nodeId = KeyRule.NODE_ID.normalize(nodeIdentityProvider.getNodeId());
    ScheduledExecutorService durableExecutor = null;
    if (options.events().durable()) {
      if (durable == null)
        throw new IllegalStateException(
            "Durable events require EventOutboxStore and LockStore wiring");
      durable.validate();
      try {
        durableExecutor = executorProvider.getScheduledExecutor();
      } catch (RuntimeException failure) {
        throw new IllegalStateException("Durable events require a scheduled executor", failure);
      }
      if (durableExecutor == null)
        throw new IllegalStateException("Durable events require a scheduled executor");
    }
    started = true;
    boolean verifiedStore = false;
    try {
      ClassLoader loader = Thread.currentThread().getContextClassLoader();
      executorProvider.initializeApplicationClassLoader(
          loader != null ? loader : RatchetRuntime.class.getClassLoader());
      log.info("Ratchet starting");
      List<SchedulerLifecycleHook> beforeStartSucceeded =
          notifyHooks(
              "beforeStart", hooks(), SchedulerLifecycleHook::beforeStart, true, ignored -> {});

      nodeLiveness.validateStoredKeys();
      verifiedStore = true;
      beforeWorkers.run();

      // Liveness writes scheduler_node for every provider after beforeStart hooks, including
      // schema migration, succeed. The first heartbeat and the recovery of this node's own claims
      // run before permit cleanup and polling, so its previous claims and permits are reclaimed
      // before new work starts. The periodic heartbeat is the first scheduled service to start.
      nodeLiveness.init();
      orphanRecoveryTimer.cleanupOwnPermitsAtStartup(nodeId);
      orphanRecoveryTimer.releaseOwnBusinessKeyHoldsAtStartup(nodeId);

      ScheduledExecutorService scheduledExecutor =
          options.events().durable() ? durableExecutor : resolveScheduledExecutorForStartup();
      if (scheduledExecutor != null) {
        checkReleaseExecutorForStartup(scheduledExecutor);
        scheduledExecutor = new EngineScheduler(scheduledExecutor, poller);
        nodeLiveness.startHeartbeat(scheduledExecutor);
        recurringScheduler.configure(
            options.recurring().pollMs(),
            options.recurring().maxPollMs(),
            options.recurring().batchLimit());
        if (options.events().durable()) durable.start(scheduledExecutor);
        jobExecutionCoordinator.prepareGuardedOutcomeRecovery();
        if (logs != null) logs.start(scheduledExecutor, executorProvider::getReleaseExecutor);
        poller.init(scheduledExecutor);
        recurringScheduler.init(scheduledExecutor);

        orphanRecoveryTimer.start(scheduledExecutor, options.node().orphanScanIntervalSeconds());
        batchRecoveryTimer.start(scheduledExecutor);
        if (cancelRequestRelay != null) cancelRequestRelay.start(scheduledExecutor);
        jobStateFlusher.start(scheduledExecutor, executorProvider::getReleaseExecutor);

        if (options.maintenance().dlqPurgeEnabled()) {
          Cron dlqCron = RecurringScheduler.PARSER.parse(options.maintenance().dlqPurgeCron());
          deadLetterService.init(scheduledExecutor, options.maintenance().dlqPurgeDays(), dlqCron);
        }

        if (options.maintenance().jobArchiveEnabled()) {
          Cron archiveCron =
              RecurringScheduler.PARSER.parse(options.maintenance().jobArchiveCron());
          jobArchivingService.init(
              scheduledExecutor,
              true,
              options.maintenance().jobRetentionDays(),
              options.maintenance().jobArchiveBatchSize(),
              archiveCron);
        }

        if (options.maintenance().logPurgeEnabled()) {
          Cron logCron = RecurringScheduler.PARSER.parse(options.maintenance().logPurgeCron());
          logPurgeTimer.init(scheduledExecutor, options.maintenance().logRetentionDays(), logCron);
        }

        jobExecutionCoordinator.initRetryBufferDrainer(scheduledExecutor);
      }

      pollerWakeupListener.init();
      engineReady.run();

      notifyHooks(
          "afterStart",
          beforeStartSucceeded,
          SchedulerLifecycleHook::afterStart,
          false,
          succeeded -> startedHooks = List.copyOf(succeeded));
      log.info("Ratchet started");
    } catch (RuntimeException | Error failure) {
      shutdown(verifiedStore);
      throw failure;
    }
  }

  private void checkReleaseExecutorForStartup(ScheduledExecutorService scheduledExecutor) {
    ScheduledExecutorService releaseExecutor;
    try {
      releaseExecutor = executorProvider.getReleaseExecutor();
    } catch (RuntimeException e) {
      log.error(
          "Release retries are unavailable during Ratchet startup; failed releases are left to hold"
              + " expiry, start-up and stale-node clean-up, shutdown reset, and orphan recovery,"
              + " the hard-timeout watchdog writes outcomes on the scheduler instead, and periodic"
              + " state flushes and saved job logs wait until the release executor can be built.",
          e);
      return;
    }
    if (releaseExecutor == scheduledExecutor) {
      throw new IllegalStateException(
          "ExecutorProvider.getReleaseExecutor() must differ from getScheduledExecutor()");
    }
  }

  private ScheduledExecutorService resolveScheduledExecutorForStartup() {
    try {
      return executorProvider.getScheduledExecutor();
    } catch (RuntimeException e) {
      RatchetOptions.ExecutionOptions execution = options.execution();
      log.errorf(
          e,
          "Managed scheduled executor unavailable during Ratchet startup; scheduled background"
              + " services are disabled: periodic node heartbeat, polling, recurring scheduling,"
              + " orphan recovery, batch recovery, DLQ purge, job archiving, log purge, and"
              + " retry-buffer draining."
              + " Configure RatchetOptions.execution().scheduledExecutorJndi(...) to a valid"
              + " ManagedScheduledExecutorService (current scheduledExecutorJndi=%s,"
              + " jobExecutorJndi=%s, virtualExecutorJndi=%s).",
          execution.scheduledExecutorJndi(),
          execution.jobExecutorJndi(),
          execution.virtualExecutorJndi());
      return null;
    }
  }

  @Override
  public void close() {
    onShutdown();
  }

  @Override
  public void onShutdown() {
    shutdown(true);
  }

  private void shutdown(boolean canReleaseClaims) {
    List<SchedulerLifecycleHook> hooksToStop;
    boolean releaseClaims;
    synchronized (this) {
      if (shutdownComplete) {
        return;
      }
      shutdownComplete = true;
      hooksToStop = startedHooks;
      // Keep direct teardown compatible while preventing a rejected startup from resetting claims.
      releaseClaims = canReleaseClaims && (started || !startupAttempted);
    }

    log.info("Ratchet stopping");
    List<SchedulerLifecycleHook> beforeStopSucceeded =
        notifyHooks(
            "beforeStop", hooksToStop, SchedulerLifecycleHook::beforeStop, false, ignored -> {});
    // Drain before stop to prevent new claims
    stopService("drain controller", () -> drainController.setDraining(true));

    stopService("poller", poller::stop);
    stopService("recurring scheduler", recurringScheduler::stop);
    stopService("orphan recovery timer", orphanRecoveryTimer::stop);
    stopService("batch recovery timer", batchRecoveryTimer::stop);
    stopService("dead letter service", deadLetterService::stop);
    stopService("job archiving service", jobArchivingService::stop);
    stopService("log purge timer", logPurgeTimer::stop);
    // Stop background resubmission before resetting RUNNING jobs to PENDING.
    // A failed store preflight must leave the previous node's persisted claims untouched.
    if (logs != null) logs.beginDrain(System.nanoTime() + shutdownTimeout.toNanos());
    if (releaseClaims) {
      // Let the last poll finish dispatching before draining accepted jobs on the same budget.
      Duration remaining = awaitPollCycle(shutdownTimeout);
      stopService("job execution coordinator", () -> jobExecutionCoordinator.shutdown(remaining));
    }
    if (logs != null) stopService("job logs", logs::stop);
    // The relay keeps passing cancels from other nodes to bodies that run during the drain.
    if (cancelRequestRelay != null) stopService("cancel request relay", cancelRequestRelay::stop);
    stopService("checkpoint flusher", jobStateFlusher::stop);
    if (durable != null) stopService("durable terminal events", durable::stop);
    // Heartbeat until the claims are released. A draining node that stops heartbeating looks dead,
    // and another node's orphan scan would take its running jobs and charge them a crash.
    stopService("node liveness", nodeLiveness::shutdown);
    // Release transport resources after no further notifyNewWork callers can submit.
    // First-party coordinators implement SchedulerLifecycleHook and close themselves via
    // afterStop (invoked below in the hook chain). The direct fallback only fires for
    // coordinators that don't participate in the hook chain — preserves backwards-compat for
    // third-party implementations while routing the first-party coordinator close through one
    // consistent path. Coordinator close() is idempotent per SPI, so a hook implementation that
    // races a direct call is safe.
    if (clusterCoordinator != null
        && (lifecycleHooks == null || !(clusterCoordinator instanceof SchedulerLifecycleHook))) {
      stopService("cluster coordinator", clusterCoordinator::close);
    }

    notifyHooks(
        "afterStop", beforeStopSucceeded, SchedulerLifecycleHook::afterStop, false, ignored -> {});
    destroyHooks();
    if (firstStopError != null) throw firstStopError;
  }

  private Duration awaitPollCycle(Duration timeout) {
    if (timeout.isZero()) {
      return timeout;
    }
    long waitStarted = System.nanoTime();
    stopService(
        "poll cycle",
        () -> {
          if (!poller.awaitCurrentCycle(timeout)) {
            log.warn("An active poll cycle did not finish before Ratchet shutdown continued");
          }
        });
    Duration remaining = timeout.minusNanos(System.nanoTime() - waitStarted);
    return Thread.currentThread().isInterrupted() || remaining.isNegative()
        ? Duration.ZERO
        : remaining;
  }

  private synchronized List<SchedulerLifecycleHook> hooks() {
    if (lifecycleHooks == null) {
      return List.of();
    }
    if (resolvedHooks == null) {
      List<SchedulerLifecycleHook> resolved = new ArrayList<>(lifecycleHooks.get());
      resolved.sort(HOOK_ORDER);
      resolvedHooks = List.copyOf(resolved);
    }
    return resolvedHooks;
  }

  private List<SchedulerLifecycleHook> notifyHooks(
      String phase,
      List<SchedulerLifecycleHook> phaseHooks,
      Consumer<SchedulerLifecycleHook> callback,
      boolean abortOnSchemaFailure,
      Consumer<List<SchedulerLifecycleHook>> onProgress) {
    List<SchedulerLifecycleHook> succeeded = new ArrayList<>(phaseHooks.size());
    for (SchedulerLifecycleHook hook : phaseHooks) {
      try {
        callback.accept(hook);
        succeeded.add(hook);
        onProgress.accept(succeeded);
      } catch (SchemaInitializationException e) {
        if (abortOnSchemaFailure) {
          // Schema initialization failures must abort startup so the scheduler does not begin
          // claiming jobs against an unmigrated or incompatible schema.
          log.errorf(e, "Scheduler lifecycle hook failed during %s: %s", phase, e.getMessage());
          throw e;
        }
        log.warnf(e, "Scheduler lifecycle hook failed during %s: %s", phase, e.getMessage());
      } catch (Exception e) {
        // SchedulerLifecycleHook allows non-schema hook failures to warn and continue; schema
        // failures are the one startup-aborting exception because they can make job claims unsafe.
        log.warnf(e, "Scheduler lifecycle hook failed during %s: %s", phase, e.getMessage());
      }
    }
    return List.copyOf(succeeded);
  }

  private static int priorityValue(SchedulerLifecycleHook hook) {
    Priority priority = findPriority(hook.getClass());
    return priority == null ? Integer.MAX_VALUE : priority.value();
  }

  private static Priority findPriority(Class<?> type) {
    for (Class<?> current = type;
        current != null && current != Object.class;
        current = current.getSuperclass()) {
      Priority priority = current.getAnnotation(Priority.class);
      if (priority != null) {
        return priority;
      }
      priority = findInterfacePriority(current);
      if (priority != null) {
        return priority;
      }
    }
    return null;
  }

  private static Priority findInterfacePriority(Class<?> type) {
    for (Class<?> iface : type.getInterfaces()) {
      Priority priority = iface.getAnnotation(Priority.class);
      if (priority != null) {
        return priority;
      }
      priority = findInterfacePriority(iface);
      if (priority != null) {
        return priority;
      }
    }
    return null;
  }

  private static String hookSortName(SchedulerLifecycleHook hook) {
    return hook.getClass().getName();
  }

  private void stopService(String name, Runnable stopAction) {
    try {
      stopAction.run();
    } catch (Exception e) {
      log.warnf(e, "Failed to stop %s: %s", name, e.getMessage());
    } catch (Error failure) {
      if (firstStopError == null) firstStopError = failure;
      try {
        log.errorf(failure, "Failed to stop %s", name);
      } catch (RuntimeException | Error ignored) {
        // Logging must not prevent the remaining services from stopping.
      }
    }
  }

  /** Releases resolved hooks to their owning container. */
  private void destroyHooks() {
    if (lifecycleHooks == null || resolvedHooks == null) {
      return;
    }
    for (SchedulerLifecycleHook hook : resolvedHooks) {
      try {
        releaseHook.accept(hook);
      } catch (Exception e) {
        log.warnf(e, "Failed to destroy scheduler lifecycle hook: %s", e.getMessage());
      }
    }
  }
}
