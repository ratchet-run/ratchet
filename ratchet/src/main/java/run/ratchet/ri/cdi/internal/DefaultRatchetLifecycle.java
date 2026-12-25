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
package run.ratchet.ri.cdi.internal;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.time.Duration;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.cdi.CdiRuntimeContextInstallation;
import run.ratchet.ri.cdi.EncryptionInstaller;
import run.ratchet.ri.cdi.PayloadMaskingPolicyInstaller;
import run.ratchet.ri.cdi.PayloadSecuritySettings;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.cdi.RatchetProducer;
import run.ratchet.ri.cdi.RecurringJobProcessor;
import run.ratchet.ri.cdi.SpiBindingLogger;
import run.ratchet.ri.cdi.internal.EngineRegistry.Claim;
import run.ratchet.ri.core.BatchCompletionTransaction;
import run.ratchet.ri.core.DefaultJobCreationService.StartGate;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.RatchetRuntime;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.internal.BatchRecoveryTimer;
import run.ratchet.ri.core.internal.CancelRequestRelay;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.DurableTerminalEvents;
import run.ratchet.ri.core.internal.JobExecutionCoordinator;
import run.ratchet.ri.core.internal.JobStateFlusher;
import run.ratchet.ri.core.internal.LogPurgeTimer;
import run.ratchet.ri.core.internal.NodeLiveness;
import run.ratchet.ri.core.internal.OrphanRecoveryTimer;
import run.ratchet.ri.core.internal.Poller;
import run.ratchet.ri.core.internal.PollerWakeupListener;
import run.ratchet.ri.security.CallerPrincipalResolution;
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.spi.JobAuditStore;

/** CDI lifecycle adapter for the shared scheduler runtime. */
@ApplicationScoped
public class DefaultRatchetLifecycle implements RatchetLifecycle {
  private static final Logger log = Logger.getLogger(DefaultRatchetLifecycle.class);
  private final RatchetLifecycle runtime;
  private final Runnable configureShutdownTimeout;
  private final Duration waitTimeout;
  private final WatchdogScheduler watchdogScheduler;
  private final StartupProgress progress;

  // Only the thread running startup reads or writes this flag.
  private static final class StartupProgress {
    boolean coreReady;
  }

  @Inject CdiRuntimeContextInstallation runtimeInstallation;
  @Inject JobExecutorService jobExecutor;
  @Inject RecurringJobProcessor recurring;
  @Inject EncryptionInstaller encryption;
  @Inject RatchetProducer producer;
  @Inject PayloadMaskingPolicyInstaller masking;
  @Inject SpiBindingLogger bindings;
  @Inject StartupReadiness readiness;

  @Inject
  void configureLogs(
      JobLoggerFactory factory,
      Instance<JobAuditStore> stores,
      BatchCompletionTransaction transactions,
      MetricsCollector metrics) {
    ((RatchetRuntime) runtime)
        .configureLogs(factory, stores.isResolvable() ? stores.get() : null, transactions, metrics);
  }

  enum State {
    NEW,
    PREPARED,
    WAITING,
    STARTING,
    STARTED,
    FAILED,
    STOPPED
  }

  // Only the owner runs startup code. Release the lock around application callbacks so other
  // threads can observe the owner, wait with a deadline, or submit once the runtime is ready.
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition completed = lock.newCondition();
  private Thread owner;
  private Thread shutdownOwner;
  private volatile State state = State.NEW;
  private RuntimeException failure;
  private boolean phaseTwoBegan;
  private volatile boolean runtimeStarted;
  private volatile boolean draining;
  private Claim claim;
  private PayloadSecuritySettings pendingSettings;
  private Runnable watchdog;

  protected DefaultRatchetLifecycle() {
    this(null, null, Duration.ZERO, WatchdogScheduler::scheduleTimer);
  }

  DefaultRatchetLifecycle(
      RatchetLifecycle runtime,
      Runnable configureShutdownTimeout,
      Duration waitTimeout,
      WatchdogScheduler watchdogScheduler) {
    this(runtime, configureShutdownTimeout, waitTimeout, watchdogScheduler, new StartupProgress());
  }

  private DefaultRatchetLifecycle(
      RatchetLifecycle runtime,
      Runnable configureShutdownTimeout,
      Duration waitTimeout,
      WatchdogScheduler watchdogScheduler,
      StartupProgress progress) {
    this.runtime = runtime;
    this.configureShutdownTimeout = configureShutdownTimeout;
    this.waitTimeout = waitTimeout;
    this.watchdogScheduler = watchdogScheduler;
    this.progress = progress;
  }

  public DefaultRatchetLifecycle(
      Poller poller,
      RecurringScheduler recurringScheduler,
      OrphanRecoveryTimer orphanRecoveryTimer,
      BatchRecoveryTimer batchRecoveryTimer,
      CancelRequestRelay cancelRequestRelay,
      JobStateFlusher jobStateFlusher,
      DeadLetterService deadLetterService,
      JobArchivingService jobArchivingService,
      LogPurgeTimer logPurgeTimer,
      PollerWakeupListener pollerWakeupListener,
      ExecutorProvider executorProvider,
      NodeIdentityProvider nodeIdentityProvider,
      NodeLiveness nodeLiveness,
      DrainController drainController,
      RatchetOptions options,
      JobExecutionCoordinator jobExecutionCoordinator,
      ClusterCoordinator clusterCoordinator) {
    this(
        poller,
        recurringScheduler,
        orphanRecoveryTimer,
        batchRecoveryTimer,
        cancelRequestRelay,
        jobStateFlusher,
        deadLetterService,
        jobArchivingService,
        logPurgeTimer,
        pollerWakeupListener,
        executorProvider,
        nodeIdentityProvider,
        nodeLiveness,
        drainController,
        options,
        jobExecutionCoordinator,
        clusterCoordinator,
        null);
  }

  public DefaultRatchetLifecycle(
      Poller poller,
      RecurringScheduler recurringScheduler,
      OrphanRecoveryTimer orphanRecoveryTimer,
      BatchRecoveryTimer batchRecoveryTimer,
      CancelRequestRelay cancelRequestRelay,
      JobStateFlusher jobStateFlusher,
      DeadLetterService deadLetterService,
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
      Instance<SchedulerLifecycleHook> lifecycleHooks) {
    this(
        poller,
        recurringScheduler,
        orphanRecoveryTimer,
        batchRecoveryTimer,
        cancelRequestRelay,
        jobStateFlusher,
        deadLetterService,
        jobArchivingService,
        logPurgeTimer,
        pollerWakeupListener,
        executorProvider,
        nodeIdentityProvider,
        nodeLiveness,
        drainController,
        options,
        jobExecutionCoordinator,
        clusterCoordinator,
        lifecycleHooks,
        null);
  }

  @Inject
  public DefaultRatchetLifecycle(
      Poller poller,
      RecurringScheduler recurringScheduler,
      OrphanRecoveryTimer orphanRecoveryTimer,
      BatchRecoveryTimer batchRecoveryTimer,
      CancelRequestRelay cancelRequestRelay,
      JobStateFlusher jobStateFlusher,
      DeadLetterService deadLetterService,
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
      Instance<SchedulerLifecycleHook> lifecycleHooks,
      DurableTerminalEvents durable) {
    this(
        new RatchetRuntime(
            poller,
            recurringScheduler,
            orphanRecoveryTimer,
            batchRecoveryTimer,
            cancelRequestRelay,
            jobStateFlusher,
            deadLetterService,
            durable,
            jobArchivingService,
            logPurgeTimer,
            pollerWakeupListener,
            executorProvider,
            nodeIdentityProvider,
            nodeLiveness,
            drainController,
            options,
            jobExecutionCoordinator,
            clusterCoordinator,
            lifecycleHooks == null ? null : () -> lifecycleHooks.stream().toList(),
            hook -> {
              if (lifecycleHooks != null) lifecycleHooks.destroy(hook);
            },
            () -> {}),
        options,
        new StartupProgress());
  }

  private DefaultRatchetLifecycle(
      RatchetRuntime runtime, RatchetOptions options, StartupProgress progress) {
    this(
        runtime,
        () -> runtime.setShutdownTimeout(options.shutdownTimeout()),
        Duration.ofSeconds(300),
        WatchdogScheduler::scheduleTimer,
        progress);
    runtime.setEngineReady(() -> progress.coreReady = true);
  }

  @Transactional(TxType.NOT_SUPPORTED)
  void autoStart() {
    startEngine(true);
  }

  @Override
  @Transactional(TxType.NOT_SUPPORTED)
  public void start() {
    startEngine(false);
  }

  private void startEngine(boolean automatic) {
    boolean needsPreparation;
    lock.lock();
    try {
      awaitStartup();
      checkTerminalState();
      if (state == State.STARTED || (automatic && state == State.WAITING)) return;
      needsPreparation = state == State.NEW;
      owner = Thread.currentThread();
      cancelWatchdog();
    } finally {
      lock.unlock();
    }

    try {
      if (needsPreparation && !prepare()) return;
      if (claim.owner()) {
        if (beginRuntime(!automatic || readiness.isReady())) {
          CallerPrincipalResolution.asSystem(this::startRuntime);
        }
        return;
      }
    } catch (Throwable cause) {
      RuntimeException recorded =
          cause instanceof RuntimeException e
              ? e
              : new IllegalStateException("Ratchet startup failed", cause);
      lock.lock();
      try {
        failure = recorded;
        if (state != State.STOPPED) state = State.FAILED;
        runtimeStarted = false;
        progress.coreReady = false;
      } finally {
        lock.unlock();
      }
      releaseSlot(recorded);
      log.error("Ratchet startup failed", cause);
      throw recorded;
    } finally {
      boolean stoppedDuringPreparation;
      lock.lock();
      try {
        if (state == State.STARTING) state = State.STARTED;
        stoppedDuringPreparation = state == State.STOPPED && !phaseTwoBegan;
        owner = null;
        completed.signalAll();
      } finally {
        lock.unlock();
      }
      if (stoppedDuringPreparation) releaseSlot(null);
    }

    // Payara can run both CDI observers on the same thread before either web listener runs.
    // Only an explicit start waits, and a timeout leaves the follower free to try again.
    if (!automatic) {
      claim.slot().awaitStarted(waitTimeout);
      lock.lock();
      try {
        checkTerminalState();
        checkFollowerSettings();
      } finally {
        lock.unlock();
      }
    }
  }

  private void startRuntime() {
    configureShutdownTimeout.run();
    if (runtimeInstallation != null) runtimeInstallation.bindRuntime(this::onShutdown, jobExecutor);
    runtime.start();
    runtimeStarted = true;
    claim.slot().publishStarted();
    if (recurring != null) {
      try {
        recurring.startRegistration();
      } catch (RuntimeException registrationFailure) {
        log.error(
            "Ratchet started but could not complete recurring job registration",
            registrationFailure);
      }
    }
  }

  String applicationName() {
    try {
      return InitialContext.doLookup("java:app/AppName");
    } catch (NamingException | RuntimeException unavailable) {
      return null;
    }
  }

  private boolean prepare() {
    Claim acquired = EngineRegistry.claim(applicationName());
    lock.lock();
    try {
      claim = acquired;
      if (state == State.STOPPED) return false;
    } finally {
      lock.unlock();
    }

    if (recurring != null) recurring.validateDeclarations();
    if (claim.owner() && recurring != null) {
      encryption.install();
      producer.registerPayloadSerializer();
      masking.install();
    }
    PayloadSecuritySettings settings =
        encryption == null
            ? PayloadSecuritySettings.NONE
            : encryption.settings(masking.beanClass());
    if (claim.owner()) {
      claim.slot().publishSettings(settings);
      if (recurring != null) bindings.logBindings();
    } else {
      log.warn(
          """
          This web module has its own CDI container, so it uses the Ratchet engine of the module \
          that started first. Jobs and @Recurring methods whose classes exist only in this module \
          cannot run, and job events reach only the other module's observers. On Payara, deploy \
          the EAR with the property fish.payara.ear-combined-cdi-deployment=true or add an EJB \
          module to give the application one CDI container.\
          """);
    }
    lock.lock();
    try {
      if (state == State.STOPPED) return false;
      if (!claim.owner()) {
        pendingSettings = settings;
        checkFollowerSettings();
      }
      state = State.PREPARED;
      return true;
    } finally {
      lock.unlock();
    }
  }

  private void releaseSlot(RuntimeException startupFailure) {
    if (claim != null && claim.owner()) {
      claim.slot().release(startupFailure);
      EngineRegistry.release(claim.slot());
    }
  }

  private boolean beginRuntime(boolean ready) {
    lock.lock();
    try {
      if (state == State.STOPPED) return false;
      if (!ready) {
        state = State.WAITING;
        log.info(
            """
            Ratchet will start when the web module starts or when the application calls \
            RatchetLifecycle.start().\
            """);
        armWatchdog();
        return false;
      }
      phaseTwoBegan = true;
      claim.slot().starting();
      state = State.STARTING;
      return true;
    } finally {
      lock.unlock();
    }
  }

  private void awaitStartup() {
    long remaining = waitTimeout.toNanos();
    while (owner != null) {
      if (owner == Thread.currentThread()) {
        throw new IllegalStateException("Ratchet startup cannot call start() recursively");
      }
      if (remaining <= 0) {
        throw new IllegalStateException(
            "Timed out waiting for Ratchet startup on thread " + owner.getName());
      }
      try {
        remaining = completed.awaitNanos(remaining);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
            "Interrupted while waiting for Ratchet startup", interrupted);
      }
    }
  }

  private void checkTerminalState() {
    if (state == State.FAILED) throw failure;
    if (state == State.STOPPED) throw new IllegalStateException("Ratchet has stopped");
  }

  @Produces
  StartGate startGate(RatchetLifecycle lifecycle) {
    // The proxy suspends the caller's transaction if submission or signal delivery starts Ratchet.
    return () -> {
      if (state != State.STARTED) startForSubmission(lifecycle);
    };
  }

  private void startForSubmission(RatchetLifecycle lifecycle) {
    lock.lock();
    try {
      if (draining) return;
      checkTerminalState();
      if (owner == Thread.currentThread()) {
        if (progress.coreReady || runtimeStarted) return;
        throw new IllegalStateException(
            "Cannot submit a job during Ratchet startup before the engine is ready");
      }
      awaitStartup();
      if (submissionReady()) return;
    } finally {
      lock.unlock();
    }

    if (readiness.isReadyForSubmission()) {
      lifecycle.start();
      return;
    }

    // Startup on another thread may have finished while the caller checked its own context.
    lock.lock();
    try {
      awaitStartup();
      if (!submissionReady()) throw notStarted();
    } finally {
      lock.unlock();
    }
  }

  private boolean submissionReady() {
    if (draining) return true;
    checkTerminalState();
    if (claim == null || claim.owner()) return runtimeStarted;
    if (!claim.slot().isStarted()) {
      throw new IllegalStateException(
          """
          The web module that runs the Ratchet engine has not started it yet. Submit jobs \
          after that module has started.\
          """);
    }
    checkFollowerSettings();
    return true;
  }

  // The lifecycle lock serializes the first comparison across start, submission and signal
  // delivery.
  private void checkFollowerSettings() {
    if (pendingSettings == null) return;
    PayloadSecuritySettings installed = claim.slot().settings();
    if (installed == null) return;
    try {
      pendingSettings.requireMatch(installed);
      pendingSettings = null;
    } catch (RuntimeException mismatch) {
      failure = mismatch;
      state = State.FAILED;
      throw mismatch;
    }
  }

  private static IllegalStateException notStarted() {
    return new IllegalStateException(
        """
        Ratchet has not started yet. Call RatchetLifecycle.start() from a @Startup @Singleton \
        or a web module's @Initialized(ApplicationScoped.class) observer.\
        """);
  }

  private void armWatchdog() {
    watchdog = watchdogScheduler.schedule(this::reportMissingStart, Duration.ofSeconds(30));
  }

  private void reportMissingStart() {
    lock.lock();
    try {
      if (state != State.WAITING || watchdog == null) return;
      cancelWatchdog();
      log.error(
          """
          Ratchet has not started because the persistence context was not available during CDI \
          startup and no web module started it. Call RatchetLifecycle.start() from a \
          @Startup @Singleton or from an @Initialized(ApplicationScoped.class) observer in a \
          web module. On GlassFish 8 an EAR also needs a web module.\
          """);
    } finally {
      lock.unlock();
    }
  }

  private void cancelWatchdog() {
    if (watchdog != null) {
      watchdog.run();
      watchdog = null;
    }
  }

  State state() {
    lock.lock();
    try {
      return state;
    } finally {
      lock.unlock();
    }
  }

  boolean watchdogArmed() {
    lock.lock();
    try {
      return watchdog != null;
    } finally {
      lock.unlock();
    }
  }

  @Override
  @PreDestroy
  public void onShutdown() {
    lock.lock();
    try {
      if (state == State.STARTING && owner == Thread.currentThread()) {
        throw new IllegalStateException("Ratchet startup cannot shut down the engine recursively");
      }
      if (state != State.STOPPED) {
        cancelWatchdog();
        if (claim != null && claim.owner()) claim.slot().stopping();
        if (state == State.STARTING) awaitStartup();
      }
      // Another thread can start shutdown while we wait for startup.
      if (state == State.STOPPED) {
        awaitShutdown();
        return;
      }
      boolean started = state == State.STARTED;
      state = State.STOPPED;
      runtimeStarted = false;
      // If preparation is still in progress, its finally block releases the slot.
      if (owner != null || claim == null || !claim.owner()) return;
      shutdownOwner = Thread.currentThread();
      // Running jobs of a started engine can still submit follow-up work during the drain.
      draining = started && phaseTwoBegan;
    } finally {
      lock.unlock();
    }
    try {
      if (phaseTwoBegan) runtime.onShutdown();
    } finally {
      draining = false;
      try {
        releaseSlot(null);
      } finally {
        lock.lock();
        try {
          shutdownOwner = null;
          completed.signalAll();
        } finally {
          lock.unlock();
        }
      }
    }
  }

  private void awaitShutdown() {
    long remaining = waitTimeout.toNanos();
    while (shutdownOwner != null && shutdownOwner != Thread.currentThread()) {
      if (remaining <= 0) {
        log.warnf("Timed out waiting for Ratchet shutdown on thread %s", shutdownOwner.getName());
        return;
      }
      try {
        remaining = completed.awaitNanos(remaining);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        log.warn("Interrupted while waiting for Ratchet shutdown", interrupted);
        return;
      }
    }
  }
}
