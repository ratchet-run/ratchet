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
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.cdi.CdiRuntimeContextInstallation;
import run.ratchet.ri.cdi.EncryptionInstaller;
import run.ratchet.ri.cdi.PayloadMaskingPolicyInstaller;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.cdi.RatchetProducer;
import run.ratchet.ri.cdi.RecurringJobProcessor;
import run.ratchet.ri.cdi.SpiBindingLogger;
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
import run.ratchet.spi.ClusterCoordinator;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.SchedulerLifecycleHook;

/** CDI lifecycle adapter for the shared scheduler runtime. */
@ApplicationScoped
public class DefaultRatchetLifecycle implements RatchetLifecycle {
  private static final Logger log = Logger.getLogger(DefaultRatchetLifecycle.class);
  private final RatchetLifecycle runtime;
  private final Runnable configureShutdownTimeout;
  private final Duration waitTimeout;
  private final Duration watchdogDelay;

  @Inject CdiRuntimeContextInstallation runtimeInstallation;
  @Inject JobExecutorService jobExecutor;
  @Inject RecurringJobProcessor recurring;
  @Inject EncryptionInstaller encryption;
  @Inject RatchetProducer producer;
  @Inject PayloadMaskingPolicyInstaller masking;
  @Inject SpiBindingLogger bindings;
  @Inject StartupReadiness readiness;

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
  private State state = State.NEW;
  private RuntimeException failure;
  private boolean phaseTwoBegan;
  private volatile boolean runtimeStarted;
  private Timer watchdog;

  protected DefaultRatchetLifecycle() {
    this(null, null, Duration.ZERO, Duration.ZERO);
  }

  DefaultRatchetLifecycle(
      RatchetLifecycle runtime,
      Runnable configureShutdownTimeout,
      Duration waitTimeout,
      Duration watchdogDelay) {
    this.runtime = runtime;
    this.configureShutdownTimeout = configureShutdownTimeout;
    this.waitTimeout = waitTimeout;
    this.watchdogDelay = watchdogDelay;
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
        options);
  }

  private DefaultRatchetLifecycle(RatchetRuntime runtime, RatchetOptions options) {
    this(
        runtime,
        () -> runtime.setShutdownTimeout(options.shutdownTimeout()),
        Duration.ofSeconds(300),
        Duration.ofSeconds(30));
  }

  void autoStart() {
    startEngine(true);
  }

  @Override
  @Transactional(TxType.NOT_SUPPORTED)
  public void start() {
    startEngine(false);
  }

  private void startEngine(boolean automatic) {
    lock.lock();
    try {
      awaitStartup();
      checkTerminalState();
      if (state == State.STARTED || (automatic && state == State.WAITING)) return;
      owner = Thread.currentThread();
      cancelWatchdog();
    } finally {
      lock.unlock();
    }

    try {
      if (state() == State.NEW && !prepare()) return;
      if (!beginRuntime(!automatic || readiness.isReady())) return;
      configureShutdownTimeout.run();
      if (runtimeInstallation != null)
        runtimeInstallation.bindRuntime(this::onShutdown, jobExecutor);
      runtime.start();
      runtimeStarted = true;
      if (recurring != null) {
        try {
          recurring.startRegistration();
        } catch (RuntimeException registrationFailure) {
          log.error(
              "Ratchet started but could not schedule recurring job registration",
              registrationFailure);
        }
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
      } finally {
        lock.unlock();
      }
      log.error("Ratchet startup failed", cause);
      throw recorded;
    } finally {
      lock.lock();
      try {
        if (state == State.STARTING) state = State.STARTED;
        owner = null;
        completed.signalAll();
      } finally {
        lock.unlock();
      }
    }
  }

  private boolean prepare() {
    // Only CDI construction supplies the installers.
    if (recurring != null) {
      recurring.validateDeclarations();
      encryption.install();
      producer.registerPayloadSerializer();
      masking.install();
      bindings.logBindings();
    }
    lock.lock();
    try {
      if (state == State.STOPPED) return false;
      state = State.PREPARED;
      return true;
    } finally {
      lock.unlock();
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
      if (!runtimeStarted) startForSubmission(lifecycle);
    };
  }

  private void startForSubmission(RatchetLifecycle lifecycle) {
    lock.lock();
    try {
      checkTerminalState();
      if (runtimeStarted) return;
      if (owner == Thread.currentThread()) {
        throw new IllegalStateException(
            "Cannot submit a job during Ratchet startup before the engine is ready");
      }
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
      checkTerminalState();
      if (runtimeStarted) return;
      throw new IllegalStateException(
          """
          Ratchet has not started yet. Call RatchetLifecycle.start() from a @Startup @Singleton \
          or a web module's @Initialized(ApplicationScoped.class) observer.\
          """);
    } finally {
      lock.unlock();
    }
  }

  private void armWatchdog() {
    watchdog = new Timer("Ratchet startup watchdog", true);
    watchdog.schedule(
        new TimerTask() {
          @Override
          public void run() {
            lock.lock();
            try {
              if (state == State.WAITING && watchdog != null) {
                cancelWatchdog();
                log.error(
                    """
                    Ratchet has not started because the persistence context was not available during CDI \
                    startup and no web module started it. Call RatchetLifecycle.start() from a \
                    @Startup @Singleton or from an @Initialized(ApplicationScoped.class) observer in a \
                    web module. On GlassFish 8 an EAR also needs a web module.\
                    """);
              }
            } finally {
              lock.unlock();
            }
          }
        },
        watchdogDelay.toMillis());
  }

  private void cancelWatchdog() {
    if (watchdog != null) {
      watchdog.cancel();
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
      cancelWatchdog();
      if (state == State.STARTING) awaitStartup();
      if (state == State.STOPPED) return;
      state = State.STOPPED;
      runtimeStarted = false;
      if (!phaseTwoBegan) return;
    } finally {
      lock.unlock();
    }
    runtime.onShutdown();
  }
}
