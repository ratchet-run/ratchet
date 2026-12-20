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
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jboss.logging.Logger;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.SchedulerUtils;

/**
 * Owns the scheduling infrastructure for the job poller: executor lifecycle, dynamic poll delays,
 * and wakeup signals. Delegates each poll cycle to {@link Poller#tick()}.
 *
 * @see Poller
 */
@ApplicationScoped
public class DefaultPollerScheduler implements PollerScheduler {

  private static final long RETRY_DELAY_MS = 5000;
  private static final Logger log = Logger.getLogger(DefaultPollerScheduler.class);

  private final AtomicBoolean started = new AtomicBoolean();
  private final Object scheduleLock = new Object();
  private final PollerCycleExecutor pollerCycleExecutor;

  @SuppressWarnings("java:S3077")
  private volatile Future<?> handle;

  /**
   * Cached executor reference resolved once during {@link #start(ScheduledExecutorService)},
   * avoiding CDI proxy lookups.
   */
  @SuppressWarnings("java:S3077")
  private volatile ScheduledExecutorService executor;

  private boolean planRefused;
  private boolean cycleRunning;
  private Thread cycleThread;
  private boolean wakeupPending;

  protected DefaultPollerScheduler() {
    this.pollerCycleExecutor = null;
  }

  @Inject
  public DefaultPollerScheduler(PollerCycleExecutor pollerCycleExecutor) {
    this.pollerCycleExecutor = pollerCycleExecutor;
  }

  @Override
  public void start(ScheduledExecutorService scheduler) {
    if (!started.compareAndSet(false, true)) {
      log.warn("DefaultPollerScheduler already started; skipping re-start");
      return;
    }

    executor = scheduler;
    log.info("DefaultPollerScheduler starting");
    synchronized (scheduleLock) {
      scheduleNextLocked(0);
    }
    log.info("DefaultPollerScheduler started");
  }

  public void stopOnOutOfMemory(OutOfMemoryError failure) {
    pollerCycleExecutor.stopOnOutOfMemory(failure);
  }

  @Override
  public void stop() {
    if (!started.compareAndSet(true, false)) {
      return;
    }

    log.info("DefaultPollerScheduler stopping");
    synchronized (scheduleLock) {
      wakeupPending = false;
      cancelCurrentScheduleLocked();
    }
    log.info("DefaultPollerScheduler stopped");
  }

  @Override
  public boolean awaitCurrentCycle(Duration timeout) {
    long waitStarted = System.nanoTime();
    long timeoutNanos = TimeUnit.NANOSECONDS.convert(timeout);
    synchronized (scheduleLock) {
      while (cycleRunning) {
        long remaining = timeoutNanos - (System.nanoTime() - waitStarted);
        if (cycleThread == Thread.currentThread() || remaining <= 0) {
          return false;
        }
        try {
          TimeUnit.NANOSECONDS.timedWait(scheduleLock, remaining);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return true;
    }
  }

  /**
   * Wakes up the poller to immediately check for available jobs.
   *
   * <p>Called when a job notification is received from the cluster, indicating that new work is
   * available.
   */
  @Override
  public void wakeup() {
    if (!started.get()) {
      return;
    }

    pollerCycleExecutor.onWakeup();

    synchronized (scheduleLock) {
      if (!started.get()) {
        return;
      }
      if (cycleRunning) {
        wakeupPending = true;
        log.debug("DefaultPollerScheduler wakeup coalesced into running poll cycle");
        return;
      }
      scheduleNextLocked(0);
    }

    log.debug("DefaultPollerScheduler wakeup triggered - immediate poll scheduled");
  }

  void scheduleNext(long delayMs) {
    synchronized (scheduleLock) {
      scheduleNextLocked(delayMs);
    }
  }

  private void scheduleNextLocked(long delayMs) {
    if (!started.get()) {
      return;
    }
    Future<?> previous = handle;
    // Repeat until the next plan is accepted so a refusal does not end the polls.
    handle =
        executor.scheduleWithFixedDelay(
            this::executePollCycle, delayMs, RETRY_DELAY_MS, TimeUnit.MILLISECONDS);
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

  @SuppressWarnings("java:S1181")
  private void executePollCycle() {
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
      cycleThread = Thread.currentThread();
      current = handle;
      handle = null;
    }

    long nextDelayMs = 5000;
    boolean reschedule = true;
    try {
      nextDelayMs = pollerCycleExecutor.tick();
    } catch (Throwable t) {
      EngineScheduler.rethrowOutOfMemory(t);
      if (!started.get()) {
        reschedule = false;
        return;
      }
      // CDI context gone (e.g. Arquillian undeploy) — stop permanently, next deploy starts fresh
      if (SchedulerUtils.isCdiContextGone(t)) {
        synchronized (scheduleLock) {
          started.set(false);
          wakeupPending = false;
        }
        reschedule = false;
        log.info("Poll cycle detected inactive CDI context — stopping permanently");
        return;
      }
      log.error("Poll cycle failed", t);
    } finally {
      // The cycle can be reported idle once the worker has unwound from the CDI call.
      finishPollCycle(current, nextDelayMs, reschedule);
    }
  }

  private void finishPollCycle(Future<?> current, long nextDelayMs, boolean reschedule) {
    synchronized (scheduleLock) {
      cycleRunning = false;
      cycleThread = null;
      scheduleLock.notifyAll();
      if (!reschedule || !started.get()) {
        if (current != null) current.cancel(false);
        // A lost CDI context stops the scheduler without stop().
        if (!started.get()) cancelCurrentScheduleLocked();
        return;
      }
      long delayMs = wakeupPending ? 0 : nextDelayMs;
      wakeupPending = false;
      try {
        scheduleNextLocked(delayMs);
      } catch (RuntimeException e) {
        EngineScheduler.rethrowOutOfMemory(e);
        if (handle == null) {
          handle = current;
          current = null;
        }
        String message = "Could not plan the next poll; trying again in %s ms";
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
}
