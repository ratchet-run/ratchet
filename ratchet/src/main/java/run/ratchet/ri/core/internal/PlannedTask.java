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

import static java.util.concurrent.TimeUnit.NANOSECONDS;

import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import org.jboss.logging.Logger;

/**
 * One timer on a scheduler that belongs to the server.
 *
 * <p>The server keeps the application's class loader in every queued task until the task's time has
 * come, even after a cancel. A server such as WildFly also drops a one-time task that comes due
 * while the server is suspended. So the server never gets the real waiting time. It calls this task
 * every few seconds, and {@link #run()} does nothing until the task is due. A canceled task then
 * leaves the queue within seconds. The next call makes up for a skipped call. If the server stops
 * repeating the call, {@link ServerScheduler} arms a new repetition for the same due time.
 *
 * <p>{@link FutureTask} forgets its callable when it completes or is canceled. A queued entry
 * therefore no longer leads to the work, or to anything that the work refers to.
 */
final class PlannedTask<V> extends FutureTask<V> implements ScheduledFuture<V> {
  static final long LONGEST_WAIT = TimeUnit.SECONDS.toNanos(5);

  private static final Logger log = Logger.getLogger(PlannedTask.class);
  private static final long MILLISECOND = TimeUnit.MILLISECONDS.toNanos(1);

  /**
   * How long the server can go without calling a timer before Ratchet arms it again. It is several
   * of the longest waits, so a busy server with a short period does not look like a stopped one.
   */
  private static final long SILENCE = 4 * LONGEST_WAIT;

  private Set<PlannedTask<?>> open;

  /** Zero for a one-time task. */
  private final long period;

  /** Time between calls from the server, even for a one-time task. */
  private final long wait;

  /** How long before the due time a call can run the command. */
  private final long allowance;

  private final boolean fixedRate;
  private final LongSupplier nanoTime;
  private volatile LongConsumer sweep;
  private final AtomicBoolean rearming = new AtomicBoolean();
  private final AtomicBoolean running = new AtomicBoolean();
  private volatile long lastCall;
  private volatile long due;
  private volatile ScheduledFuture<?> repetition;

  PlannedTask(
      Callable<V> command,
      Set<PlannedTask<?>> open,
      long period,
      boolean fixedRate,
      LongSupplier nanoTime,
      LongConsumer sweep) {
    super(command);
    this.open = open;
    this.period = period;
    // Round up without adding to a possibly saturated period.
    long parts = period == 0 ? 1 : 1 + (period - 1) / LONGEST_WAIT;
    this.wait = period == 0 ? LONGEST_WAIT : 1 + (period - 1) / parts;
    // A server that counts in whole milliseconds can end each wait up to a millisecond early. The
    // limit stays far below the shortest wait of a split period, which is 2.5 seconds. Otherwise
    // the call before the right one could run the command of a timer with a long period.
    this.allowance = Math.min(parts, 100) * MILLISECOND;
    this.fixedRate = fixedRate;
    this.nanoTime = nanoTime;
    this.sweep = sweep;
  }

  void start(ScheduledExecutorService server, long delayNanos) {
    lastCall = nanoTime.getAsLong();
    due = lastCall + delayNanos;
    arm(server, delayNanos);
  }

  void rearmIfSilent(ScheduledExecutorService server, long now) {
    // The first submission may still be waiting for the server to return its handle. A command
    // that is still running shows that the server is calling this timer.
    if (repetition == null
        || running.get()
        || now - lastCall <= SILENCE
        || !rearming.compareAndSet(false, true)) {
      return;
    }
    try {
      if (isDone() || running.get() || now - lastCall <= SILENCE) return;
      cancelRepetition();
      if (isDone()) return;
      long start = nanoTime.getAsLong();
      lastCall = start;
      arm(server, Math.max(0, due - start));
      log.warn("The server stopped calling a Ratchet timer. Ratchet armed it again.");
    } catch (RuntimeException failure) {
      // A refusal must not end the repetition that noticed this timer.
      log.warn("The server refused to restart a Ratchet timer. Ratchet will try again.", failure);
    } finally {
      rearming.set(false);
    }
  }

  private void arm(ScheduledExecutorService server, long delayNanos) {
    // Place the calls so that one of them falls on the due time, or less than a millisecond later.
    long first = delayNanos == 0 ? 0 : 1 + (delayNanos - 1) % wait;
    first = (first + MILLISECOND - 1) / MILLISECOND * MILLISECOND;
    repetition =
        fixedRate
            ? server.scheduleAtFixedRate(this, first, wait, NANOSECONDS)
            : server.scheduleWithFixedDelay(this, first, wait, NANOSECONDS);
    // Completion or cancellation can precede the server's reply.
    if (isDone()) cancelRepetition();
  }

  @Override
  public void run() {
    long now = nanoTime.getAsLong();
    lastCall = now;
    var check = sweep;
    if (check != null) check.accept(now);
    // A call from the old repetition can still be finishing. Keep the due time update and
    // the command together so a second call cannot run the same occurrence.
    if (!running.compareAndSet(false, true)) return;
    try {
      runIfDue();
    } finally {
      // Count the silence from the end of a long command, not from its start.
      lastCall = nanoTime.getAsLong();
      running.set(false);
    }
  }

  private void runIfDue() {
    long left = due - nanoTime.getAsLong();
    if (left >= allowance) return;
    if (period == 0) {
      super.run();
    } else if (runAndReset()) {
      long now = nanoTime.getAsLong();
      if (fixedRate) {
        // After an early call, count from that call, so that small errors do not add up.
        long next = due - Math.max(0, left) + period;
        // However many runs were missed, only one is made up.
        due = next - now > 0 ? next : now;
      } else {
        due = now + period;
      }
    }
  }

  @Override
  protected void done() {
    open.remove(this);
    // The queued entry must not lead to the other plans.
    open = null;
    sweep = null;
    if (repetition != null) cancelRepetition();
  }

  /** Does not throw, because {@link FutureTask} forgets its callable only after {@link #done()}. */
  private void cancelRepetition() {
    try {
      repetition.cancel(false);
    } catch (RuntimeException | Error e) {
      if (isDone())
        log.warn("The server refused to cancel a timer. Its calls do nothing from now on.", e);
      else log.debug("The server refused to cancel the old timer repetition.", e);
    }
  }

  @Override
  public long getDelay(TimeUnit unit) {
    return unit.convert(due - nanoTime.getAsLong(), NANOSECONDS);
  }

  @Override
  public int compareTo(Delayed other) {
    return other == this ? 0 : Long.compare(getDelay(NANOSECONDS), other.getDelay(NANOSECONDS));
  }
}
