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
import java.util.function.LongSupplier;

/**
 * One timer on a scheduler that belongs to the server.
 *
 * <p>The server keeps the application's class loader in every queued task until the task's time has
 * come, even after a cancel. A server such as WildFly also drops a one-time task that comes due
 * while the server is suspended. So the server never gets the real waiting time. It calls this task
 * every few seconds, and {@link #run()} does nothing until the task is due. A canceled task then
 * leaves the queue within seconds, and a call that the server drops is made up by the next one.
 *
 * <p>{@link FutureTask} forgets its callable when it completes or is canceled. A queued entry
 * therefore no longer leads to the work, or to anything that the work refers to.
 */
final class PlannedTask<V> extends FutureTask<V> implements ScheduledFuture<V> {
  static final long LONGEST_WAIT = TimeUnit.SECONDS.toNanos(5);

  private static final long MILLISECOND = TimeUnit.MILLISECONDS.toNanos(1);

  private Set<PlannedTask<?>> open;

  /** Zero for a one-time task. */
  private final long period;

  /** The number of waits in one period. */
  private final long parts;

  private final boolean fixedRate;
  private final LongSupplier nanoTime;
  private volatile long due;
  private volatile ScheduledFuture<?> repetition;

  PlannedTask(
      Callable<V> command,
      Set<PlannedTask<?>> open,
      long period,
      boolean fixedRate,
      LongSupplier nanoTime) {
    super(command);
    this.open = open;
    this.period = period;
    // Round up without adding to a possibly saturated period.
    this.parts = period == 0 ? 1 : 1 + (period - 1) / LONGEST_WAIT;
    this.fixedRate = fixedRate;
    this.nanoTime = nanoTime;
  }

  void start(ScheduledExecutorService server, long delayNanos) {
    long wait = period == 0 ? LONGEST_WAIT : 1 + (period - 1) / parts;
    // Place the calls so that one of them falls on the due time, or less than a millisecond later.
    long first = delayNanos == 0 ? 0 : 1 + (delayNanos - 1) % wait;
    first = (first + MILLISECOND - 1) / MILLISECOND * MILLISECOND;
    due = nanoTime.getAsLong() + delayNanos;
    repetition =
        fixedRate
            ? server.scheduleAtFixedRate(this, first, wait, NANOSECONDS)
            : server.scheduleWithFixedDelay(this, first, wait, NANOSECONDS);
    // Completion or cancellation can precede the server's reply.
    if (isDone()) repetition.cancel(false);
  }

  @Override
  public void run() {
    // A server that counts in whole milliseconds can end each wait up to a millisecond early.
    long left = due - nanoTime.getAsLong();
    if (left >= parts * MILLISECOND) return;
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
    ScheduledFuture<?> current = repetition;
    if (current != null) current.cancel(false);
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
