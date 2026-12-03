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
package run.ratchet.tck.api;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Single-threaded test scheduler. Advancing time runs due work on the calling thread, in deadline
 * order and then submission order. The clock and elapsed-time readings follow the same timeline.
 * Nothing runs in the background.
 */
public final class ManualScheduler extends AbstractExecutorService
    implements ScheduledExecutorService {
  private final SteppingTestClock clock;
  private final Instant origin;
  private final PriorityQueue<Task<?>> tasks = new PriorityQueue<>();
  private long sequence;
  private boolean shutdown;
  private int running;

  public ManualScheduler(Instant origin) {
    this.origin = origin;
    clock = new SteppingTestClock(origin);
  }

  public Clock clock() {
    return clock;
  }

  public long nanoTime() {
    return Duration.between(origin, clock.instant()).toNanos();
  }

  /**
   * Runs work due by the deadline computed at entry. If a task advances the clock beyond that
   * deadline, work still queued with later deadlines waits for a subsequent advance.
   */
  public void advance(Duration by) {
    advanceUntil(deadlineAfter(by), () -> false);
  }

  /** Advances through scheduled work instead of sleeping the test thread. */
  public void sleep(long millis) throws InterruptedException {
    checkInterrupted();
    advanceInterruptibly(deadlineAfter(Duration.ofMillis(millis)), () -> false);
  }

  /** Runs until the latch opens or the timeout elapses on the manual clock. */
  public boolean await(CountDownLatch latch, long nanos) throws InterruptedException {
    checkInterrupted();
    return advanceInterruptibly(
        Math.addExact(nanoTime(), Math.max(0, nanos)), () -> latch.getCount() == 0);
  }

  private long deadlineAfter(Duration by) {
    if (by.isNegative()) throw new IllegalArgumentException("Time cannot move backwards");
    return Math.addExact(nanoTime(), by.toNanos());
  }

  private boolean advanceInterruptibly(long target, BooleanSupplier done)
      throws InterruptedException {
    boolean completed =
        advanceUntil(target, () -> Thread.currentThread().isInterrupted() || done.getAsBoolean());
    checkInterrupted();
    return completed;
  }

  private static void checkInterrupted() throws InterruptedException {
    if (Thread.interrupted()) throw new InterruptedException();
  }

  private boolean advanceUntil(long target, BooleanSupplier done) {
    while (!done.getAsBoolean()) {
      Task<?> next = tasks.peek();
      if (next == null || next.due > target) {
        advanceTo(target);
        return done.getAsBoolean();
      }
      tasks.remove();
      advanceTo(next.due);
      next.run();
    }
    return true;
  }

  private void advanceTo(long nanos) {
    // A task may itself have advanced time past its caller's requested deadline.
    if (nanos > nanoTime()) clock.advanceTo(origin.plusNanos(nanos));
  }

  @Override
  public void execute(Runnable action) {
    schedule(action, 0, TimeUnit.NANOSECONDS);
  }

  @Override
  public ScheduledFuture<?> schedule(Runnable action, long delay, TimeUnit unit) {
    return schedule(Executors.callable(action), delay, unit);
  }

  @Override
  public <V> ScheduledFuture<V> schedule(Callable<V> action, long delay, TimeUnit unit) {
    return enqueue(action, unit.toNanos(delay), 0);
  }

  @Override
  public ScheduledFuture<?> scheduleAtFixedRate(
      Runnable action, long delay, long period, TimeUnit unit) {
    if (period <= 0) throw new IllegalArgumentException("Period must be positive");
    return enqueue(Executors.callable(action), unit.toNanos(delay), unit.toNanos(period));
  }

  @Override
  public ScheduledFuture<?> scheduleWithFixedDelay(
      Runnable action, long delay, long between, TimeUnit unit) {
    if (between <= 0) throw new IllegalArgumentException("Delay must be positive");
    return enqueue(Executors.callable(action), unit.toNanos(delay), -unit.toNanos(between));
  }

  private <V> Task<V> enqueue(Callable<V> action, long delay, long repeat) {
    if (shutdown) throw new RejectedExecutionException("Scheduler is shut down");
    Task<V> task = new Task<>(action, Math.addExact(nanoTime(), Math.max(0, delay)), repeat);
    tasks.add(task);
    return task;
  }

  @Override
  public void shutdown() {
    shutdown = true;
    for (Task<?> task : List.copyOf(tasks)) {
      if (task.repeat != 0) task.cancel(false);
    }
  }

  @Override
  public List<Runnable> shutdownNow() {
    shutdown = true;
    List<Runnable> pending = new ArrayList<>(tasks);
    for (Task<?> task : List.copyOf(tasks)) task.cancel(false);
    return pending;
  }

  @Override
  public boolean isShutdown() {
    return shutdown;
  }

  @Override
  public boolean isTerminated() {
    return shutdown && tasks.isEmpty() && running == 0;
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    checkInterrupted();
    return advanceInterruptibly(
        Math.addExact(nanoTime(), Math.max(0, unit.toNanos(timeout))), this::isTerminated);
  }

  private final class Task<V> extends FutureTask<V> implements ScheduledFuture<V> {
    private final long order = sequence++;
    private volatile long due;
    private final long repeat;

    Task(Callable<V> body, long due, long repeat) {
      super(body);
      this.due = due;
      this.repeat = repeat;
    }

    @Override
    public void run() {
      running++;
      try {
        if (repeat == 0) {
          super.run();
        } else if (super.runAndReset()) {
          if (shutdown) {
            cancel(false);
          } else {
            due = repeat > 0 ? Math.addExact(due, repeat) : Math.subtractExact(nanoTime(), repeat);
            tasks.add(this);
          }
        }
      } finally {
        running--;
      }
    }

    @Override
    public boolean cancel(boolean interrupt) {
      // Manual tasks run on the advancing thread, which belongs to the test.
      if (!super.cancel(false)) return false;
      tasks.remove(this);
      return true;
    }

    @Override
    public long getDelay(TimeUnit unit) {
      return unit.convert(due - nanoTime(), TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
      Task<?> task = (Task<?>) other;
      int deadline = Long.compare(due, task.due);
      return deadline != 0 ? deadline : Long.compare(order, task.order);
    }
  }
}
