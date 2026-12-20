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

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Ratchet's timers on a scheduler that belongs to the server. Shutting this down cancels what
 * Ratchet planned and leaves the server's scheduler alone, which outlives the application.
 */
final class ServerScheduler extends AbstractExecutorService implements ScheduledExecutorService {
  private final ScheduledExecutorService server;
  private final Set<PlannedTask<?>> open = ConcurrentHashMap.newKeySet();
  private volatile boolean closed;

  ServerScheduler(ScheduledExecutorService server) {
    this.server = Objects.requireNonNull(server);
  }

  @Override
  public void execute(Runnable command) {
    if (closed) throw refused();
    server.execute(command);
  }

  @Override
  public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
    return schedule(Executors.callable(command), delay, unit);
  }

  @Override
  public <V> ScheduledFuture<V> schedule(Callable<V> command, long delay, TimeUnit unit) {
    return start(new PlannedTask<>(command, open, 0, false, System::nanoTime), unit.toNanos(delay));
  }

  @Override
  public ScheduledFuture<?> scheduleAtFixedRate(
      Runnable command, long initialDelay, long period, TimeUnit unit) {
    return repeat(command, initialDelay, period, unit, true);
  }

  @Override
  public ScheduledFuture<?> scheduleWithFixedDelay(
      Runnable command, long initialDelay, long delay, TimeUnit unit) {
    return repeat(command, initialDelay, delay, unit, false);
  }

  private ScheduledFuture<?> repeat(
      Runnable command, long initialDelay, long period, TimeUnit unit, boolean fixedRate) {
    Callable<Object> action = Executors.callable(command);
    long nanos = unit.toNanos(period);
    if (nanos <= 0) throw new IllegalArgumentException();
    return start(
        new PlannedTask<>(action, open, nanos, fixedRate, System::nanoTime),
        unit.toNanos(initialDelay));
  }

  private <V> ScheduledFuture<V> start(PlannedTask<V> task, long delay) {
    // Register first, so that either shutdown() sees the plan or this method sees the flag.
    open.add(task);
    try {
      if (closed) throw refused();
      task.start(server, Math.max(0, delay));
      return task;
    } catch (RuntimeException | Error e) {
      task.cancel(false);
      throw e;
    }
  }

  private static RejectedExecutionException refused() {
    return new RejectedExecutionException("Ratchet's timers are shut down");
  }

  @Override
  public void shutdown() {
    closed = true;
    RuntimeException failure = null;
    for (PlannedTask<?> task : open) {
      try {
        task.cancel(false);
      } catch (RuntimeException e) {
        // The server refused one handle. The other plans must not run on.
        if (failure == null) failure = e;
        else failure.addSuppressed(e);
      }
    }
    if (failure != null) throw failure;
  }

  @Override
  public List<Runnable> shutdownNow() {
    shutdown();
    return List.of();
  }

  @Override
  public boolean isShutdown() {
    return closed;
  }

  @Override
  public boolean isTerminated() {
    return server.isTerminated();
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    return server.awaitTermination(timeout, unit);
  }
}
