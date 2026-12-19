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
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.jboss.logging.Logger;

/** Guards runtime callbacks without changing the provider's job or release executors. */
public final class EngineScheduler extends AbstractExecutorService
    implements ScheduledExecutorService {
  private static final Logger log = Logger.getLogger(EngineScheduler.class);

  private final ScheduledExecutorService delegate;
  private final Poller poller;

  public EngineScheduler(ScheduledExecutorService delegate, Poller poller) {
    this.delegate = delegate;
    this.poller = poller;
  }

  // Walk even cyclic cause chains without allocating while the heap may be exhausted.
  public static OutOfMemoryError outOfMemory(Throwable failure) {
    Throwable slow = failure;
    boolean advance = false;
    for (Throwable current = failure; current != null; ) {
      if (current instanceof OutOfMemoryError oom) return oom;
      current = current.getCause();
      if (advance) slow = slow.getCause();
      if (current == slow) break;
      advance = !advance;
    }
    return null;
  }

  /** Let the scheduler see memory failures even through a task's local exception handler. */
  public static void rethrowOutOfMemory(Throwable failure) {
    OutOfMemoryError oom = outOfMemory(failure);
    if (oom != null) throw oom;
  }

  private Runnable guard(Runnable task) {
    return () -> {
      try {
        task.run();
      } catch (Throwable failure) {
        poller.stopOnOutOfMemory(failure);
        throw failure;
      }
    };
  }

  private Runnable guardPeriodic(Runnable task) {
    var failures = new RepeatedFailureLog(log);
    return () -> {
      try {
        task.run();
        failures.succeeded();
      } catch (Throwable failure) {
        if (poller.stopOnOutOfMemory(failure)) return;
        try {
          failures.failed("A periodic engine task failed; it will run again", failure);
        } catch (RuntimeException | Error loggingFailure) {
          poller.stopOnOutOfMemory(loggingFailure);
        }
      }
    };
  }

  @Override
  public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
    return delegate.schedule(guard(task), delay, unit);
  }

  @Override
  public <V> ScheduledFuture<V> schedule(Callable<V> task, long delay, TimeUnit unit) {
    return delegate.schedule(
        () -> {
          try {
            return task.call();
          } catch (Throwable failure) {
            poller.stopOnOutOfMemory(failure);
            throw failure;
          }
        },
        delay,
        unit);
  }

  @Override
  public ScheduledFuture<?> scheduleAtFixedRate(
      Runnable task, long initial, long period, TimeUnit unit) {
    return delegate.scheduleAtFixedRate(guardPeriodic(task), initial, period, unit);
  }

  @Override
  public ScheduledFuture<?> scheduleWithFixedDelay(
      Runnable task, long initial, long delay, TimeUnit unit) {
    return delegate.scheduleWithFixedDelay(guardPeriodic(task), initial, delay, unit);
  }

  @Override
  public void execute(Runnable task) {
    delegate.execute(guard(task));
  }

  @Override
  public void shutdown() {
    delegate.shutdown();
  }

  @Override
  public List<Runnable> shutdownNow() {
    return delegate.shutdownNow();
  }

  @Override
  public boolean isShutdown() {
    return delegate.isShutdown();
  }

  @Override
  public boolean isTerminated() {
    return delegate.isTerminated();
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    return delegate.awaitTermination(timeout, unit);
  }
}
