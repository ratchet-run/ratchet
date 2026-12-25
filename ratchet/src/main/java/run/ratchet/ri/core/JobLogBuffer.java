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

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.jboss.logging.Logger;
import org.jboss.logging.MDC;
import run.ratchet.ri.core.internal.AttemptCompletions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.converter.JsonMapColumns;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.util.JobEncryption;

/** One writer per runtime. The queue includes the group in flight until commit. */
public final class JobLogBuffer {
  static final int CAPACITY = 4096;
  static final int MAX_CHARS = 4 * 1024 * 1024;
  private static final int MAX_FIELD_CHARS = 16 * 1024;
  private static final String TRUNCATED = " [truncated]";
  private static final int GROUP = 100;
  private static final int GROUPS_PER_RUN = 10;
  private static final int TICK_MS = 250;
  private static final Logger log = Logger.getLogger(JobLogBuffer.class);
  private final AtomicReference<Instant> nextWarning = new AtomicReference<>(Instant.MIN);
  // Only the writer removes lines. Keep the same queue prefix for each retry.
  private final AtomicInteger pending = new AtomicInteger();
  private String transientFailure;
  private final AtomicInteger failures = new AtomicInteger();
  private Instant retryUntil;
  private final JobAuditStore store;
  private final BatchCompletionTransaction transactions;
  private final MetricsCollector metrics;
  private final LogLevel minimum;
  private final Clock clock;
  private final ConcurrentLinkedQueue<JobLogEntity> lines = new ConcurrentLinkedQueue<>();
  private final Semaphore slots = new Semaphore(CAPACITY);
  private final Semaphore chars = new Semaphore(MAX_CHARS);
  // Producers share the read lock. Only shutdown takes the write lock.
  private final ReentrantReadWriteLock admission = new ReentrantReadWriteLock();
  private ExecutorService executor;
  private ScheduledFuture<?> timer;
  private FutureTask<Void> writer;
  private volatile boolean closing;
  private volatile boolean stopped;
  private volatile Long deadline;

  JobLogBuffer(
      JobAuditStore store,
      BatchCompletionTransaction transactions,
      MetricsCollector metrics,
      LogLevel minimum,
      Clock clock) {
    this.store = store;
    this.transactions = transactions;
    this.metrics = metrics;
    this.minimum = minimum;
    this.clock = clock;
  }

  boolean accepts(LogLevel level) {
    return level.compareTo(minimum) >= 0;
  }

  void offer(UUID id, LogLevel level, String message, boolean encrypted) {
    if (!accepts(level)) return;
    try {
      var row = capture(id, level, message, JobEncryption.activeFor(encrypted));
      if (!admission.readLock().tryLock()) {
        lost("shutdown", 1);
        return;
      }
      try {
        if (!closing && !expired() && slots.tryAcquire()) {
          long length = size(row);
          if (length <= MAX_CHARS && chars.tryAcquire((int) length)) {
            lines.add(row);
            return;
          }
          slots.release();
        }
      } finally {
        admission.readLock().unlock();
      }
      lost(closing || expired() ? "shutdown" : "full", 1);
    } catch (Throwable failure) {
      lost("capture", 1);
    }
  }

  private JobLogEntity capture(UUID id, LogLevel level, String message, boolean encrypted) {
    if (message.length() > MAX_FIELD_CHARS) {
      int end = MAX_FIELD_CHARS - TRUNCATED.length();
      if (Character.isHighSurrogate(message.charAt(end - 1))) end--;
      message = message.substring(0, end) + TRUNCATED;
    }
    message = message.replace('\0', '\uFFFD');
    @SuppressWarnings("unchecked")
    Map<String, Object> context = MDC.getMap();
    Instant now = clock.instant();
    var row =
        new JobLogEntity(id, now, level, message, context == null ? Map.of() : context, encrypted);
    String json = row.getMdcJson();
    if (json == null) return row;
    if (json.length() > MAX_FIELD_CHARS) {
      context = Map.of("ratchet.context", "omitted: too large");
    } else {
      String clean = cleanContext(json);
      if (clean.equals(json)) return row;
      context = JsonMapColumns.readObjectMap(clean);
    }
    return new JobLogEntity(id, now, level, message, context, encrypted);
  }

  private static String cleanContext(String json) {
    json = json.replace('\0', '\uFFFD');
    if (!json.contains("\\u0000")) return json;
    // Skip other escapes in pairs so a literal backslash stays intact.
    var clean = new StringBuilder(json.length());
    for (int i = 0; i < json.length(); i++) {
      char c = json.charAt(i);
      if (json.startsWith("\\u0000", i)) {
        clean.append('\uFFFD');
        i += 5;
      } else {
        clean.append(c);
        if (c == '\\') clean.append(json.charAt(++i));
      }
    }
    return clean.toString();
  }

  private static long size(JobLogEntity row) {
    return (long) row.getMessage().length()
        + (row.getMdcJson() == null ? 0 : row.getMdcJson().length());
  }

  void start(ScheduledExecutorService scheduler, ExecutorService executor) {
    this.executor = executor;
    timer = scheduler.scheduleWithFixedDelay(this::submit, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
  }

  private FutureTask<Void> submit() {
    FutureTask<Void> task;
    synchronized (this) {
      if (expired() || lines.isEmpty()) return null;
      if (writer != null && !writer.isDone()) return writer;
      task = new FutureTask<>(this::flush, null);
      writer = task;
    }
    try {
      executor.execute(task);
      return task;
    } catch (Throwable rejected) {
      // A later tick can submit another writer.
      task.cancel(false);
      return null;
    }
  }

  void flush() {
    for (int i = 0; i < GROUPS_PER_RUN && !expired(); i++) {
      if (retryUntil != null && !clock.instant().isBefore(retryUntil)) {
        finish(pending.get(), 0, transientFailure);
        return;
      }
      int limit = pending.get() == 0 ? GROUP : pending.get();
      var group = new ArrayList<JobLogEntity>(limit);
      for (var line : lines) {
        group.add(line);
        if (group.size() == limit) break;
      }
      pending.set(group.size());
      if (group.isEmpty()) return;
      if (failures.get() == 2) {
        for (var line : group) {
          if (!save(List.of(line))) return;
        }
        return;
      }
      if (!save(group) || group.size() < GROUP) return;
    }
  }

  private boolean save(List<JobLogEntity> group) {
    if (expired()) return false;
    int saved;
    try {
      saved = transactions.complete(() -> store.appendLogs(group));
    } catch (Throwable failure) {
      if (AttemptCompletions.isTransientStoreFailure(failure)) {
        if (retryUntil == null) retryUntil = clock.instant().plusSeconds(60);
        transientFailure = failure.getClass().getName();
        return false;
      }
      if (failures.get() < 2) {
        failures.incrementAndGet();
        return false;
      }
      finish(group.size(), 0, failure.getClass().getName());
      return true;
    }
    finish(group.size(), saved, null);
    return true;
  }

  private void finish(int count, int saved, String failure) {
    synchronized (this) {
      if (stopped) return;
      for (int i = 0; i < count; i++) chars.release((int) size(lines.remove()));
      slots.release(count);
    }
    if (pending.addAndGet(-count) == 0) {
      failures.set(0);
      retryUntil = null;
      transientFailure = null;
    }
    if (failure != null) lost("store", count, failure);
    else if (saved < count) lost("missing", count - saved);
  }

  private boolean expired() {
    Long limit = deadline;
    return stopped || (limit != null && limit - System.nanoTime() <= 0);
  }

  void beginDrain(long deadlineNanos) {
    deadline = deadlineNanos;
  }

  void stop() {
    admission.writeLock().lock();
    try {
      closing = true;
    } finally {
      admission.writeLock().unlock();
    }
    if (timer != null) timer.cancel(false);
    try {
      while (!expired()) {
        var current = submit();
        if (current == null) break;
        current.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        if (pending.get() > 0) {
          TimeUnit.NANOSECONDS.sleep(
              Math.min(TimeUnit.MILLISECONDS.toNanos(TICK_MS), deadline - System.nanoTime()));
        }
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } catch (Exception failure) {
      // Count everything still outstanding below.
    } finally {
      int remaining;
      synchronized (this) {
        stopped = true;
        remaining = lines.size();
        lines.clear();
      }
      if (writer != null) writer.cancel(true);
      if (remaining > 0) lost("shutdown", remaining);
    }
  }

  private void lost(String reason, int count) {
    lost(reason, count, null);
  }

  private void lost(String reason, int count, String failure) {
    try {
      Instant next = nextWarning.get();
      Instant now = clock.instant();
      if (!now.isBefore(next) && nextWarning.compareAndSet(next, now.plusSeconds(60))) {
        log.warnf(
            "Job log lines lost: %d (%s)%s", count, reason, failure == null ? "" : " " + failure);
      }
    } catch (Throwable ignored) { // Logging cannot fail a job.
    }
    try {
      metrics.jobLogsLost(reason, count);
    } catch (Throwable ignored) { // Metrics cannot fail a job.
    }
  }
}
