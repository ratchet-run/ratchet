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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;

/** One due-ordered, budgeted retry drain for a kind of store write. */
final class RetryDrain {
  static final int MAX_ITEMS = 100;
  static final long TICK_NANOS = Duration.ofSeconds(1).toNanos();
  private static final long PROBE_TIMEOUT_NANOS = Duration.ofSeconds(60).toNanos();
  private static final Logger log = Logger.getLogger(RetryDrain.class);
  private static final Comparator<Entry> DUE_ORDER =
      (a, b) -> {
        int due = Long.compare(a.due - b.due, 0);
        return due != 0 ? due : Long.compare(a.sequence, b.sequence);
      };

  enum Submission {
    ACCEPTED,
    DUPLICATE,
    REFUSED
  }

  interface Attempt {
    // null means done; otherwise the absolute monotonic time of the next try.
    Long run();
  }

  interface Refusal {
    void dropped(int count, boolean stopping, RuntimeException failure);

    void retrying(long delayNanos, RuntimeException failure);
  }

  static final class Entry {
    final Object key;
    final Runnable dropped;
    final BooleanSupplier retainWhenRefused;
    Attempt attempt;
    BiConsumer<Boolean, RuntimeException> refused;
    BiConsumer<Long, RuntimeException> retrying;
    long due;
    long sequence;
    boolean refusedDuringShutdown;
    boolean retained;

    Entry(Object key, Runnable dropped, BooleanSupplier retainWhenRefused) {
      this.key = key;
      this.dropped = dropped;
      this.retainWhenRefused = retainWhenRefused;
    }
  }

  private record Probe(long offeredAt) {}

  private static final class Ticket {
    final ScheduledExecutorService executor;
    final boolean timer;
    final long due;
    ScheduledFuture<?> future;

    Ticket(ScheduledExecutorService executor, boolean timer, long due) {
      this.executor = executor;
      this.timer = timer;
      this.due = due;
    }
  }

  private final Object lock = new Object();
  private final Map<Object, Entry> pending = new HashMap<>();
  private final PriorityQueue<Entry> queue = new PriorityQueue<>(DUE_ORDER);
  private final PriorityQueue<Entry> retained = new PriorityQueue<>(DUE_ORDER);
  private final Set<Object> recoveryOwners = Collections.newSetFromMap(new IdentityHashMap<>());

  private enum Recovery {
    STANDALONE,
    RUNNING,
    STOPPED
  }

  private Recovery recovery = Recovery.STANDALONE;
  private final String kind;
  private final Supplier<ScheduledExecutorService> scheduler;
  private final Supplier<ScheduledExecutorService> timer;
  private final LongSupplier clock;
  private final long firstRefusal;
  private final long maxRefusal;
  private final Refusal refusal;
  private Ticket armed;
  private Probe outstandingProbe;
  private int running;
  private final int parallelism;
  private long sequence;
  private long refusalDelay;
  private boolean refusalWarned;
  private long refusalWarnedAt;
  private boolean backlogWarned;
  private long backlogWarnedAt;
  private boolean stoppingLogged;

  RetryDrain(
      int parallelism,
      String kind,
      Supplier<ScheduledExecutorService> scheduler,
      Supplier<ScheduledExecutorService> timer,
      LongSupplier clock,
      Duration firstRefusal,
      Duration maxRefusal,
      Refusal refusal) {
    if (parallelism < 1) throw new IllegalArgumentException("parallelism must be at least 1");
    this.parallelism = parallelism;
    this.kind = kind;
    this.scheduler = scheduler;
    this.timer = timer;
    this.clock = clock;
    this.firstRefusal = firstRefusal.toNanos();
    this.maxRefusal = maxRefusal.toNanos();
    this.refusal = refusal;
  }

  /** Reserves, queues and arms a hand-off before another caller can observe its key. */
  Submission submit(
      Object key,
      long due,
      Function<Entry, Attempt> attempt,
      Runnable onDropped,
      BooleanSupplier retainWhenRefused) {
    List<Entry> dropped = new ArrayList<>();
    Submission result;
    synchronized (lock) {
      // Recover a dropped ticket before reporting an existing hand-off as a duplicate.
      arm(dropped);
      if (pending.containsKey(key)) result = Submission.DUPLICATE;
      else {
        Entry entry = new Entry(key, onDropped, retainWhenRefused);
        entry.attempt = attempt.apply(entry);
        pending.put(key, entry);
        enqueue(entry, due);
        if (pending.size() > 1000) warnBacklog(clock.getAsLong());
        if (arm(dropped, entry) || entry.retained) result = Submission.ACCEPTED;
        else {
          pending.remove(key, entry);
          dropped.remove(entry);
          result = Submission.REFUSED;
        }
      }
    }
    notifyDropped(dropped);
    return result;
  }

  Entry reserve(Object key, Runnable dropped) {
    return reserve(key, dropped, () -> false);
  }

  Entry reserve(Object key, Runnable dropped, BooleanSupplier retainWhenRefused) {
    List<Entry> abandoned = new ArrayList<>();
    Entry entry;
    synchronized (lock) {
      if (pending.containsKey(key)) entry = null;
      else {
        entry = new Entry(key, dropped, retainWhenRefused);
        pending.put(key, entry);
      }
      arm(abandoned);
    }
    notifyDropped(abandoned);
    return entry;
  }

  void finish(Entry entry) {
    synchronized (lock) {
      pending.remove(entry.key, entry);
    }
  }

  boolean schedule(Entry entry, long due, Attempt attempt) {
    return schedule(entry, due, attempt, null, null);
  }

  boolean schedule(
      Entry entry,
      long due,
      Attempt attempt,
      BiConsumer<Boolean, RuntimeException> refused,
      BiConsumer<Long, RuntimeException> retrying) {
    List<Entry> dropped = new ArrayList<>();
    boolean accepted;
    synchronized (lock) {
      if (pending.get(entry.key) != entry) return false;
      entry.attempt = attempt;
      entry.refused = refused;
      entry.retrying = retrying;
      enqueue(entry, due);
      if (pending.size() > 1000) warnBacklog(clock.getAsLong());
      accepted = arm(dropped, entry) || entry.retained;
    }
    // An initial hand-off refusal belongs to the caller, not its dropped callback.
    dropped.remove(entry);
    notifyDropped(dropped);
    return accepted;
  }

  private void enqueue(Entry entry, long due) {
    entry.due = due;
    entry.sequence = sequence++;
    (entry.retained ? retained : queue).add(entry);
  }

  // Called with lock held. Store attempts and dropped callbacks run outside this lock.
  private boolean arm(List<Entry> dropped) {
    return arm(dropped, null);
  }

  private boolean arm(List<Entry> dropped, Entry initial) {
    if (running >= parallelism || queue.isEmpty()) return true;
    ScheduledExecutorService executor = null;
    try {
      // A live timer ticket owns refusal backoff. New hand-offs, including duplicates, must
      // not cancel it and advance that backoff merely because the release provider still fails.
      if (armed != null && armed.timer) {
        if (!armed.executor.isShutdown() && timer.get() == armed.executor) return true;
        cancelArmed();
      }
      executor = scheduler.get();
      if (armed != null) {
        boolean stale = armed.executor.isShutdown() || (!armed.timer && armed.executor != executor);
        if (!stale && (armed.timer || armed.due - queue.peek().due <= 0)) return true;
        cancelArmed();
      }
      Ticket ticket = new Ticket(executor, false, queue.peek().due);
      armed = ticket;
      ticket.future =
          executor.schedule(
              () -> tick(ticket, null),
              Math.max(0, ticket.due - clock.getAsLong()),
              TimeUnit.NANOSECONDS);
      refusalDelay = 0;
      stoppingLogged = false;
      return true;
    } catch (RuntimeException failure) {
      cancelArmed();
      if (ReleaseRetries.isStopping(failure, executor)) {
        drop(dropped, true, failure, initial);
        return false;
      }
      if (timer != null) {
        refusalDelay = refusalDelay == 0 ? firstRefusal : Math.min(maxRefusal, refusalDelay * 2);
        ScheduledExecutorService timerExecutor = null;
        try {
          timerExecutor = timer.get();
          Ticket ticket = new Ticket(timerExecutor, true, clock.getAsLong() + refusalDelay);
          armed = ticket;
          ticket.future =
              timerExecutor.schedule(() -> rearm(ticket), refusalDelay, TimeUnit.NANOSECONDS);
          stoppingLogged = false;
          long now = clock.getAsLong();
          if (!refusalWarned || now - refusalWarnedAt >= ReleaseRetries.WARN_INTERVAL.toNanos()) {
            if (initial != null && initial.retrying != null)
              initial.retrying.accept(refusalDelay, failure);
            else refusal.retrying(refusalDelay, failure);
            refusalWarned = true;
            refusalWarnedAt = now;
          }
          return true;
        } catch (RuntimeException timerFailure) {
          cancelArmed();
          drop(
              dropped,
              ReleaseRetries.isStopping(timerFailure, timerExecutor),
              timerFailure,
              initial);
          return false;
        }
      }
      drop(dropped, false, failure, initial);
      return false;
    }
  }

  private void cancelArmed() {
    if (armed != null && armed.future != null) armed.future.cancel(false);
    armed = null;
  }

  private void drop(
      List<Entry> dropped, boolean stopping, RuntimeException failure, Entry initial) {
    int count = 0;
    int retainedCount = 0;
    while (!queue.isEmpty()) {
      Entry entry = queue.remove();
      // While recovery runs, each refused entry that requests retention moves to the retained
      // queue. If the executor is stopping, the caller keeps the entry it is submitting.
      if (recovery == Recovery.RUNNING
          && (entry != initial || !stopping)
          && entry.retainWhenRefused.getAsBoolean()) {
        entry.retained = true;
        retained.add(entry);
        retainedCount++;
        continue;
      }
      entry.refusedDuringShutdown =
          stopping
              || (entry == initial
                  && recovery == Recovery.STOPPED
                  && entry.retainWhenRefused.getAsBoolean());
      pending.remove(entry.key, entry);
      dropped.add(entry);
      count++;
    }
    if (retainedCount > 0) {
      long now = clock.getAsLong();
      if (!refusalWarned || now - refusalWarnedAt >= ReleaseRetries.WARN_INTERVAL.toNanos()) {
        log.warnf(
            failure,
            "Retaining %s refused %s for the runtime's retry buffer tick",
            retainedCount,
            kind);
        refusalWarned = true;
        refusalWarnedAt = now;
      }
    }
    if (count > 0 && (!stopping || !stoppingLogged)) {
      if (!stopping
          && count == 1
          && initial != null
          && !initial.retained
          && initial.refused != null)
        initial.refused.accept(initial.refusedDuringShutdown, failure);
      else refusal.dropped(count, stopping, failure);
    }
    if (stopping && count > 0) stoppingLogged = true;
  }

  void startRecovery(Object owner) {
    synchronized (lock) {
      if (recovery != Recovery.RUNNING) outstandingProbe = null;
      recoveryOwners.add(owner);
      recovery = Recovery.RUNNING;
    }
  }

  void stopRecovery(Object owner) {
    List<Entry> dropped = new ArrayList<>();
    synchronized (lock) {
      recoveryOwners.remove(owner);
      if (!recoveryOwners.isEmpty()) return;
      recovery = Recovery.STOPPED;
      outstandingProbe = null;
      while (!retained.isEmpty()) {
        Entry entry = retained.remove();
        pending.remove(entry.key, entry);
        entry.refusedDuringShutdown = true;
        dropped.add(entry);
      }
    }
    notifyDropped(dropped);
  }

  /** Runs one due write inline and offers the rest to the release executor. */
  void recoverRetained() {
    if (Thread.currentThread().isInterrupted()) return;
    Entry entry = null;
    synchronized (lock) {
      if (recovery != Recovery.RUNNING || running >= parallelism || retained.isEmpty()) return;
      if (retained.peek().due - clock.getAsLong() <= 0) {
        entry = retained.remove();
        running++;
      }
    }
    if (entry != null) {
      try {
        runEntry(entry);
      } finally {
        finishTick();
      }
    }
    Probe probe;
    synchronized (lock) {
      if (retained.isEmpty() || running >= parallelism || Thread.currentThread().isInterrupted())
        return;
      // A managed executor can accept a probe and never run it.
      long now = clock.getAsLong();
      if (outstandingProbe != null && now - outstandingProbe.offeredAt() < PROBE_TIMEOUT_NANOS)
        return;
      probe = new Probe(now);
      outstandingProbe = probe;
    }
    try {
      scheduler.get().schedule(() -> tick(null, probe), 0, TimeUnit.NANOSECONDS);
    } catch (RuntimeException refused) {
      synchronized (lock) {
        if (outstandingProbe == probe) outstandingProbe = null;
      }
    }
  }

  private void rearm(Ticket ticket) {
    List<Entry> dropped = new ArrayList<>();
    synchronized (lock) {
      if (armed != ticket) return;
      armed = null;
      arm(dropped);
    }
    notifyDropped(dropped);
  }

  private void tick(@Nullable Ticket ticket, @Nullable Probe probe) {
    synchronized (lock) {
      if (ticket == null) {
        if (outstandingProbe == probe) outstandingProbe = null;
        // Transfer ownership under the same lock that stopRecovery uses to drop entries.
        if (recovery != Recovery.RUNNING
            || retained.isEmpty()
            || running >= parallelism
            || Thread.currentThread().isInterrupted()) return;
        // A running probe ends refusal backoff so the next batch can start immediately.
        if (armed != null && armed.timer) cancelArmed();
        refusalDelay = 0;
        stoppingLogged = false;
        while (!retained.isEmpty()) {
          Entry entry = retained.remove();
          entry.retained = false;
          queue.add(entry);
        }
      } else {
        if (armed != ticket) return;
        armed = null;
        if (running >= parallelism) return;
      }
      running++;
      long now = clock.getAsLong();
      long lag = queue.isEmpty() ? 0 : Math.max(0, now - queue.peek().due);
      if (pending.size() > 1000 || lag > Duration.ofMinutes(1).toNanos()) warnBacklog(now);
    }
    long started = clock.getAsLong();
    try {
      for (int processed = 0; processed < MAX_ITEMS; processed++) {
        Entry entry;
        List<Entry> dropped = new ArrayList<>();
        synchronized (lock) {
          if (queue.isEmpty() || queue.peek().due - clock.getAsLong() > 0) break;
          entry = queue.remove();
          arm(dropped);
        }
        notifyDropped(dropped);
        runEntry(entry);
        if (clock.getAsLong() - started >= TICK_NANOS) break;
      }
    } finally {
      finishTick();
    }
  }

  private void runEntry(Entry entry) {
    Long next = null;
    try {
      next = entry.attempt.run();
    } catch (Error failure) {
      boolean owned;
      synchronized (lock) {
        owned = pending.remove(entry.key, entry);
      }
      log.errorf(failure, "Error while retrying %s", kind);
      if (owned) notifyDropped(List.of(entry));
      throw failure;
    } finally {
      List<Entry> dropped = new ArrayList<>();
      synchronized (lock) {
        if (next == null) pending.remove(entry.key, entry);
        else if (entry.retained && recovery != Recovery.RUNNING) {
          entry.refusedDuringShutdown = true;
          if (pending.remove(entry.key, entry)) dropped.add(entry);
        } else if (pending.get(entry.key) == entry) enqueue(entry, next);
        arm(dropped);
      }
      notifyDropped(dropped);
    }
  }

  private void finishTick() {
    List<Entry> dropped = new ArrayList<>();
    synchronized (lock) {
      running--;
      arm(dropped);
    }
    notifyDropped(dropped);
  }

  // Called with lock held, sharing one throttle for queue-time and tick-time warnings.
  private void warnBacklog(long now) {
    if (backlogWarned && now - backlogWarnedAt < ReleaseRetries.WARN_INTERVAL.toNanos()) return;
    long lag = queue.isEmpty() ? 0 : Math.max(0, now - queue.peek().due);
    log.warnf(
        "Backlog of %s: %s pending; oldest entry %s seconds past due",
        kind, pending.size(), TimeUnit.NANOSECONDS.toSeconds(lag));
    backlogWarned = true;
    backlogWarnedAt = now;
  }

  private void notifyDropped(List<Entry> dropped) {
    for (Entry entry : dropped) {
      try {
        entry.dropped.run();
      } catch (RuntimeException | Error failure) {
        log.errorf(failure, "Dropped callback failed for %s", kind);
      }
    }
  }
}
