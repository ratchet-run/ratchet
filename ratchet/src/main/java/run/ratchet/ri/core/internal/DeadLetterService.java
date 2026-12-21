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

import com.cronutils.model.Cron;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.jboss.logging.Logger;
import run.ratchet.api.event.AbstractJobSchedulerEvent;
import run.ratchet.api.event.JobDlqEvent;
import run.ratchet.api.event.JobFailedEvent;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.ri.core.internal.DurableTerminalEvents.PreparedDlqEvents;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ErrorSanitizer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobTerminalStore;

/**
 * Manages the Dead Letter Queue (DLQ): moves permanently failed jobs there and purges old entries
 * on a cron schedule.
 *
 * <p>Internal RI service. Public methods inherit the class-level Jakarta Transactions {@code
 * REQUIRED} behavior unless a method declares a narrower transaction attribute.
 */
@ApplicationScoped
@Transactional
public class DeadLetterService {

  private static final Logger log = Logger.getLogger(DeadLetterService.class);

  private static final String LEASE_NAME = "dlqPurger";
  private static final Duration LEASE_TTL = Duration.ofMinutes(10);

  private ScheduledExecutorService scheduler;
  private final JobBulkStore jobBulkStore;
  private final JobTerminalStore jobTerminalStore;
  private final SingletonLeaseService singletonLeaseService;
  private final InternalEventPublisher eventPublisher;
  private final ErrorSanitizer errorSanitizer;
  private final Clock clock;

  private final AfterCommitRegistrar afterCommitRegistrar;

  private final DurableTerminalEvents durableEvents;

  /** Builds the DLQ event before the atomic completion plan is committed. */
  public JobDlqEvent prepareDlqEvent(JobEntity job, Throwable cause) {
    String error = job.getLastError() != null ? job.getLastError() : sanitizeSafely(cause);
    return new JobDlqEvent(
        job.getId(),
        job.getBusinessKey(),
        job.getRecurringMasterId(),
        job.getPublicJobType(),
        job.getPriority(),
        job.getPickedBy(),
        effective().instant(),
        error,
        Math.max(0, job.getAttempts()));
  }

  /** Retains DLQ metadata and logging while publishing the already planned objects. */
  @Transactional(TxType.MANDATORY)
  public void recordDlqTransitionInCurrentTransaction(JobEntity job, PreparedDlqEvents prepared) {
    JobDlqEvent dlq = prepared.dlq();
    List<AbstractJobSchedulerEvent> events = prepared.events();
    job.setLastError(dlq.getErrorMessage());
    if (durableEvents != null && durableEvents.enabled())
      PostExecutionHandler.deferPostCommit(() -> durableEvents.publishAfterCommit(events));
    else if (eventPublisher != null)
      publishAfterCommit(() -> events.forEach(eventPublisher::publish));
    log.warnf("Job %s moved to DLQ", job.getId());
  }

  /** Publishes a prepared DLQ transition after its store commit. */
  @Transactional(TxType.NOT_SUPPORTED)
  public void recordPreparedDlqTransitionAfterCommit(JobEntity job, PreparedDlqEvents prepared) {
    job.setLastError(prepared.dlq().getErrorMessage());
    if (durableEvents != null && durableEvents.enabled())
      durableEvents.publishNow(prepared.events());
    else if (eventPublisher != null)
      publishAfterCommit(() -> prepared.events().forEach(eventPublisher::publish));
    log.warnf("Job %s moved to DLQ", job.getId());
  }

  private Duration purgeAfter;
  private Cron cron;
  private ZoneId zone;

  private volatile boolean stopped = false;
  private ScheduledFuture<?> handle;
  private Instant planned;

  protected DeadLetterService() {
    this.durableEvents = null;
    this.jobBulkStore = null;
    this.jobTerminalStore = null;
    this.singletonLeaseService = null;
    this.eventPublisher = null;
    this.errorSanitizer = null;
    this.clock = null;
    this.afterCommitRegistrar = null;
  }

  public DeadLetterService(
      JobBulkStore jobBulkStore,
      JobTerminalStore jobTerminalStore,
      SingletonLeaseService singletonLeaseService,
      InternalEventPublisher eventPublisher,
      ErrorSanitizer errorSanitizer,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar) {
    this(
        jobBulkStore,
        jobTerminalStore,
        singletonLeaseService,
        eventPublisher,
        errorSanitizer,
        clock,
        afterCommitRegistrar,
        null);
  }

  @Inject
  public DeadLetterService(
      JobBulkStore jobBulkStore,
      JobTerminalStore jobTerminalStore,
      SingletonLeaseService singletonLeaseService,
      InternalEventPublisher eventPublisher,
      ErrorSanitizer errorSanitizer,
      Clock clock,
      AfterCommitRegistrar afterCommitRegistrar,
      DurableTerminalEvents durableEvents) {
    this.jobBulkStore = jobBulkStore;
    this.jobTerminalStore = jobTerminalStore;
    this.singletonLeaseService = singletonLeaseService;
    this.eventPublisher = eventPublisher;
    this.errorSanitizer = errorSanitizer;
    this.clock = clock;
    this.afterCommitRegistrar = afterCommitRegistrar;
    this.durableEvents = durableEvents;
  }

  /**
   * Records a DLQ transition that the caller has already applied with a successful status CAS.
   *
   * <p>This path deliberately does not repeat the terminal store mutation. It publishes only the
   * after-commit {@link JobDlqEvent}, because callers that own the successful status CAS also own
   * the preceding {@link JobFailedEvent}. It is reserved for callers that can prove they won the
   * transition race.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRES_NEW}. The caller has already committed the
   * terminal status transition, so event delivery must not be suppressed if later batch or workflow
   * bookkeeping rolls back.
   */
  @Transactional(TxType.REQUIRES_NEW)
  public void recordDlqTransition(JobEntity job, Throwable cause) {
    String persistedError = job.getLastError();
    recordCallerOwnedTransition(
        job, persistedError != null ? persistedError : sanitizeSafely(cause), List.of());
  }

  /**
   * Registers one ordered terminal timeout event sequence on the caller's active transaction.
   *
   * <p>The timeout transition, its typed timeout event, {@link JobFailedEvent}, and {@link
   * JobDlqEvent} must share one commit outcome. A single after-commit callback publishes {@code
   * eventsBeforeDlq} in order and the DLQ event last, so a later batch/workflow bookkeeping failure
   * suppresses the complete sequence on rollback.
   *
   * <p><b>Transaction attribute:</b> {@code MANDATORY}. Timeout lifecycle routing already runs in
   * {@link PostExecutionHandler}'s independent transaction; starting another transaction here would
   * publish the DLQ event before that outer transition commits.
   */
  @Transactional(TxType.MANDATORY)
  public void recordDlqTransitionInCurrentTransaction(
      JobEntity job, Throwable cause, List<? extends AbstractJobSchedulerEvent> eventsBeforeDlq) {
    String persistedError = job.getLastError();
    recordCallerOwnedTransition(
        job,
        persistedError != null ? persistedError : sanitizeSafely(cause),
        Objects.requireNonNull(eventsBeforeDlq, "eventsBeforeDlq must not be null"));
  }

  /**
   * Returns the error text to store with a failed job. The method is public because a Micronaut
   * proxy runs any other method on itself, where the sanitizer is null.
   */
  public String sanitizeForCompletion(Throwable cause) {
    return sanitizeSafely(cause);
  }

  private String sanitizeSafely(Throwable cause) {
    try {
      String sanitized = errorSanitizer.sanitize(cause);
      return sanitized != null ? sanitized : fallbackError(cause);
    } catch (Throwable sanitizerError) {
      log.warnf(
          sanitizerError,
          "Error sanitizer failed while preparing DLQ metadata; using exception class fallback");
      return fallbackError(cause);
    }
  }

  private static String fallbackError(Throwable cause) {
    return cause == null ? "null" : cause.getClass().getName();
  }

  private void recordCallerOwnedTransition(
      JobEntity job, String sanitized, List<? extends AbstractJobSchedulerEvent> eventsBeforeDlq) {
    job.setLastError(sanitized);
    publishDlqEvent(job, sanitized, eventsBeforeDlq);

    log.warnf("Job %s moved to DLQ", job.getId());
  }

  private void publishDlqEvent(
      JobEntity job,
      String sanitizedError,
      List<? extends AbstractJobSchedulerEvent> eventsBeforeDlq) {
    if (eventPublisher == null) {
      return;
    }
    List<AbstractJobSchedulerEvent> orderedEvents = List.copyOf(eventsBeforeDlq);
    JobDlqEvent event =
        new JobDlqEvent(
            job.getId(),
            job.getBusinessKey(),
            job.getRecurringMasterId(),
            job.getPublicJobType(),
            job.getPriority(),
            job.getPickedBy(),
            effective().instant(),
            sanitizedError,
            Math.max(0, job.getAttempts()));
    publishAfterCommit(
        () -> {
          orderedEvents.forEach(eventPublisher::publish);
          eventPublisher.publish(event);
        });
  }

  private void publishAfterCommit(Runnable action) {
    PostExecutionHandler.deferPostCommit(
        () -> AfterCommitActions.runOrWarn(afterCommitRegistrar, "dead-letter events", action));
  }

  /**
   * Stops future DLQ purge scheduling.
   *
   * <p><b>Transaction attribute:</b> {@code NOT_SUPPORTED}. Called from {@code @PreDestroy} during
   * shutdown to cancel the next purge. Opening a JDBC transaction just for that risks spurious
   * connection-pool activity when the pool is already tearing down.
   */
  @Transactional(Transactional.TxType.NOT_SUPPORTED)
  public synchronized void stop() {
    stopped = true;
    if (handle != null) {
      handle.cancel(false);
      handle = null;
    }
  }

  /**
   * Configures DLQ retention and schedules the first purge tick.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}, inherited from the class-level {@link
   * Transactional}.
   */
  public void init(ScheduledExecutorService scheduler, long purgeDays, Cron cronExpression) {
    this.scheduler = scheduler;
    this.purgeAfter = Duration.ofDays(purgeDays);
    this.cron = cronExpression;
    this.zone = ZoneId.systemDefault();

    scheduleNext();

    log.infof("DeadLetterService scheduled DLQ purge (retention=%s days)", purgeDays);
  }

  /**
   * Runs one scheduled purge tick.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED} when the container intercepts the call. Weld
   * also intercepts the scheduled executor callback, but not every container has to, so this method
   * does not rely on the interceptor boundary for correctness.
   */
  void run() {
    if (stopped) return;
    try {
      purge();
    } finally {
      scheduleNextAfterRun();
    }
  }

  /**
   * Deletes expired DLQ rows when this node holds the purge lease.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED} when invoked through a CDI proxy. The
   * scheduled tick calls this method from {@link #run}. Purge failures are logged as
   * background-task failures.
   */
  void purge() {
    try {
      Optional<SingletonLease> lease = singletonLeaseService.tryAcquire(LEASE_NAME, LEASE_TTL);
      if (lease.isEmpty()) {
        log.debug("DLQ purge skipped - singleton lease held by another node");
        return;
      }

      try (SingletonLease ignored = lease.get()) {
        Instant cutoff = effective().instant().minus(purgeAfter);
        int deleted = jobBulkStore.deleteDlqOlderThan(cutoff);
        if (deleted > 0) {
          log.infof("Purged %s DLQ rows older than %s", deleted, cutoff);
        }
      }
    } catch (Exception e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.error("DLQ purge failed", e);
    }
  }

  private void scheduleNextAfterRun() {
    try {
      scheduleNext();
    } catch (RuntimeException e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.warnf(e, "DLQ purge reschedule failed");
    }
  }

  private synchronized void scheduleNext() {
    if (stopped) {
      return;
    }
    Instant now = effective().instant();
    Optional<Instant> next = RecurringFireTime.nextMaintenance(cron, now, planned, zone);

    if (next.isEmpty()) {
      return;
    }
    planned = next.get();
    handle =
        scheduler.schedule(
            this::run, Duration.between(now, planned).toMillis(), TimeUnit.MILLISECONDS);
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
