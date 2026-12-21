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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.jboss.logging.Logger;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.spi.ExecutorProvider;

/**
 * Runs a {@link JobArchivePass} on a cron schedule and on request.
 *
 * <p>This bean declares no transaction. The scheduler calls back into it, and some containers
 * intercept that call, so a class-level transaction would wrap the whole pass.
 */
@ApplicationScoped
public class DefaultJobArchivingService implements JobArchivingService {

  private static final Logger log = Logger.getLogger(DefaultJobArchivingService.class);

  private final JobArchivePass archivePass;
  private final ExecutorProvider executorProvider;
  private final Clock clock;

  @SuppressWarnings("java:S3077")
  private volatile ScheduledExecutorService scheduler;

  private volatile Duration retentionPeriod;
  private volatile int batchSize;
  private volatile Cron cron;
  private volatile ZoneId zone;
  private volatile boolean enabled;

  private volatile boolean stopped = false;
  private ScheduledFuture<?> handle;
  private Instant planned;

  protected DefaultJobArchivingService() {
    this(null, null, null);
  }

  @Inject
  public DefaultJobArchivingService(
      JobArchivePass archivePass, ExecutorProvider executorProvider, Clock clock) {
    this.archivePass = archivePass;
    this.executorProvider = executorProvider;
    this.clock = clock;
  }

  @Override
  public synchronized void stop() {
    stopped = true;
    if (handle != null) {
      handle.cancel(false);
      handle = null;
    }
  }

  @Override
  public void init(
      ScheduledExecutorService scheduler,
      boolean enabled,
      long retentionDays,
      int batchSize,
      Cron cronExpression) {
    this.scheduler = scheduler;
    if (!archivePass.isSupported()) {
      this.enabled = false;
      log.info("ArchiveStore capability not advertised by the store — job archiving is disabled");
      return;
    }

    this.enabled = enabled;

    if (!enabled) {
      log.info("Job archiving is disabled");
      return;
    }

    this.cron = cronExpression;
    this.zone = ZoneId.systemDefault();
    this.retentionPeriod = Duration.ofDays(retentionDays);
    this.batchSize = batchSize;

    scheduleNext();

    log.infof(
        "Job archiving service initialized: retention=%s days, batch=%d", retentionDays, batchSize);
  }

  @Override
  public Future<?> triggerArchiving() {
    if (!enabled) {
      log.warn("Cannot trigger archiving: service is disabled");
      return CompletableFuture.completedFuture(null);
    }

    log.info("Manual archiving trigger requested");
    return executorProvider
        .getJobExecutor()
        .submit(() -> archivePass.run(retentionPeriod, batchSize));
  }

  void run() {
    if (stopped) return;
    if (!enabled) {
      log.debug("Job archiving is disabled, skipping run");
      return;
    }

    try {
      archivePass.run(retentionPeriod, batchSize);
    } catch (Exception e) {
      EngineScheduler.rethrowOutOfMemory(e);
      // The pass logged the details. Do not repeat its message, which can quote job data.
      log.warn("Scheduled archive pass failed");
    } finally {
      scheduleNext();
    }
  }

  private synchronized void scheduleNext() {
    if (!enabled || stopped) {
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
