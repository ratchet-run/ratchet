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
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.store.spi.ArchiveStore;

/**
 * Runs one retention pass: moves finished jobs that are past the retention period to the archive,
 * then purges archive rows older than three times that period. A singleton lease keeps the pass to
 * one node at a time.
 *
 * <p>The {@code NOT_SUPPORTED} boundary is load bearing. Each store call must commit on its own.
 * Inside a wider transaction, one job that cannot be moved would roll back every batch before it
 * and the purge.
 */
@ApplicationScoped
@Transactional(TxType.NOT_SUPPORTED)
public class JobArchivePass {
  private static final Logger log = Logger.getLogger(JobArchivePass.class);

  private static final String ARCHIVED_BY_SYSTEM = "system";
  private static final String ARCHIVE_REASON_RETENTION = "retention_policy";
  private static final String LEASE_NAME = "jobArchiver";
  private static final Duration LEASE_TTL = Duration.ofHours(2);

  private final ArchiveStore archiveStore;
  private final SingletonLeaseService singletonLeaseService;
  private final Clock clock;

  protected JobArchivePass() {
    this((ArchiveStore) null, null, null);
  }

  @Inject
  public JobArchivePass(Instance<ArchiveStore> stores, SingletonLeaseService leases, Clock clock) {
    this(stores.isResolvable() ? stores.get() : null, leases, clock);
  }

  public JobArchivePass(ArchiveStore store, SingletonLeaseService leases, Clock clock) {
    this.archiveStore = store;
    this.singletonLeaseService = leases;
    this.clock = clock;
  }

  /** Returns whether the store can archive jobs at all. */
  public boolean isSupported() {
    return archiveStore != null;
  }

  /**
   * Runs one pass, or returns at once when another node holds the lease. The purge runs even when
   * archiving fails. The first failure is then thrown, after it has been logged here.
   */
  public void run(Duration retention, int batchSize) {
    Optional<SingletonLease> lease = singletonLeaseService.tryAcquire(LEASE_NAME, LEASE_TTL);
    if (lease.isEmpty()) {
      log.debug("Job archiving skipped - singleton lease held by another node");
      return;
    }

    try (SingletonLease ignored = lease.get()) {
      RuntimeException failure = archive(retention, batchSize);
      try {
        purge(retention);
      } catch (RuntimeException e) {
        EngineScheduler.rethrowOutOfMemory(e);
        log.error("Archive purge failed", e);
        if (failure == null) {
          failure = e;
        } else if (failure != e) {
          failure.addSuppressed(e);
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  private void purge(Duration retention) {
    Instant cutoff = clock.instant().minus(retention.multipliedBy(3));
    int purged = archiveStore.purgeArchivedJobs(cutoff);
    if (purged > 0) {
      log.infof("Purged %s archived jobs older than %s", purged, cutoff);
    }
  }

  /** Returns the first failure, already logged, or {@code null} when every job moved. */
  private RuntimeException archive(Duration retention, int batchSize) {
    Map<UUID, RuntimeException> failed = new LinkedHashMap<>();
    RuntimeException stopped = null;
    try {
      Instant cutoff = clock.instant().minus(retention);
      log.infof("Starting job archiving for jobs older than %s", cutoff);
      long eligible = archiveStore.countJobsForArchiving(cutoff);
      if (eligible == 0) {
        log.info("No jobs found for archiving");
        return null;
      }
      log.infof("Found %s jobs eligible for archiving", eligible);

      int archived = 0;
      // This ends because every round either moves at least one job or stops the pass.
      while (true) {
        // Jobs that already failed are still in the table. Ask for that many more, so that they
        // cannot crowd out the jobs behind them.
        List<UUID> ids =
            archiveStore.findJobIdsForArchiving(cutoff, batchSize + failed.size()).stream()
                .filter(id -> !failed.containsKey(id))
                .limit(batchSize)
                .toList();
        if (ids.isEmpty()) {
          break;
        }
        int moved = move(ids, failed);
        archived += moved;
        if (ids.size() < batchSize) {
          break;
        }
        if (moved == 0) {
          log.errorf(
              "None of %s jobs could be archived. This pass stops here, so newer jobs may stay in"
                  + " the job table until these are fixed or deleted.",
              ids.size());
          break;
        }
      }
      log.infof("Job archiving completed: %s jobs archived, %s failed", archived, failed.size());
    } catch (RuntimeException e) {
      EngineScheduler.rethrowOutOfMemory(e);
      log.error("Job archiving stopped early. The next pass will try the remaining jobs.", e);
      stopped = e;
    }

    if (failed.isEmpty()) {
      return stopped;
    }
    RuntimeException first = failed.values().iterator().next();
    if (stopped != null && stopped != first) {
      first.addSuppressed(stopped);
    }
    return first;
  }

  /** Moves the jobs as one batch. If the batch is rejected, moves them one at a time. */
  private int move(List<UUID> ids, Map<UUID, RuntimeException> failed) {
    try {
      return archiveStore.archiveAndDeleteJobsBatch(
          ids, ARCHIVE_REASON_RETENTION, ARCHIVED_BY_SYSTEM);
    } catch (RuntimeException e) {
      EngineScheduler.rethrowOutOfMemory(e);
      // A transient store error says nothing about the job, so it stops the pass.
      if (e instanceof RatchetTransientStoreException) {
        throw e;
      }
      if (ids.size() == 1) {
        UUID id = ids.get(0);
        failed.put(id, e);
        log.warnf("Job %s could not be archived and stays in the job table: %s", id, reason(e));
        return 0;
      }
      log.infof(
          "A batch of %s jobs was rejected (%s). Moving its jobs one at a time.",
          ids.size(), reason(e));
    }
    int moved = 0;
    for (UUID id : ids) {
      moved += move(List.of(id), failed);
    }
    return moved;
  }

  /** Names the error without its message, because a message can quote data from the job. */
  private static String reason(Throwable failure) {
    Throwable root = failure;
    // The limit guards against a cause chain that is a cycle.
    for (int depth = 0; depth < 50; depth++) {
      if (root instanceof SQLException sql) {
        return "%s, SQLState %s, vendor code %d"
            .formatted(sql.getClass().getName(), sql.getSQLState(), sql.getErrorCode());
      }
      if (root.getCause() == null) {
        break;
      }
      root = root.getCause();
    }
    return root.getClass().getName();
  }
}
