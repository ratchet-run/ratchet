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
package run.ratchet.store.spi;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.store.entity.JobEntity;

/**
 * Bulk operations for jobs.
 *
 * <p><b>SPI contract:</b> Implementations must clear the JPA persistence context ({@code
 * EntityManager.clear()}) after native JDBC bulk write operations to prevent stale entity state.
 */
@Incubating
public interface JobBulkStore {

  /**
   * Inserts jobs in bulk. Transaction attribute: {@code REQUIRED}.
   *
   * <p>As with {@link JobCrudStore#create}, a job created in a terminal state does not reserve its
   * business key. A store whose writes wait on uncommitted keys must write the business-key
   * reservations before the idempotency keys and job rows, as create does. Otherwise a bulk insert
   * and a create that share both keys can deadlock.
   *
   * <p>Create recurring masters through {@link RecurringJobStore#createRecurring}. If the list
   * contains a recurring master, this method rejects the whole list before changing the supplied
   * jobs, writing job data, or reserving keys.
   *
   * @throws IllegalArgumentException if any job has type {@code RECURRING}
   */
  void bulkInsert(List<JobEntity> jobs);

  /**
   * Deletes jobs by id in bulk. Transaction attribute: {@code REQUIRED}.
   *
   * <p>Skips a job whose business key is held after a running cancel, and leaves that job and its
   * hold in place. Lock the queue rows and then the job rows before checking the holds, as {@link
   * JobCrudStore#delete} does.
   *
   * @param ids the jobs to delete
   * @return the number of jobs deleted, which excludes skipped held jobs
   */
  int deleteJobsByIds(List<UUID> ids);

  /** Deletes old DLQ rows. Transaction attribute: {@code REQUIRED}. */
  int deleteDlqOlderThan(Instant cutoff);

  /** Reads completion metadata without decoding payloads. Transaction attribute: REQUIRED. */
  Optional<JobEntity> findOrphanCompletionSnapshot(UUID jobId);

  /**
   * Reads up to {@code limit} RUNNING rows whose picked_at is before {@code cutoff} and whose owner
   * has no heartbeat at or after cutoff (including rows without an owner), with no crash-count
   * filter. A store reads oldest picked_at first when an index supports that order; progress does
   * not depend on it. Rechecks candidates before changing them and closes every confirmed row's
   * RUNNING executions as FAILED with {@code JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE}.
   *
   * <p>Rows below {@code maxCrashRedeliveries} (missing count means zero) become PENDING, with
   * owner and picked_at cleared, crash count incremented and updated_at set to now. Exhausted rows
   * stay RUNNING with the same owner, crash count and claim_seq; picked_at and updated_at are both
   * set to the current JVM time ({@link Instant#now()}). This defers them for one grace period.
   * Both changes increment the job version ({@link JobEntity#getVersion()}), so a save of an entity
   * read before the page fails its version check. Every confirmed row leaves the candidate window
   * for this cutoff. Returns (scanned, reset, 0, exhausted), with the page's exhausted claims in
   * original picked_at order for the engine to fail.
   *
   * <p>One transaction per call, never joined to a caller's transaction. A nonpositive limit
   * touches nothing and returns {@link OrphanRecovery#none()}.
   */
  OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit);

  /**
   * Reads up to {@code limit} RUNNING rows owned by {@code nodeId}, with no time cutoff and in no
   * guaranteed order. Rechecks candidates and closes their RUNNING execution rows as FAILED with
   * {@code JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE}. Resets rows below the maximum to
   * PENDING, clears owner and picked_at, increments crash count (missing means zero), and sets
   * updated_at to now. For rows at or above the maximum, clears the owner, preserving status,
   * picked_at and claim_seq so a later periodic page can fail them. Both changes increment the job
   * version ({@link JobEntity#getVersion()}), so a save of an entity read before the call fails its
   * version check.
   *
   * <p>Returns (scanned, reset, released, empty exhausted list). One transaction per call, never
   * joined to a caller's transaction. A nonpositive limit touches nothing and returns {@link
   * OrphanRecovery#none()}.
   */
  OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit);

  /**
   * Closes up to {@code limit} RUNNING execution rows started before {@code cutoff} whose job is
   * not RUNNING and has not changed since {@code cutoff}, or no longer exists.
   *
   * <p>Sets status to FAILED, ended_at to store now, and error_message to {@code
   * JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE}; other columns are unchanged. Leaves rows of
   * RUNNING jobs, jobs changed at or after the cutoff, rows started at or after the cutoff, and
   * rows not RUNNING alone. The default does nothing; stores recording executions should override
   * it. Transaction attribute: REQUIRED.
   *
   * @param cutoff exclusive cutoff for execution start and job change times
   * @param limit maximum rows to close; values at or below zero touch nothing
   * @return number of rows closed
   */
  default int closeStaleExecutions(Instant cutoff, int limit) {
    return 0;
  }

  /**
   * Deletes the business-key holds whose cancelled claim ran on one of these nodes. Orphan recovery
   * calls it for nodes it has judged dead, and a node calls it for its own id at start-up. Normal
   * reservations are never touched.
   *
   * <p>Implementations should not wait for a hold row another transaction has locked. They skip it,
   * and it stays until a later release for that node or the expiry sweep removes it. The bundled
   * SQL stores lock the candidates with a skip-locked read. {@link
   * NodeStore#deleteInactiveNodesByIds} keeps the row of a node with a skipped hold, so the orphan
   * scan calls this again for that node on its next run.
   *
   * @return number of holds deleted, counting only holds this call deleted
   */
  int releaseBusinessKeyHolds(List<String> nodeIds);

  /**
   * Performs periodic cleanup for the given IDs if their current heartbeat is strictly before
   * cutoff. Built-in stores bind the check to the write. The default preserves the legacy cleanup
   * behavior for existing implementations.
   */
  default int releaseBusinessKeyHolds(List<String> nodeIds, Instant cutoff) {
    return releaseBusinessKeyHolds(nodeIds);
  }

  /**
   * Deletes up to {@code limit} business-key holds whose expiry is before {@code now}. Normal
   * reservations are never touched.
   *
   * <p>Implementations should not wait for a hold row another transaction has locked. They skip it,
   * and it stays until a later sweep removes it. A skipped hold should not use up {@code limit}.
   * The bundled SQL stores read the expired holds in expiry order, one page at a time, and lock
   * each page with a skip-locked read. They read the next page while fewer than {@code limit} holds
   * are deleted, up to ten pages per call. So when the first ten times {@code limit} expired holds
   * are all locked, the holds behind them wait for a later call.
   *
   * @return number of holds deleted, counting only holds this call deleted
   */
  int deleteExpiredBusinessKeyHolds(Instant now, int limit);
}
