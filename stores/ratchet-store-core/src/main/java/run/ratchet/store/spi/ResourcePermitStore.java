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
import java.util.function.Predicate;
import run.ratchet.api.Incubating;
import run.ratchet.api.Nullable;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.store.entity.JobEntity;

/** Resource permit management operations for concurrency limiting. */
@Incubating
public interface ResourcePermitStore {

  /** A parked waiter that a wake-up made due again. */
  record WokenWaiter(UUID jobId, int priority, @Nullable String executionTarget) {}

  /**
   * Makes up to the free capacity of live head waiters due again, setting each one's due time back
   * to when it started waiting. Live waiters that are already running use up capacity but are not
   * returned. Lease times are never renewed here. A head whose job's due time changed after the
   * store read the line (for example a user reschedule, which also removes its waiter row) is not
   * woken. A head is woken only while its job still names {@code resource}.
   *
   * <p>The wake never waits on a job row that another transaction holds. A store with row locks
   * skips that head and does not return it. A skipped head that is still waiting becomes due at its
   * own retry time, at a later wake-up or at the sweep, so its share of capacity can stay unused
   * until then. A store whose transactions abort on a write conflict retries the whole wake
   * instead.
   *
   * <p>A wake increments the job version ({@link JobEntity#getVersion()}) of each job it wakes, so
   * a save of an entity read before it fails its version check.
   *
   * <p>Transaction attribute: {@code REQUIRES_NEW}. The resource lock must be the first lock of the
   * transaction, and the release or clean-up that freed the capacity must already be committed.
   */
  List<WokenWaiter> wakeWaiters(String resource);

  /**
   * Returns at most {@code limit} distinct resource names that have waiter rows, in ascending
   * order, strictly greater than {@code after} (all names when {@code after} is null). One indexed
   * read. Transaction attribute: {@code REQUIRED}.
   */
  List<String> findResourcesWithWaiters(@Nullable String after, int limit);

  /**
   * Deletes up to {@code limit} waiter rows whose job has no queue row, or whose queue status is
   * not PENDING, RUNNING or PAUSED. Returns the number deleted. Transaction attribute: {@code
   * REQUIRES_NEW}. A row that a park renewed after the store selected it is kept.
   */
  int deleteStaleWaiters(int limit);

  /** Resources freed by one permit scan page and the cursor for the next page. */
  record PermitSweepPage(@Nullable UUID nextCursor, List<String> freedResources) {
    public PermitSweepPage {
      freedResources = List.copyOf(freedResources);
    }
  }

  /**
   * Examines at most {@code limit} permits after the store's opaque cursor, or from the beginning
   * when the cursor is null, restricted to the calling node. Deletes permits whose job has no
   * current RUNNING claim with that permit's identity and whose worker has ended. After reading
   * each candidate, consult the live {@code workerUsesPermit} predicate with its permit id. Taking
   * a snapshot of active workers before reading the page can miss a new acquisition. Returns only
   * resources for which a permit was deleted and a null cursor at the end of the scan. Wake waiters
   * after this transaction commits.
   *
   * <p>Transaction attribute: {@code REQUIRES_NEW}.
   */
  default PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    return new PermitSweepPage(null, List.of());
  }

  /** Outcome of {@link #tryAcquirePermit(String, UUID, long, String)}. */
  enum AcquireResult {
    /** The claim holds the permit. */
    ACQUIRED,
    /** The claim was parked because capacity or earlier live waiters blocked it. */
    AT_CAPACITY,
    /** The claim did not own the running job when the store checked it. */
    SUPERSEDED
  }

  /**
   * Attempts to acquire capacity for a configured resource. Returns {@code SUPERSEDED} unless the
   * job is RUNNING under {@code claimSeq} and picked by {@code nodeId}. The permit records {@code
   * nodeId}.
   *
   * <p>The resource lock is the first lock in this transaction. An unknown resource throws before
   * the non-locking, point-in-time RUNNING/claim check. A superseded claim writes nothing. A claim
   * change after this check may still allow an available permit to be acquired. The same claim
   * acquires idempotently; older claims' permits still consume capacity.
   *
   * <p>Live waiters are ordered by priority descending, original due time ascending, then job id
   * ascending. A waiter is live only while its lease is current and its queue status is PENDING or
   * RUNNING. Available capacity is granted only when fewer live waiters are ahead than slots free.
   * Success removes the caller's waiter row. Otherwise the store parks the job atomically at the
   * clock its claim compares against plus retry delay (PAUSED in a paused batch), preserving
   * attempts and its first wait key, and renews the lease. A fenced park miss returns SUPERSEDED
   * and parks nothing.
   *
   * <p>A park increments the job version ({@link JobEntity#getVersion()}), so a save of an entity
   * read before it fails its version check.
   *
   * <p>A waiter row is written only while {@code resource} is the job's stored resource, checked
   * under a job-row lock or write conflict that a resource change must also take. An attempt for a
   * resource the job no longer names parks the job without a waiter row.
   *
   * <p>The acquire must start its transaction or be its first read: MySQL relies on creating the
   * REPEATABLE READ view after the resource limit lock.
   *
   * @param resource configured resource name to acquire against; never {@code null}
   * @param jobId job id the permit is being acquired for; never {@code null}
   * @param claimSeq claim that must own the running job when the store checks it
   * @param nodeId stable identity of the acquiring node; never {@code null} or blank
   * @return whether the claim acquired capacity, must wait, or did not own the job at the check
   * @throws ResourceNotConfiguredException when {@code resource} has no limit
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId);

  /**
   * Releases only the permit belonging to the supplied resource, job and claim. Missing permits are
   * a no-op. A permit that another claim of the same job holds stays in place.
   *
   * <p>Does not wake waiters. The engine calls {@link #wakeWaiters} in a separate transaction after
   * commit, keeping the resource lock first.
   *
   * @param resource configured resource name to release against; never {@code null}
   * @param jobId job id that owns the permit; never {@code null}
   * @param claimSeq claim that owns the permit
   * @throws RatchetTransientStoreException if the backing store cannot complete the release
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  void releasePermit(String resource, UUID jobId, long claimSeq);

  /**
   * Releases all permits for one job. Unknown jobs are a no-op.
   *
   * <p>Does not wake waiters. After commit, the engine calls {@link #wakeWaiters} in a separate
   * transaction so its resource lock is first.
   *
   * @param jobId job id whose permits should be released; never {@code null}
   * @throws RatchetTransientStoreException if the backing store cannot complete the release
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  void releaseAllPermits(UUID jobId);

  /**
   * Reads the retry delay for a resource.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @param resource configured resource name to query
   * @return the configured delay, or the store default delay when {@code resource} is unknown
   */
  int getPermitRetryDelay(String resource);

  /**
   * Reads one stored limit by its normalized, case-sensitive name. Returns empty when no limit
   * matches. The scheduler supplies the resource name in normal form and this lookup applies no
   * validation. Transaction attribute: {@code REQUIRED}, the store's class-level boundary.
   */
  Optional<ResourceLimit> findResourceLimit(String name);

  /**
   * Reads every stored limit, in no particular order. Does not apply validation rules. Transaction
   * attribute: {@code REQUIRED}, the store's class-level boundary.
   */
  List<ResourceLimit> listResourceLimits();

  /**
   * Creates or updates a resource limit. Transaction attribute: {@code REQUIRED}.
   *
   * <p>The engine validates and normalizes the arguments first, so the store may trust them. Does
   * not wake waiters. The engine calls {@link #wakeWaiters} after commit in a separate transaction,
   * keeping the resource lock first.
   *
   * @param name resource name (primary key); never {@code null} or blank
   * @param maxConcurrent maximum concurrent permits allowed for the resource; must be positive
   * @param retryDelayMs delay in milliseconds before a caller may retry after a permit miss; must
   *     be non-negative
   * @param description free-form description for operator dashboards, or {@code null} to omit
   */
  void configureResource(String name, int maxConcurrent, int retryDelayMs, String description);

  /**
   * Removes permits by the node id they carry. Transaction attribute: {@code REQUIRED}.
   *
   * <p>Does not wake waiters. The engine calls {@link #wakeWaiters} after commit in a separate
   * transaction, keeping the resource lock first.
   *
   * <p>A permit whose job is still RUNNING and picked by the node the permit carries is kept. A
   * later call removes it once the job is no longer RUNNING under that node.
   *
   * @param staleNodeIds node ids whose permits should be released; never {@code null}, may be empty
   *     (no-op when empty)
   * @return number of permit rows released
   */
  int cleanupOrphanedPermits(List<String> staleNodeIds);

  /**
   * Removes permits whose node has no node row and whose acquisition is strictly before the cutoff.
   * Transaction attribute: {@code REQUIRED}.
   *
   * <p>The runtime maintains a node row for every live node, including custom identity providers.
   * The cutoff keeps recent permits whose node may heartbeat and re-create its row (heartbeat is an
   * upsert). A permit from a node that died becomes eligible for cleanup once it ages past the
   * cutoff. Does not wake waiters; the engine calls {@link #wakeWaiters} after commit.
   *
   * <p>A permit whose job is still RUNNING and picked by the node the permit carries is kept. A
   * later call removes it once the job is no longer RUNNING under that node.
   *
   * @param acquiredBefore exclusive acquisition cutoff
   * @return number of permit rows released
   */
  int cleanupPermitsOfMissingNodes(Instant acquiredBefore);
}
