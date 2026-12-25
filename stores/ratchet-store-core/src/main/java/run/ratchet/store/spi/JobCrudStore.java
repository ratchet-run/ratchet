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

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.Incubating;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.util.StoredDataFailure;

/** Core CRUD and primary-key lookup operations for jobs. */
@Incubating
public interface JobCrudStore {

  int DEFAULT_PAGE_LIMIT = 100;

  /**
   * Inserts a new job row and returns the persisted entity view, including the creation timestamp
   * at the precision the store retains. Stores may assign their own creation time even when the
   * input entity supplies one.
   *
   * <p>The job's id must differ from the id of every other job and every recurring master, because
   * both use it to own their tags. The store does not check this.
   *
   * <p>Create recurring masters through {@link RecurringJobStore#createRecurring}. A recurring
   * master passed to this method is rejected before writing job data or reserving either key.
   *
   * <p>The business-key reservation is written before the idempotency key and job rows. If the key
   * is already held, throws {@link BusinessKeyReservationConflictException} without writing
   * anything for the job and leaves the caller's transaction usable. A store must never throw that
   * exception after writing anything for the job.
   *
   * <p>If the idempotency key is already in the permanent ledger, throw {@link
   * DuplicateIdempotencyKeyException} without writing anything for the job. Release any
   * business-key reservation made in this call and leave the caller's transaction usable.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * @throws IllegalArgumentException if the job has type {@code RECURRING}
   */
  JobEntity create(JobEntity job);

  /**
   * Updates an existing job row and returns the persisted entity view.
   *
   * <p>A save persists the scheduling and status fields ({@code scheduledTime}, {@code status},
   * {@code attempts}, {@code pickedBy}, {@code pickedAt}, {@code pausedFromStatus}, {@code
   * lastError}), {@code params}, the callback payloads, {@code dependsOn}, {@code supersededBy} and
   * {@code resourceName}, including when several of them change in one call. The store manages the
   * versions and the update time.
   *
   * <p>The entity must come from the store, rather than be built by hand. Save checks it against
   * the stored job and rejects a stale entity with {@link RatchetOptimisticLockException}, writing
   * nothing, for live and terminal jobs alike. A successful save advances the entity's versions in
   * memory so the same instance can be saved again.
   *
   * <p>The check compares the job version, the value {@link JobEntity#getVersion()} returns, with
   * the stored one. It rejects a mismatch even when every field the save writes matches the stored
   * job. On a live job, a save that changes a scheduling or status field and leaves the job live
   * increments that version. So does every other store write that changes a field a save writes
   * back, in the same statement: claims, status updates and swaps, pause and resume, retry attempts
   * and retries, permit parks and wake-ups, signal deliveries, batch pause and resume, and the
   * orphan, startup and shutdown resets. A store whose save writes the whole job also increments it
   * for tag inserts and deletes. A write that changes nothing a save writes back, such as a job
   * state write, leaves the version alone.
   *
   * <p>A write that ends a live job or makes a terminal job live again, such as a terminal
   * transition or {@link JobRetryStore#resetFailedToPending}, must also make an entity read before
   * it stale. Such a write may do this through the stored terminal status, or through a second
   * version, such as {@link JobEntity#getRowVersion()}, instead of the job version. A store that
   * keeps a second version increments it on every save and on these writes, and save checks both
   * versions. An entity read before any of these writes is therefore stale: read the job again,
   * apply the change to the new entity and save that.
   *
   * <p>Job shape is fixed at creation: {@code jobType}, {@code priority}, {@code businessKey},
   * {@code timeoutSec}, {@code maxRetries}, {@code backoffPolicy}, {@code backoffParamMs}, {@code
   * cronExpr}, {@code zoneId}, {@code payload}, {@code idempotencyKey}, {@code callerPrincipal},
   * {@code traceContext}, {@code recurringMasterId}, {@code executionTarget}, {@code
   * encryptedPayload} and {@code encryptionKeyId}. Callers must not change these fields through
   * {@code save()}.
   *
   * <p>Transaction attribute: {@code REQUIRED}.
   *
   * <p>A CANCELED transition records the live claim only when the stored status was RUNNING. Other
   * cancels record no claim. Moving out of CANCELED clears that value. Whole-row saves preserve an
   * existing cancel attribution. CANCELED completion plans and dependencies follow the same rule.
   */
  JobEntity save(JobEntity job);

  /**
   * Finds a job by primary key. Transaction attribute: {@code SUPPORTS}.
   *
   * <p>When a decode failure needs further checks ({@link StoredDataFailure#needsOtherFields}), the
   * store decrypts the payload, both callbacks and each parameter value independently. It throws
   * the worst failure ({@link StoredDataFailure#worse}) so the value read first cannot hide a
   * removed key or an outage.
   */
  Optional<JobEntity> findById(UUID id);

  /**
   * Loads the latest job row by primary key. Despite the method name, no row-level lock is acquired
   * — backends rely on optimistic version checks at the actual mutation site ({@code
   * findOneAndUpdate} on Mongo, {@code WHERE version = ?} on SQL). Callers MUST use a
   * version-checked update path; this method is read-only.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  Optional<JobEntity> findByIdLatest(UUID id);

  /**
   * Reads a live or finished job without its payload. It works even when {@link #findById} cannot
   * decode the stored data. Status, version and claim sequence come from one read. Uses the same
   * transaction attribute ({@code SUPPORTS}) and isolation as {@code findById} and takes no row
   * lock.
   *
   * <p>Fills every field that {@code findById} fills except payload, params, onSuccessPayload,
   * onFailurePayload, jobResult, signalPayload, traceContext, tags and backoffPolicy. Stores must
   * neither read nor decode these columns.
   *
   * <p>A store whose rows have no fixed types treats an optional field of the wrong type as
   * missing, and an unclear encryption flag as true. It still fails for a wrong job type, status,
   * caller principal, version or scheduled time. Version and scheduled time guide compare-and-swap
   * writes.
   *
   * <p>Returns an immutable {@link JobMetadata} that is never a {@link JobEntity}.
   */
  Optional<JobMetadata> findMetadataById(UUID id);

  /**
   * Reads each existing id once, omitting missing ids and duplicates. An empty list returns an
   * empty list without a query. Like {@link #findMetadataById}, this never reads or decodes stored
   * data.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  List<JobMetadata> findMetadataByIds(List<UUID> ids);

  /**
   * Reads the same page as {@link #findDependants}, ordered by creation time then id. Like {@link
   * #findMetadataById}, this never reads or decodes stored data.
   */
  List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset);

  /**
   * Reads a job with tags and ranks decode failures as {@link #findById} does. The store catches
   * the ranked failure so the caller's transaction is not marked for rollback. When {@link
   * StoredDataFailure#classify} returns UNREADABLE or NEWER_ENVELOPE, {@link StoredJob.Undecodable}
   * carries the same metadata as {@link #findMetadataById}, the tags and the failure. All other
   * failures propagate, including store and key service outages and unknown job types or statuses.
   * The store drops trace context entries with null values.
   */
  Optional<StoredJob> findStoredJob(UUID id);

  /**
   * Deletes a job row by primary key. Transaction attribute: {@code REQUIRED}.
   *
   * <p>A job whose business key is held after a running cancel (see {@link
   * JobTerminalStore#cancelRunningJob}) cannot be deleted. The call then throws and writes nothing,
   * so the hold ends only through {@link JobTerminalStore#releaseBusinessKeyHold}, {@link
   * JobBulkStore#releaseBusinessKeyHolds} or {@link JobBulkStore#deleteExpiredBusinessKeyHolds}.
   * Check the hold in this transaction after locking the job's queue row and then its job row, the
   * order {@code cancelRunningJob} uses, so a delete and a cancel of the same job cannot both win.
   *
   * @param id the job to delete
   * @throws IllegalStateException if the job's business key is held
   */
  void delete(UUID id);

  /**
   * Returns the current persisted status for a job.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   *
   * @apiNote This method intentionally returns a bare reference rather than {@link Optional} so the
   *     hot status-check path avoids one allocation per call. Callers must null-check the result;
   *     the {@link Nullable} annotation reflects this contract for static analysers.
   * @param id job id to inspect
   * @return current status, or {@code null} when no job exists for {@code id}
   * @throws IllegalStateException if a job row exists but carries neither a live nor a terminal
   *     status. This is a store invariant violation; every store fails loud here rather than
   *     returning {@code null} (which a caller could not distinguish from "no such job").
   */
  @Nullable JobStatus getJobStatus(UUID id);

  /**
   * Returns true only when a cancel ended this claim while the job was RUNNING.
   *
   * <p>Returns false for another status, a missing job, a cancel of a non-RUNNING job, another
   * claim's cancel, a null recorded claim, or {@code claimSeq <= 0}.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  boolean wasCanceledUnderClaim(UUID id, long claimSeq);

  /**
   * Batch-loads jobs by primary key for hot-path recovery and draining flows. Each existing ID
   * appears once in the result. Missing IDs are omitted.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  List<JobEntity> findByIds(List<UUID> ids);

  /** Largest number of distinct IDs one {@link #findStatusesByIds} call accepts. */
  int STATUS_READ_LIMIT = 500;

  /**
   * Reads only the status of each job that exists, for a cheap periodic check. Live jobs report
   * their live status and ended jobs their terminal status. Ids with no job row are absent from the
   * result; callers treat absence as unknown, never as cancelled. An empty collection returns an
   * empty map without touching the store.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   *
   * @param ids at most {@link #STATUS_READ_LIMIT} distinct job IDs. Repeated IDs count once.
   * @return status by job id for the jobs that exist
   * @throws IllegalArgumentException if more than {@link #STATUS_READ_LIMIT} distinct IDs are
   *     passed
   */
  Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids);

  /**
   * Reads the business-key reservation for a QUEUE or RECURRING owner, following {@link
   * BusinessKeyHolder}'s type and status rules. Returns empty when no reservation exists or its
   * owner row is not visible or not live. An owner write in progress must return empty rather than
   * throw. The caller passes an already normalised key. This core method works without optional
   * capabilities.
   *
   * <p>Joins the caller's transaction when the store's writes do. Bundled SQL stores use their
   * class-level REQUIRED boundary. The MongoDB store, whose writes commit in their own session,
   * reads outside the caller's transaction.
   */
  Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey);

  /** Finds a job by idempotency key. Transaction attribute: {@code SUPPORTS}. */
  Optional<JobEntity> findByIdempotencyKey(String idempotencyKey);

  /**
   * Returns the original job ID for a permanently consumed key, including after history deletion.
   */
  Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey);

  /**
   * Returns a page of direct dependant jobs whose {@code dependsOn} points at the supplied parent,
   * ordered by creation time then id.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  List<JobEntity> findDependants(UUID parentJobId, int limit, int offset);

  /**
   * Counts pending jobs. Consulted by the engine's dynamic-heartbeat backpressure loop, so it stays
   * on the core contract rather than the optional analytics capability.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  long countPendingJobs();

  /**
   * Counts currently registered scheduler nodes. Consulted by the engine's dynamic-heartbeat loop,
   * so it stays on the core contract rather than the optional analytics capability.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  long countActiveNodes();
}
