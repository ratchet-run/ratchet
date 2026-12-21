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
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;

/**
 * Batch lifecycle, progress tracking, and metrics operations.
 *
 * <p>A batch saved with {@link BatchEntity#OPEN_TOTAL_ITEMS} is open. Children may finish before it
 * is sealed. The caller never adds that many children, so the counters cannot reach the total:
 * {@link #markBatchCompleteIfReady} returns false for an open batch and {@link
 * #findRecoverableBatchIds} skips it. Sealing does not complete the batch. If all children have
 * finished, sealing makes it ready, so the caller must check for completion after sealing. If
 * submission fails while the batch is open, the caller rolls back or cancels the parent without
 * sealing. If submission stops and leaves the batch open, recovery changes the size to {@link
 * BatchEntity#ABANDONED_TOTAL_ITEMS}, which prevents a late seal, and then cancels the parent.
 *
 * <p>Metrics rows are keyed by the batch parent job id. Increment methods are atomic and are no-ops
 * when the metrics row does not exist. Finalization is idempotent: the first call records {@code
 * completedAt}, derives total duration from {@code startedAt}, and derives overhead as {@code
 * totalDurationMs - childExecutionMs}; later calls must leave those finalized values unchanged.
 * Unknown batch ids are ignored by finalization.
 *
 * <p>Pausing or resuming children increments the job version ({@link JobEntity#getVersion()}) of
 * each child it changes, so a save of a child read before it fails its version check.
 */
@Incubating
public interface BatchStore {

  /**
   * Stores the parent job, batch row, callback jobs, their conditions and the children in one
   * transaction so a submission that stops early leaves nothing behind.
   *
   * <p>The default works for stores whose writes join the caller's transaction. That transaction
   * already keeps the writes together, and only {@code create} exempts a duplicate key from
   * rollback. Other stores must override this method.
   *
   * @return true if everything was stored, or false if nothing was written and the caller must make
   *     the same writes one after another
   * @throws DuplicateIdempotencyKeyException if the parent's key is already held. Nothing is
   *     written in that case.
   */
  default boolean createBatch(BatchCreation creation) {
    return false;
  }

  /** Pages succeeded batch children in ascending job-id order, exclusively after the cursor. */
  List<ChildResult> findSucceededChildResults(UUID batchId, @Nullable UUID afterJobId, int limit);

  /** Claims a fold unless another unexpired fold owns it or completion has committed. */
  boolean claimFold(UUID batchId, Instant now, Instant staleBefore);

  /**
   * Cancels PENDING, PAUSED and WAITING batch children, removing hot rows and reservations. SQL
   * joins the REQUIRED transaction: sorted child hot rows, then batch row last, without a parent
   * lock. Mongo uses a transaction per chunk. Never interrupts RUNNING children. Adds the cancelled
   * count to failed_items. A re-run after a partial cancel counts each child once.
   *
   * @throws RatchetTransientStoreException if a store's transaction snapshot predates the batch;
   *     retry in a new transaction
   */
  int cancelBatchChildren(UUID batchId);

  /**
   * Pauses PENDING children, preserving their source status. Returns zero unless the parent is
   * still PAUSED. REQUIRED; locks and rechecks the parent before sorted child hot rows, holding
   * that lock through the updates. Mongo fences the expected parent status in each chunk's
   * transaction. Never touches callbacks or the batch row.
   *
   * @throws RatchetTransientStoreException if a store's transaction snapshot predates the batch;
   *     retry in a new transaction
   */
  int pauseBatchChildren(UUID batchId);

  /**
   * Restores PAUSED children to their source status and clears it. Returns zero unless the parent
   * is still PENDING. REQUIRED; locks and rechecks the parent before sorted child hot rows, holding
   * that lock through the updates. Mongo fences the expected parent status in each chunk's
   * transaction. Never touches callbacks or batch rows.
   *
   * @throws RatchetTransientStoreException if a store's transaction snapshot predates the batch;
   *     retry in a new transaction
   */
  int resumeBatchChildren(UUID batchId);

  /**
   * Marks completion processed without changing failed_items. REQUIRED; lock the batch row last,
   * after parent and children. Mongo uses its own transaction. Never changes jobs or callbacks.
   */
  void closeBatch(UUID batchId);

  /**
   * Finds cancelled parents whose cascade needs repair. SUPPORTS; never locks or changes rows. SQL
   * cascades are transactional and need no repair.
   *
   * <p>Ids are in the store's own ascending order, which may differ between stores. A page may
   * contain fewer than {@code limit} ids. Only an empty page ends the scan.
   *
   * @param afterBatchId exclusive cursor, or null for the first page
   * @param limit maximum number of batch ids to return
   */
  default List<UUID> findCancelledOpenBatchIds(@Nullable UUID afterBatchId, int limit) {
    return List.of();
  }

  /** Persists a batch row. Transaction attribute: {@code REQUIRED}. */
  BatchEntity saveBatch(BatchEntity batch);

  /** Finds a batch by id. Transaction attribute: {@code SUPPORTS}. */
  Optional<BatchEntity> findBatchById(UUID batchId);

  /**
   * Atomically increments the completed-child counter and returns the post-update snapshot.
   * Transaction attribute: {@code REQUIRED}.
   */
  BatchProgress incrementCompletedAtomic(UUID batchId);

  /**
   * Atomically increments the failed-child counter and returns the post-update snapshot.
   * Transaction attribute: {@code REQUIRED}.
   */
  BatchProgress incrementFailedAtomic(UUID batchId);

  /**
   * Marks a batch as completion-processed when all children are terminal.
   *
   * @param batchId batch parent id
   * @return {@code true} when this call changed the batch to processed, {@code false} when the
   *     batch is missing, already processed, or not yet complete
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean markBatchCompleteIfReady(UUID batchId);

  /**
   * Finds batches that are complete but whose completion flow has not yet been processed.
   *
   * <p>Ids are in the store's own ascending order, which may differ between stores. A page may
   * contain fewer than {@code limit} ids. Only an empty page ends the scan.
   *
   * @param afterBatchId exclusive cursor, or null for the first page
   * @param limit maximum number of batch ids to return
   * @return at most {@code limit} recoverable batch ids
   *     <p>Transaction attribute: {@code SUPPORTS}.
   */
  List<UUID> findRecoverableBatchIds(@Nullable UUID afterBatchId, int limit);

  /**
   * Finds batches that were never sealed and whose parent has not ended, in ascending id order
   * after the cursor. Returns open and abandoned batches, also while a submission is still adding
   * children, so the caller must check that the submission has stopped. {@link
   * #findCancelledOpenBatchIds} finds those whose parent is canceled. SUPPORTS; never locks or
   * changes rows. SQL submissions are transactional and leave no such batch.
   *
   * @param afterBatchId last id of the previous page, or {@code null} for the first page
   */
  default List<UUID> findUnsealedBatchIds(@Nullable UUID afterBatchId, int limit) {
    return List.of();
  }

  /**
   * Marks an open batch as abandoned in one conditional write from {@link
   * BatchEntity#OPEN_TOTAL_ITEMS} to {@link BatchEntity#ABANDONED_TOTAL_ITEMS}. A batch is either
   * sealed or abandoned, never both. Does not mark completion processed, so a canceled parent stays
   * visible to {@link #findCancelledOpenBatchIds} until its cascade is done.
   *
   * @return {@code true} only for the call that changed the size
   */
  default boolean closeOpenBatch(UUID batchId) {
    return false;
  }

  /**
   * Seals an open batch exactly once by setting its final size in one conditional write.
   *
   * @param batchId batch parent id
   * @param totalItems exact child count below {@link BatchEntity#ABANDONED_TOTAL_ITEMS}
   * @return {@code true} when this call sealed the batch, {@code false} if it is missing, sealed or
   *     abandoned
   *     <p>Transaction attribute: {@code REQUIRED}.
   */
  boolean updateBatchTotalItems(UUID batchId, int totalItems);

  /**
   * Persists batch metrics. Transaction attribute: {@code REQUIRED}.
   *
   * @param metrics metrics row to persist; never {@code null}
   * @return persisted metrics (with generated identifiers populated); never {@code null}
   */
  BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics);

  /**
   * Finds metrics for one batch. Transaction attribute: {@code SUPPORTS}.
   *
   * @param batchId batch parent job id; never {@code null}
   * @return matching metrics row, or {@link Optional#empty()} when the batch has no metrics row
   */
  Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId);

  /**
   * Adds one successful child execution duration and increments the success count.
   *
   * <p>Unknown batch ids are ignored. Transaction attribute: {@code REQUIRED}.
   *
   * @param batchId batch parent job id whose metrics are being updated; never {@code null}
   * @param durationMs child execution duration in milliseconds; must be non-negative
   */
  void addChildExecutionTime(UUID batchId, long durationMs);

  /**
   * Finalizes metrics for a completed batch exactly once.
   *
   * <p>Unknown batch ids are ignored. Repeated calls after {@code completedAt} is set must not
   * recalculate completion time, duration, or overhead. Transaction attribute: {@code REQUIRED}.
   *
   * @param batchId batch parent job id to finalize; never {@code null}
   */
  void finalizeBatchMetrics(UUID batchId);

  /**
   * Updates the expected child count. Transaction attribute: {@code REQUIRED}.
   *
   * @param batchId batch parent job id; never {@code null}
   * @param childCount expected child count to persist; must be non-negative
   */
  void updateBatchMetricsChildCount(UUID batchId, int childCount);
}
