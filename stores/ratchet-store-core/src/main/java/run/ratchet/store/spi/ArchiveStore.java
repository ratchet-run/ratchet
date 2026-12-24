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
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.ArchivedJobEntity;

/** Archive operations for finished jobs. */
@Incubating
public interface ArchiveStore {

  /**
   * Atomically moves a batch of terminal jobs from active storage to archive storage.
   *
   * <p>Transaction attribute: {@code REQUIRED}. Implementations must re-read the supplied job IDs
   * inside the store transaction, copy every current row to archive storage, including property and
   * state data for whichever of {@link JobPropertyStore} and {@link JobStateStore} the store
   * advertises, then delete the active rows and any active-store business-key reservations and
   * extension data in that same transaction. Every active-row delete must be guarded by terminal
   * status. If any job is missing, no longer terminal, or cannot be deleted, the whole move must
   * roll back: no archive row, active-row delete, or related-data cleanup may remain for any member
   * of the batch.
   *
   * <p>The move must not read the payload, the callbacks or the params. They can hold a value that
   * this node cannot decrypt, and the archive does not keep them.
   *
   * <p>A job whose business key is still held after a running cancel cannot be moved. Check the
   * holds after locking the job rows. If any member is held, throw {@link
   * RatchetTransientStoreException} and change nothing, as for a stale member.
   *
   * <p>A non-empty call is all-or-nothing: it either returns {@code jobIds.size()} or throws. After
   * a failed call, callers may safely retry with a freshly loaded batch.
   *
   * @param jobIds distinct terminal job ids to move; never {@code null}, may be empty (no-op when
   *     empty)
   * @param reason free-form audit reason recorded on each archive row; never {@code null}
   * @param archivedBy identifier of the actor or component that triggered the archive; never {@code
   *     null}
   * @return the number of jobs moved, equal to {@code jobIds.size()}
   */
  int archiveAndDeleteJobsBatch(List<UUID> jobIds, String reason, String archivedBy);

  /**
   * Finds active terminal jobs old enough to archive, oldest first. Transaction attribute: {@code
   * SUPPORTS}.
   *
   * <p>Must not read the payload, the callbacks or the params, for the same reason as {@link
   * #archiveAndDeleteJobsBatch}.
   *
   * <p>Leaves out jobs whose business key is still held after a running cancel. Apply this filter
   * before {@code limit}, so held jobs do not crowd out archivable ones.
   *
   * <p>Before applying the limit, skip jobs whose type or terminal status this node does not know.
   * On MongoDB, also skip jobs with an unknown {@code paused_from_status}.
   *
   * @param olderThan jobs whose last-update timestamp is strictly before this instant are
   *     candidates; never {@code null}
   * @param limit maximum number of candidates to return; must be positive
   * @return candidate job ids, never {@code null}
   */
  List<UUID> findJobIdsForArchiving(Instant olderThan, int limit);

  /**
   * Counts active terminal jobs old enough to archive. Transaction attribute: {@code SUPPORTS}.
   * Applies the same filters as {@link #findJobIdsForArchiving}.
   *
   * @param olderThan jobs whose last-update timestamp is strictly before this instant are counted;
   *     never {@code null}
   * @return number of candidate rows
   */
  long countJobsForArchiving(Instant olderThan);

  /**
   * Finds the newest archive row for an original job id, ordered by archive timestamp. A second row
   * exists only if a job was created again under the same id.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   *
   * @param originalJobId the original job id; never {@code null}
   * @return the newest archive row, or empty when none remains
   */
  Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId);

  /**
   * Finds archived jobs matching optional filters.
   *
   * <p>{@code null} filter arguments are ignored: {@code targetClass} omits the target-class
   * predicate, {@code businessKey} omits the business-key predicate, {@code from} omits the lower
   * archived-at bound, and {@code to} omits the upper archived-at bound. Results are returned
   * newest first by archive timestamp and capped at {@code limit}.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   */
  List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit);

  /**
   * Purges archived rows older than the cutoff. Transaction attribute: {@code REQUIRED}.
   *
   * @param olderThan archived rows whose archive timestamp is strictly before this instant are
   *     deleted; never {@code null}
   * @return number of archive rows deleted
   */
  int purgeArchivedJobs(Instant olderThan);
}
