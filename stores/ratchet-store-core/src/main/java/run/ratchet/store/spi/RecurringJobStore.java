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
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import run.ratchet.api.Incubating;
import run.ratchet.api.JobFilter;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.util.RecurringScan;

/**
 * Dedicated SPI for recurring-master persistence. Recurring masters live in their own table /
 * collection ({@code scheduler_recurring_job}) and have no executable-queue lifecycle. Every method
 * on this sub-interface has a concrete consumer in the RI executor, scheduler, registration path,
 * admin path, or query layer.
 *
 * <p>Cancellation never updates the live master in-place; it deletes the live row and inserts a
 * denormalized snapshot into {@code scheduler_recurring_job_archive} atomically.
 *
 * <p>Compose into {@link JobStore}.
 */
@Incubating
public interface RecurringJobStore {

  /**
   * Tag the RI puts on recurring masters registered from {@code @Recurring} annotations. A node
   * claims a master with this tag only when it names the business key. Orphan annotation cleanup
   * only considers masters carrying this tag.
   */
  String ANNOTATION_TAG = "recurring-annotation";

  /**
   * Reason a recurring definition was moved to the archive.
   *
   * <ul>
   *   <li>{@link #CANCELED}: explicit user / admin cancel, or annotation orphan cleanup at node
   *       startup.
   *   <li>{@link #EXHAUSTED}: cron expression yielded no next fire after the catch-up loop.
   * </ul>
   */
  enum ArchiveReason {
    CANCELED,
    EXHAUSTED
  }

  /**
   * Claims up to {@code limit} due masters that {@code accept} approves. Due masters are unpaused
   * with {@code next_fire <= now}. Claim order is priority descending, next fire ascending, then id
   * ascending.
   *
   * <p>A master with {@link #ANNOTATION_TAG} is due for this node only when {@code annotationKeys}
   * contains its business key. Apply this before any limit. Such a master stays due for as long as
   * no node declares it, so it must not take the place of another one. {@code annotationKeys} can
   * have more entries than one statement takes parameters.
   *
   * <p>The store decodes one master at a time. A failure beyond one row is an outage of the store
   * or key service. It fails the whole claim and must leave no lease behind. The store lists every
   * other decode failure in {@code unreadable} and goes on. It leaves unreadable and rejected
   * masters unchanged and unclaimed. Neither counts toward the limit. The result omits rejected
   * masters.
   *
   * <p>{@link RecurringScan#examine} uses the same rule as {@link #searchStoredRecurring}. Unless a
   * removed key or damaged ciphertext already decides the read, {@link
   * StoredRecurringJob#unreadableCause} checks the other protected values. The worst failure
   * decides, regardless of read order. A master without a payload is unreadable in both reads. The
   * claim also sets aside a master whose child this node cannot encrypt.
   *
   * <p>The store may bound its work and stop early. It then returns a non-null {@code resumeAfter}.
   * SQL stores hold locks equivalent to {@code FOR UPDATE SKIP LOCKED} in the caller's transaction.
   * MongoDB uses leases with ownership tokens. The transaction attribute is {@code REQUIRED}.
   *
   * @param limit maximum number of masters to claim; must be positive
   * @param nodeId stable identity of the claiming node; never {@code null} or blank
   * @param tagFilter node-tag affinity filter applied during claim; never {@code null} (use {@link
   *     NodeTagFilter#NONE} to disable)
   * @param annotationKeys business keys of the annotation masters this node may claim, empty for
   *     none; never {@code null}
   * @param resumeAfter examine only masters after this position, or start at the front if null
   * @param accept runs at most once per master inside the claim transaction. It must not change
   *     stored data or call the store. An exception fails the claim.
   */
  RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept);

  /**
   * Returns whether {@link #commitRecurringExecutions} follows the policy. The engine refuses to
   * register a schedule whose policy the store does not support.
   */
  default boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
    return policy == RecurringOverlapPolicy.ALLOW;
  }

  /**
   * Atomically inserts every admitted child and advances or archives its master. Any stale claim or
   * child insertion failure must roll back the entire batch, including tag writes. Every child must
   * receive the union of its supplied tags and its own master's persisted tags before the master
   * advances or is archived. SQL callers must retain the claim transaction. Custom stores must
   * implement this composite; separate enqueue/advance calls are not a fallback.
   *
   * <p>As with {@link JobCrudStore#create}, each child's id must differ from the id of every other
   * job and every recurring master.
   *
   * <p>If {@link RecurringExecutionPlan#skipsWhileRunActive()} is true for a plan, look for a run
   * of the same schedule that is not terminal. Do that in the same transaction, after the ownership
   * check, with a read that sees every run committed before the claim. If there is one, insert no
   * child, but still advance or archive the master.
   *
   * @return the ids of the schedules whose child was not inserted because an earlier run is active;
   *     empty if there are none
   */
  Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans);

  /** Releases only this claim; lease stores must compare the opaque token before clearing it. */
  default void releaseClaim(RecurringClaim claim) {
    releaseClaim(claim.definition().id());
  }

  /**
   * Advances the master's {@code next_fire} atomically within the claim transaction. Called once
   * per fire after the child job is enqueued. Implementations that hold a claim lease alongside
   * {@code next_fire} must clear the lease in the same write so the row becomes claimable again.
   * Transaction attribute: {@code REQUIRED}.
   *
   * @deprecated use {@link #commitRecurringExecutions}; UUID-only writes cannot prove lease
   *     ownership.
   * @param id recurring master id to advance; never {@code null}
   * @param nextFire next fire instant to persist; never {@code null}
   */
  @Deprecated
  void advanceNextFire(UUID id, Instant nextFire);

  /**
   * Drops the claim held by {@link #claimRecurringExecutions} without changing {@code next_fire}.
   * Called when the poll fails after the claim, so that the master is claimable again on the next
   * cycle without being scheduled at a new time.
   *
   * <p>SQL stores use transaction-scoped row locks via {@code FOR UPDATE SKIP LOCKED}; the lock
   * drops at transaction commit, so the default implementation is a no-op. Stores that durably mark
   * a claim (MongoDB sets {@code claim_token} + {@code claim_expires_at}) must override.
   * Transaction attribute: {@code REQUIRED}.
   *
   * @deprecated use {@link #releaseClaim(RecurringClaim)} to preserve lease ownership.
   */
  @Deprecated
  default void releaseClaim(UUID id) {
    // No-op for stores whose claim is transaction-scoped.
  }

  /**
   * Returns the earliest pending {@code next_fire} across the unpaused recurring masters that this
   * node may claim. Used by the scheduler's adaptive sleep. Transaction attribute: {@code
   * SUPPORTS}.
   *
   * @param annotationKeys the same set as for {@link #claimRecurringExecutions}. An overdue
   *     annotation master outside this set would otherwise keep the scheduler polling.
   */
  Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys);

  /**
   * Returns the business keys of all live masters with {@link #ANNOTATION_TAG}, also the paused
   * ones. Read no other field, so that a master that cannot be decoded is listed too. Transaction
   * attribute: {@code SUPPORTS}.
   */
  Set<String> findRecurringAnnotationKeys();

  /**
   * CAS pause: flips {@code is_paused=true, paused_at=now} only when the current row is active.
   * Returns {@code true} iff the row transitioned. Idempotent: a second concurrent call returns
   * {@code false}. Transaction attribute: {@code REQUIRED}.
   */
  boolean pauseRecurring(UUID id);

  /**
   * CAS resume: flips {@code is_paused=false, paused_at=null} only when the current row is paused.
   * Returns {@code true} iff the row transitioned. Idempotent. Transaction attribute: {@code
   * REQUIRED}.
   */
  boolean resumeRecurring(UUID id);

  /**
   * Hard-deletes the live row and inserts the denormalized snapshot into {@code
   * scheduler_recurring_job_archive} in a single transaction. Also deletes the associated bkres row
   * when present. Returns {@code true} iff the live row was deleted. Idempotent: returns {@code
   * false} when the id is unknown. Transaction attribute: {@code REQUIRED}.
   *
   * @param id recurring master id to cancel; never {@code null}
   * @param reason archive reason recorded on the snapshot row; never {@code null}
   * @return {@code true} when the live row was deleted and snapshotted, {@code false} when no row
   *     matched {@code id}
   */
  boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason);

  /**
   * Resolves an archived recurring definition by its durable master id. Archived definitions remain
   * available after cancellation or natural exhaustion so fired child jobs can retain a stable
   * lineage reference. Transaction attribute: {@code SUPPORTS}.
   *
   * @param id recurring master id to resolve; never {@code null}
   * @return the archived recurring definition, or {@link Optional#empty()} when {@code id} has not
   *     been archived
   */
  Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id);

  /**
   * Optional node-startup cleanup, off by default. Cancels (with reason {@link
   * ArchiveReason#CANCELED}) every recurring master tagged with {@link #ANNOTATION_TAG} whose
   * {@code business_key} no longer appears in the supplied {@code knownBusinessKeys} set AND was
   * created before {@code nodeStartTime}. Used to retire {@code @Recurring} annotation jobs whose
   * backing method has been removed or renamed. Returns the number of masters canceled. Transaction
   * attribute: {@code REQUIRED}.
   *
   * <p>Programmatically created masters without this tag are never touched, even when they have a
   * business key. Registration replaces the tags of a stored master, so this tag follows the latest
   * registration. An implementation that selects candidates first must check the tag again once it
   * holds the master, because application code may have just taken the master over.
   *
   * @param knownBusinessKeys business keys of currently-registered {@code @Recurring} methods;
   *     masters whose business key is NOT in this set are candidates. Never {@code null}.
   * @param nodeStartTime upper bound on creation time; only masters created strictly before this
   *     instant are eligible for cleanup (protects masters registered after the current node
   *     started). Never {@code null}.
   * @return number of masters canceled
   */
  int cancelOrphanedRecurringAnnotationJobs(Set<String> knownBusinessKeys, Instant nodeStartTime);

  /**
   * Bulk cancel-by-tag. Cancels every recurring master joined to {@code tag} via {@code
   * scheduler_job_tag}; each row is archived with reason {@link ArchiveReason#CANCELED}. Returns
   * the number of masters canceled. Transaction attribute: {@code REQUIRED}.
   */
  int cancelRecurringJobsByTag(String tag);

  /**
   * Cancels recurring jobs requested through the scheduler's tag API. Stores upgrading from a
   * different tag comparison can compare legacy values with the same normalizer. The default
   * matches both the requested and normalized spellings. Transaction attribute: {@code REQUIRED}.
   *
   * @param tag the caller's tag
   * @param normalize the scheduler's tag normalization function
   * @return the number of masters canceled
   */
  default int cancelRecurringJobsByApplicationTag(String tag, UnaryOperator<String> normalize) {
    String normalized = normalize.apply(tag);
    int legacyCount = Objects.equals(tag, normalized) ? 0 : cancelRecurringJobsByTag(tag);
    return legacyCount + cancelRecurringJobsByTag(normalized);
  }

  /**
   * Cancels the single recurring master matching {@code businessKey}, if any. Returns {@code true}
   * when a row was canceled. Transaction attribute: {@code REQUIRED}.
   */
  boolean cancelRecurringJobByBusinessKey(String businessKey);

  /**
   * Bulk cancel by business key set. Returns the number of masters canceled. Transaction attribute:
   * {@code REQUIRED}.
   */
  int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys);

  /**
   * Inserts a new recurring definition row with its tags and returns its id. The definition and the
   * tags become visible together. Transaction attribute: {@code REQUIRED}.
   *
   * <p>The definition's id must differ from the id of every job and every other recurring master,
   * because both use it to own their tags. The store does not check this.
   *
   * @param definition the definition to store; never {@code null}
   * @param tags the tags of the master, empty for none; duplicates collapse; never {@code null}
   */
  UUID createRecurring(RecurringJobDefinition definition, List<String> tags);

  /**
   * Updates an existing recurring definition (cron, zone, template fields, etc.) and replaces its
   * tags in the same atomic write. The id of {@code definition} identifies the target row.
   * Transaction attribute: {@code REQUIRED}.
   *
   * <p>Keep the stored {@code next_fire} if the stored cron expression and time zone equal the new
   * ones. Otherwise write the {@code nextFire} of {@code definition}. Decide this from the current
   * row, atomically with the write: a run may have started since the caller read the master, and an
   * older fire time would start it again. Leave the paused state of the master unchanged. The
   * caller computes {@code nextFire} of {@code definition} from the new cron expression and time
   * zone so it is valid whenever the store writes it.
   *
   * @param id recurring master id to update; never {@code null}
   * @param definition new field values to persist (id field must equal {@code id}); never {@code
   *     null}
   * @param tags the complete new tag set, empty to remove every tag; duplicates collapse; never
   *     {@code null}
   * @return {@code true} when the master exists, even if the new values equal the stored ones;
   *     {@code false} when no row matched {@code id}
   */
  boolean updateRecurring(UUID id, RecurringJobDefinition definition, List<String> tags);

  /**
   * Updates a recurring template after registration observes that its requested execution target
   * matches the existing definition. The update must retain the exact target persisted when the
   * mutation takes effect, including any replacement made since registration read it. Perform the
   * update atomically, for example by omitting the target from the write. This operation uses the
   * same transaction boundary and the same rule for {@code next_fire} as {@link
   * #updateRecurring(UUID, RecurringJobDefinition, List)}.
   *
   * <p>Use {@link #updateRecurring(UUID, RecurringJobDefinition, List)} to replace or clear the
   * target explicitly.
   *
   * @param id recurring master id to update
   * @param definition new field values, with an id equal to {@code id}
   * @param tags the complete new tag set, empty to remove every tag; duplicates collapse; never
   *     {@code null}
   * @return {@code true} when the master exists, even if the new values equal the stored ones;
   *     {@code false} when no row matched {@code id}
   */
  boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags);

  /**
   * Replaces only the tags if the master with the expected id still has the {@linkplain
   * RecurringJobDefinition#sameTemplate same template}. Check the template and write the tags
   * atomically. Never write {@code next_fire}. Transaction attribute: {@code REQUIRED}.
   *
   * @param expected definition read by the caller, never {@code null}
   * @param tags the complete new tag set, empty to remove every tag. Duplicates collapse.
   * @return the stored definition after the write or the unchanged definition if the template
   *     differs or the tags already match. Empty if the master is missing.
   */
  Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags);

  /** Reads a single recurring definition by id. Transaction attribute: {@code SUPPORTS}. */
  Optional<RecurringJobDefinition> getRecurring(UUID id);

  /** Registration-path lookup by business key. Transaction attribute: {@code SUPPORTS}. */
  Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey);

  /**
   * Lists every live recurring master (used by {@code JobQueryService.getRecurringMasters()} and by
   * recurring-flow integration tests). Transaction attribute: {@code SUPPORTS}.
   */
  List<RecurringJobDefinition> listAll();

  /** Searches live masters with all constraints applied before bounded pagination. */
  List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset);

  /**
   * Same page as {@link #searchRecurring}, with unreadable schedules returned as metadata. {@link
   * StoredRecurringJob#read} ranks decode failures with {@link StoredRecurringJob#unreadableCause}
   * just as {@link RecurringScan#examine} does. An outage fails the read. Every other decode
   * failure marks only that schedule as {@link StoredRecurringJob.Undecodable}.
   */
  List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset);

  /** Counts live masters matching the same constraints as search, excluding cursor position. */
  long countRecurring(JobFilter filter);
}
