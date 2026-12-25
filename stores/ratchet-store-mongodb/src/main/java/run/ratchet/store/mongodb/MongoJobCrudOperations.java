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
package run.ratchet.store.mongodb;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.exists;
import static com.mongodb.client.model.Filters.gte;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.lte;
import static com.mongodb.client.model.Filters.ne;
import static com.mongodb.client.model.Filters.nin;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Sorts.ascending;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;
import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;
import static run.ratchet.store.mongodb.MongoFieldNames.ATTEMPTS;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCELED_CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCEL_ACCEPTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.COMPLETION_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.CRASH_COUNT;
import static run.ratchet.store.mongodb.MongoFieldNames.CREATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.DEPENDS_ON;
import static run.ratchet.store.mongodb.MongoFieldNames.ENDED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.ERROR_MESSAGE;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_DURATION_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_START_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.HEARTBEAT_TS;
import static run.ratchet.store.mongodb.MongoFieldNames.HELD_UNTIL;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.IDEMPOTENCY_KEY;
import static run.ratchet.store.mongodb.MongoFieldNames.IS_PAUSED;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_TYPE;
import static run.ratchet.store.mongodb.MongoFieldNames.OWNER_JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.OWNER_TABLE;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_BY;
import static run.ratchet.store.mongodb.MongoFieldNames.PRIORITY;
import static run.ratchet.store.mongodb.MongoFieldNames.QUEUE_WAIT_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.RECURRING_MASTER_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.RESOURCE_NAME;
import static run.ratchet.store.mongodb.MongoFieldNames.SCHEDULED_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.STARTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;
import static run.ratchet.store.mongodb.MongoFieldNames.TARGET_MISSING_SINCE;
import static run.ratchet.store.mongodb.MongoFieldNames.TERMINATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.TOTAL_ITEMS;
import static run.ratchet.store.mongodb.MongoFieldNames.UPDATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.VERSION;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;
import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jboss.logging.Logger;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.BusinessKeyReservations;
import run.ratchet.store.util.JobWriteSupport;
import run.ratchet.store.util.StatusClassifier;

/**
 * Core CRUD + read-side stats for the {@code scheduler_job} collection. The longest op class
 * because it covers both the synchronous hot-path ({@link #save}, {@link #findById}) and the
 * read-only analytics surface that the scheduler exposes for dashboards.
 */
final class MongoJobCrudOperations {

  static final int ORPHAN_EXECUTION_CLOSE_BATCH = 500;

  private static final Logger log = Logger.getLogger(MongoJobCrudOperations.class);
  private static final String STATUS_PENDING = JobStatus.PENDING.name();
  private static final String STATUS_RUNNING = JobStatus.RUNNING.name();
  private static final String STATUS_SUCCEEDED = JobStatus.SUCCEEDED.name();
  private static final String STATUS_FAILED = JobStatus.FAILED.name();
  private static final String TYPE_BATCH_CHILD = JobExecutionType.BATCH_CHILD.name();
  private static final String TYPE_RECURRING = JobExecutionType.RECURRING.name();

  private static final Bson METADATA_PROJECTION =
      Projections.exclude(
          "payload",
          "params",
          "on_success_payload",
          "on_failure_payload",
          "job_result",
          "signal_payload",
          "trace_context",
          "tags",
          "backoff_policy");

  private final MongoStoreContext ctx;
  private final MongoBusinessKeyReservations reservations;

  MongoJobCrudOperations(MongoStoreContext ctx) {
    this(ctx, new MongoBusinessKeyReservations(ctx));
  }

  MongoJobCrudOperations(MongoStoreContext ctx, MongoBusinessKeyReservations reservations) {
    this.ctx = ctx;
    this.reservations = reservations;
  }

  /**
   * Truncates the entity's Instant fields to millisecond precision before persisting. A BSON Date
   * stores milliseconds, so without this the in-memory entity keeps sub-millisecond nanos that the
   * document does not, and a later findById returns a different Instant than was written.
   */
  private static void truncateInstantsToMillis(JobEntity job) {
    job.setScheduledTime(DocumentMapper.truncateToMillis(job.getScheduledTime()));
    job.setPickedAt(DocumentMapper.truncateToMillis(job.getPickedAt()));
    job.setCreatedAt(DocumentMapper.truncateToMillis(job.getCreatedAt()));
    job.setUpdatedAt(DocumentMapper.truncateToMillis(job.getUpdatedAt()));
    job.setExecutionStartTime(DocumentMapper.truncateToMillis(job.getExecutionStartTime()));
    job.setExecutionEndTime(DocumentMapper.truncateToMillis(job.getExecutionEndTime()));
    job.setSignalTimeout(DocumentMapper.truncateToMillis(job.getSignalTimeout()));
    job.setSignalDeliveredAt(DocumentMapper.truncateToMillis(job.getSignalDeliveredAt()));
  }

  JobEntity create(JobEntity job) {
    return ctx.reportingTransientFailures(
        "create job",
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(() -> create(session, job), TRANSACTION_OPTIONS);
          }
        });
  }

  JobEntity create(ClientSession session, JobEntity job) {
    return create(session, job, false);
  }

  JobEntity create(ClientSession session, JobEntity job, boolean idempotencyKeyReserved) {
    if (job.getId() == null) job.setId(UuidV7Factory.create());
    Instant now = Instant.now();
    job.setCreatedAt(now);
    job.setUpdatedAt(now);
    if (job.getVersion() == null) job.setVersion(0);
    truncateInstantsToMillis(job);
    try {
      reservations.syncForJob(session, job);
      if (!idempotencyKeyReserved) {
        MongoIdempotencyKeys.reserve(ctx.database(), session, List.of(job));
      }
      ctx.jobs().insertOne(session, DocumentMapper.toDocument(job));
    } catch (RuntimeException e) {
      if (e instanceof BusinessKeyReservationConflictException) {
        throw e;
      }
      if (ctx.constraintDetector().isDuplicateIdempotencyKey(e)) {
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey(), e);
      }
      throw e;
    }
    return job;
  }

  JobEntity save(JobEntity job) {
    Instant now = Instant.now();
    if (job.getId() == null) {
      return create(job);
    }
    job.setUpdatedAt(now);

    // optimistic lock via version match — mismatch throws RatchetOptimisticLockException.
    // Version is bumped before replaceOne; rolled back on match failure so the caller's entity
    // reflects reality (prevents phantom version on reuse after catch).
    Integer expectedVersion = job.getVersion() != null ? job.getVersion() : 0;
    job.setVersion(expectedVersion + 1);
    truncateInstantsToMillis(job);
    Document doc = DocumentMapper.toDocument(job);
    try {
      try (ClientSession session = ctx.startSession()) {
        session.withTransaction(
            () -> {
              MongoIdempotencyKeys.reserve(ctx.database(), session, List.of(job));
              reservations.syncForJob(session, job);
              // Whole-document saves must preserve the store-owned crash budget.
              Document current =
                  ctx.jobs()
                      .find(session, eq(ID, job.getId()))
                      .projection(
                          new Document(CRASH_COUNT, 1)
                              .append(CLAIM_SEQ, 1)
                              .append(CLAIM_TOKEN, 1)
                              .append(TARGET_MISSING_SINCE, 1)
                              .append(STATUS, 1)
                              .append(CANCELED_CLAIM_SEQ, 1)
                              .append(COMPLETION_TOKEN, 1)
                              .append(SCHEDULED_TIME, 1)
                              .append(RESOURCE_NAME, 1))
                      .first();
              doc.put(CRASH_COUNT, current == null ? 0 : current.getInteger(CRASH_COUNT, 0));
              // Whole-document saves must preserve the store-owned claim sequence.
              doc.put(
                  CLAIM_SEQ,
                  current == null
                      ? 0L
                      : ((Number) current.getOrDefault(CLAIM_SEQ, 0L)).longValue());
              if (current != null && current.containsKey(CLAIM_TOKEN)) {
                doc.put(CLAIM_TOKEN, current.get(CLAIM_TOKEN));
              }
              // A retried transaction reuses this document, and clearing the time does not change
              // the version, so drop a time that an earlier try copied.
              if (current != null && current.containsKey(TARGET_MISSING_SINCE)) {
                doc.put(TARGET_MISSING_SINCE, current.get(TARGET_MISSING_SINCE));
              } else {
                doc.remove(TARGET_MISSING_SINCE);
              }
              if (job.getStatus() == JobStatus.CANCELED) {
                if (current != null && "RUNNING".equals(current.getString(STATUS))) {
                  doc.put(CANCELED_CLAIM_SEQ, current.get(CLAIM_SEQ));
                } else {
                  doc.put(
                      CANCELED_CLAIM_SEQ,
                      current != null && "CANCELED".equals(current.getString(STATUS))
                          ? current.get(CANCELED_CLAIM_SEQ)
                          : null);
                }
              } else {
                doc.remove(CANCELED_CLAIM_SEQ);
              }
              if (current != null && job.getStatus().name().equals(current.getString(STATUS))) {
                doc.put(COMPLETION_TOKEN, current.get(COMPLETION_TOKEN));
              } else {
                doc.remove(COMPLETION_TOKEN);
              }
              UpdateResult result =
                  ctx.jobs()
                      .replaceOne(
                          session,
                          and(eq(ID, job.getId()), eq(VERSION, expectedVersion)),
                          doc,
                          new ReplaceOptions().upsert(false));
              if (result.getMatchedCount() == 0) {
                throw new RatchetOptimisticLockException(
                    "Concurrent modification on job "
                        + job.getId()
                        + " (expectedVersion="
                        + expectedVersion
                        + ")");
              }
              if (job.getStatus() == JobStatus.CANCELED
                  && current != null
                  && STATUS_RUNNING.equals(current.getString(STATUS))) {
                MongoExecutionAuditOperations.acceptCancel(
                    ctx,
                    session,
                    job.getId(),
                    doc.get(CANCELED_CLAIM_SEQ),
                    DocumentMapper.toDate(now));
              }
              if (current != null
                  && (!Objects.equals(current.getDate(SCHEDULED_TIME), doc.getDate(SCHEDULED_TIME))
                      || !Objects.equals(
                          current.getString(RESOURCE_NAME), doc.getString(RESOURCE_NAME)))) {
                ctx.resourceWaiters().deleteOne(session, eq(ID, job.getId()));
              }
              return true;
            },
            TRANSACTION_OPTIONS);
      }
    } catch (RuntimeException e) {
      job.setVersion(expectedVersion);
      if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use for job " + job.getId(), e);
      }
      throw e;
    }
    return job;
  }

  Optional<UUID> findOriginalJobIdByIdempotencyKey(String key) {
    return MongoIdempotencyKeys.find(ctx.database(), key);
  }

  Optional<JobEntity> findById(UUID id) {
    Document doc = ctx.jobs().find(eq(ID, id)).first();
    return doc == null ? Optional.empty() : Optional.of(DocumentMapper.toJobEntity(doc));
  }

  Optional<StoredJob> findStoredJob(UUID id) {
    Document doc = ctx.jobs().withReadPreference(ReadPreference.primary()).find(eq(ID, id)).first();
    if (doc == null) return Optional.empty();
    return Optional.of(DocumentMapper.toStoredJob(doc));
  }

  List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    if (ids.isEmpty()) {
      return List.of();
    }
    List<JobMetadata> results = new ArrayList<>();
    for (Document doc :
        ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .find(in(ID, ids))
            .projection(METADATA_PROJECTION)) {
      results.add(DocumentMapper.toJobMetadata(doc));
    }
    return results;
  }

  List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset) {
    List<JobMetadata> results = new ArrayList<>();
    for (Document doc :
        ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .find(eq(DEPENDS_ON, parentJobId))
            .projection(METADATA_PROJECTION)
            .sort(ascending(CREATED_AT, ID))
            .skip(offset)
            .limit(limit)) {
      results.add(DocumentMapper.toJobMetadata(doc));
    }
    return results;
  }

  Optional<JobMetadata> findMetadataById(UUID id) {
    Document doc = ctx.jobs().find(eq(ID, id)).projection(METADATA_PROJECTION).first();
    return Optional.ofNullable(doc).map(DocumentMapper::toJobMetadata);
  }

  Optional<JobEntity> findByIdLatest(UUID id) {
    // MongoDB has no row-level locking; findOneAndUpdate is the atomic primitive.
    // Callers MUST mutate via a version-checked update path.
    return findById(id);
  }

  void delete(UUID id) {
    try (ClientSession session = ctx.startSession()) {
      session.withTransaction(
          () -> {
            if (!reservations.heldOwners(session, List.of(id)).isEmpty()) {
              throw new IllegalStateException(
                  "Job " + id + " cannot be deleted while its business key is held");
            }
            reservations.releaseByOwner(session, id, OWNER_TABLE_QUEUE);
            ctx.jobs().deleteOne(session, eq(ID, id));
            ctx.deleteCompletionReceipts(session, List.of(id));
            return true;
          },
          TRANSACTION_OPTIONS);
    }
  }

  Optional<ClaimState> currentClaim(UUID jobId) {
    try {
      // Read the primary even when the client prefers secondaries: a lagging secondary could
      // still show a superseded claim as current. Read only majority-committed data, so a newer
      // claim that a failover later rolls back cannot mark this attempt superseded for good.
      Document doc =
          ctx.jobs()
              .withReadPreference(ReadPreference.primary())
              .withReadConcern(ReadConcern.MAJORITY)
              .find(eq(ID, jobId))
              .projection(new Document(STATUS, 1).append(CLAIM_SEQ, 1).append(ATTEMPTS, 1))
              .first();
      if (doc == null) {
        return Optional.empty();
      }
      JobStatus status = JobStatus.valueOf(doc.getString(STATUS));
      if (status == JobStatus.SUCCEEDED
          || status == JobStatus.FAILED
          || status == JobStatus.CANCELED) {
        return Optional.empty();
      }
      return Optional.of(
          new ClaimState(
              status,
              ((Number) doc.getOrDefault(CLAIM_SEQ, 0L)).longValue(),
              ((Number) doc.getOrDefault(ATTEMPTS, 0)).intValue()));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("read current claim", e);
    }
  }

  boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    if (claimSeq <= 0) return false;
    return ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .withReadConcern(ReadConcern.MAJORITY)
            .find(and(eq(ID, id), eq(STATUS, "CANCELED"), eq(CANCELED_CLAIM_SEQ, claimSeq)))
            .projection(new Document(ID, 1))
            .first()
        != null;
  }

  JobStatus getJobStatus(UUID id) {
    return ctx.reportingTransientFailures("get job status", () -> readJobStatus(id));
  }

  private JobStatus readJobStatus(UUID id) {
    // Read the primary even when the client prefers secondaries: callers act on this status
    // (a cancelled batch parent stops its children), so a lagging secondary must not answer.
    Document doc =
        ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .withReadConcern(ReadConcern.MAJORITY)
            .find(eq(ID, id))
            .projection(new Document(STATUS, 1))
            .first();
    if (doc == null) {
      return null;
    }
    return JobStatus.valueOf(doc.getString(STATUS));
  }

  Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    List<UUID> uniqueIds = List.copyOf(new LinkedHashSet<>(ids));
    if (uniqueIds.size() > JobCrudStore.STATUS_READ_LIMIT) {
      throw new IllegalArgumentException("Too many job ids");
    }
    if (uniqueIds.isEmpty()) return Map.of();
    try {
      Map<UUID, JobStatus> result = new HashMap<>();
      for (Document doc :
          ctx.jobs()
              .withReadPreference(ReadPreference.primary())
              .withReadConcern(ReadConcern.MAJORITY)
              .find(in(ID, uniqueIds))
              .projection(new Document(ID, 1).append(STATUS, 1))) {
        String status = doc.getString(STATUS);
        if (status != null) result.put(doc.get(ID, UUID.class), JobStatus.valueOf(status));
      }
      return result;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job statuses by ids", e);
    }
  }

  List<JobEntity> findByIds(List<UUID> ids) {
    if (ids.isEmpty()) {
      return List.of();
    }
    List<JobEntity> results = new ArrayList<>();
    // Read the primary even when the client prefers secondaries: a batch cancel loads callback
    // branches here, and a lagging secondary could miss one written moments before.
    for (Document doc : ctx.jobs().withReadPreference(ReadPreference.primary()).find(in(ID, ids))) {
      results.add(DocumentMapper.toJobEntity(doc));
    }
    return results;
  }

  Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    Document reservation = ctx.businessKeyReservations().find(eq(ID, businessKey)).first();
    if (reservation == null) {
      return Optional.empty();
    }
    UUID id = reservation.get(OWNER_JOB_ID, UUID.class);
    String owner = reservation.getString(OWNER_TABLE);
    if (BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(owner)
        && reservation.containsKey(HELD_UNTIL)) {
      Document job = ctx.jobs().find(eq(ID, id)).projection(new Document(JOB_TYPE, 1)).first();
      return job == null
          ? Optional.empty()
          : Optional.of(
              new BusinessKeyHolder(
                  id,
                  JobExecutionType.valueOf(job.getString(JOB_TYPE)).toPublicType(),
                  JobStatus.CANCELED));
    }
    if (BusinessKeyReservations.OWNER_TABLE_RECURRING.equals(owner)) {
      Document master =
          ctx.recurringJobs().find(eq(ID, id)).projection(new Document(IS_PAUSED, 1)).first();
      if (master == null) {
        return Optional.empty();
      }
      return Optional.of(
          new BusinessKeyHolder(
              id,
              JobType.RECURRING,
              Boolean.TRUE.equals(master.getBoolean(IS_PAUSED))
                  ? JobStatus.PAUSED
                  : JobStatus.PENDING));
    }
    if (BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(owner)) {
      Document job =
          ctx.jobs()
              .find(and(eq(ID, id), in(STATUS, MongoStoreContext.ACTIVE_STATUSES)))
              .projection(new Document(STATUS, 1).append(JOB_TYPE, 1))
              .first();
      if (job == null) {
        return Optional.empty();
      }
      return Optional.of(
          new BusinessKeyHolder(
              id,
              JobExecutionType.valueOf(job.getString(JOB_TYPE)).toPublicType(),
              JobStatus.valueOf(job.getString(STATUS))));
    }
    return Optional.empty();
  }

  Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    Document doc = ctx.jobs().find(eq(IDEMPOTENCY_KEY, idempotencyKey)).first();
    return doc == null ? Optional.empty() : Optional.of(DocumentMapper.toJobEntity(doc));
  }

  List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    List<JobEntity> results = new ArrayList<>();
    // Read the primary even when the client prefers secondaries: chain scheduling and cancel act
    // on these dependants, so a lagging secondary must not hide one written moments before.
    for (Document doc :
        ctx.jobs()
            .withReadPreference(ReadPreference.primary())
            .find(eq(DEPENDS_ON, parentJobId))
            .sort(ascending(CREATED_AT, ID))
            .skip(offset)
            .limit(limit)) {
      results.add(DocumentMapper.toJobEntity(doc));
    }
    return results;
  }

  long countPendingJobs() {
    return ctx.jobs().countDocuments(eq(STATUS, STATUS_PENDING));
  }

  long countJobsByStatus(JobStatus status) {
    return ctx.jobs().countDocuments(eq(STATUS, status.name()));
  }

  Map<JobStatus, Long> countJobsByStatuses() {
    List<Document> pipeline =
        List.of(
            new Document(
                "$group", new Document(ID, "$" + STATUS).append("count", new Document("$sum", 1))));
    Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
    for (Document doc : ctx.jobs().aggregate(pipeline)) {
      Object rawStatus = doc.get(ID);
      if (rawStatus instanceof String status) {
        Number count = numberField(doc, "count");
        if (count != null) {
          counts.put(JobStatus.valueOf(status), count.longValue());
        }
      }
    }
    return counts;
  }

  long countActiveJobs(JobExecutionType jobType) {
    return ctx.jobs()
        .countDocuments(
            and(eq(JOB_TYPE, jobType.name()), in(STATUS, List.of(STATUS_PENDING, STATUS_RUNNING))));
  }

  long countActiveNodes() {
    return ctx.nodes().countDocuments();
  }

  /** Matches pending jobs that workers claim. The parent of an open batch is not one of them. */
  private static Bson pendingForWorker() {
    return and(eq(STATUS, STATUS_PENDING), in(JOB_TYPE, MongoStoreContext.EXECUTABLE_JOB_TYPES));
  }

  long countReadyJobs(Instant now) {
    return ctx.jobs()
        .countDocuments(and(pendingForWorker(), lte(SCHEDULED_TIME, DocumentMapper.toDate(now))));
  }

  long countStuckJobs(Instant stuckThreshold) {
    return ctx.jobs()
        .countDocuments(
            and(eq(STATUS, STATUS_RUNNING), lt(PICKED_AT, DocumentMapper.toDate(stuckThreshold))));
  }

  long countLongRunningJobs(Instant threshold) {
    return ctx.jobs()
        .countDocuments(
            and(
                eq(STATUS, STATUS_RUNNING),
                lt(EXECUTION_START_TIME, DocumentMapper.toDate(threshold))));
  }

  long countPendingBatchChildren() {
    return ctx.jobs()
        .countDocuments(and(eq(JOB_TYPE, TYPE_BATCH_CHILD), eq(STATUS, STATUS_PENDING)));
  }

  long countPendingJobsByPriority(JobPriority priority) {
    return ctx.jobs()
        .countDocuments(and(eq(STATUS, STATUS_PENDING), eq(PRIORITY, priority.persistedCode())));
  }

  Map<JobPriority, Long> countPendingJobsByPriorities() {
    List<Document> pipeline =
        List.of(
            new Document("$match", new Document(STATUS, STATUS_PENDING)),
            new Document(
                "$group",
                new Document(ID, "$" + PRIORITY).append("count", new Document("$sum", 1))));
    Map<JobPriority, Long> counts = new EnumMap<>(JobPriority.class);
    for (Document doc : ctx.jobs().aggregate(pipeline)) {
      Object rawPriority = doc.get(ID);
      if (rawPriority instanceof Number priority) {
        JobPriority.findByPersistedCode(priority.intValue())
            .ifPresent(
                mappedPriority -> {
                  Number count = numberField(doc, "count");
                  if (count != null) {
                    counts.put(mappedPriority, count.longValue());
                  }
                });
      }
    }
    return counts;
  }

  long countPendingJobsByType(JobExecutionType jobType) {
    return ctx.jobs().countDocuments(and(eq(STATUS, STATUS_PENDING), eq(JOB_TYPE, jobType.name())));
  }

  Map<JobExecutionType, Long> countPendingJobsByTypes() {
    List<Document> pipeline =
        List.of(
            new Document("$match", new Document(STATUS, STATUS_PENDING)),
            new Document(
                "$group",
                new Document(ID, "$" + JOB_TYPE).append("count", new Document("$sum", 1))));
    Map<JobExecutionType, Long> counts = new EnumMap<>(JobExecutionType.class);
    for (Document doc : ctx.jobs().aggregate(pipeline)) {
      Object rawType = doc.get(ID);
      if (rawType instanceof String type) {
        Number count = numberField(doc, "count");
        if (count != null) {
          counts.put(JobExecutionType.valueOf(type), count.longValue());
        }
      }
    }
    return counts;
  }

  long countJobsByStatusSince(JobStatus status, Instant since) {
    return ctx.jobs()
        .countDocuments(
            and(eq(STATUS, status.name()), gte(UPDATED_AT, DocumentMapper.toDate(since))));
  }

  long countJobsWithRetries() {
    return ctx.jobs().countDocuments(new Document(ATTEMPTS, new Document("$gt", 0)));
  }

  double getRetryRateStats(Instant since) {
    List<Document> pipeline =
        List.of(
            new Document(
                "$match",
                new Document(UPDATED_AT, new Document("$gte", DocumentMapper.toDate(since)))),
            new Document(
                "$group",
                new Document(ID, null)
                    .append("total", new Document("$sum", 1))
                    .append(
                        "retried",
                        new Document(
                            "$sum",
                            new Document(
                                "$cond",
                                List.of(new Document("$gt", List.of("$" + ATTEMPTS, 0)), 1, 0))))));
    Document result = ctx.jobs().aggregate(pipeline).first();
    return ratioFromAggregate(result, "retried", "total");
  }

  double getAverageProcessingTime(Instant since) {
    List<Document> pipeline =
        List.of(
            new Document(
                "$match",
                new Document(STATUS, STATUS_SUCCEEDED)
                    .append(UPDATED_AT, new Document("$gte", DocumentMapper.toDate(since)))),
            new Document(
                "$group",
                new Document(ID, null)
                    .append("avg", new Document("$avg", "$" + EXECUTION_DURATION_MS))));
    return aggregateDouble(ctx.jobs(), pipeline, "avg");
  }

  double getAverageBatchSize(Instant since) {
    List<Document> pipeline =
        List.of(
            new Document(
                "$match",
                new Document(TOTAL_ITEMS, new Document("$lt", BatchEntity.ABANDONED_TOTAL_ITEMS))),
            new Document(
                "$lookup",
                new Document("from", "scheduler_job")
                    .append("localField", ID)
                    .append("foreignField", ID)
                    .append("as", "job")),
            new Document("$unwind", "$job"),
            new Document(
                "$match",
                new Document("job.updated_at", new Document("$gte", DocumentMapper.toDate(since)))),
            new Document(
                "$group",
                new Document(ID, null).append("avg", new Document("$avg", "$" + TOTAL_ITEMS))));
    return aggregateDouble(ctx.batches(), pipeline, "avg");
  }

  Optional<Instant> getOldestPendingJobTime() {
    Document doc =
        ctx.jobs()
            .find(pendingForWorker())
            .sort(ascending(SCHEDULED_TIME))
            .projection(new Document(SCHEDULED_TIME, 1))
            .limit(1)
            .first();
    if (doc == null || doc.getDate(SCHEDULED_TIME) == null) {
      return Optional.empty();
    }
    return Optional.of(DocumentMapper.toInstant(doc.getDate(SCHEDULED_TIME)));
  }

  long getQueueWaitTimePercentile(double percentile, Instant since) {
    if (Double.isNaN(percentile) || percentile < 0.0 || percentile > 1.0) {
      throw new IllegalArgumentException("percentile must be in [0.0, 1.0], got: " + percentile);
    }
    // Exact discrete nearest-rank over SUCCEEDED jobs, matching PostgreSQL PERCENTILE_DISC and the
    // MySQL CUME_DIST path. We deliberately avoid $percentile: its only mode is "approximate"
    // (t-digest), which would diverge from the SQL stores on the same data.
    // The window keeps the sort small.
    Bson filter =
        and(
            ne(QUEUE_WAIT_MS, null),
            eq(STATUS, STATUS_SUCCEEDED),
            gte(TERMINATED_AT, DocumentMapper.toDate(since)));
    long total = ctx.jobs().countDocuments(filter);
    if (total == 0) {
      return 0;
    }
    // Smallest 1-based rank k with k/total >= percentile, clamped to [1, total]; skip = k - 1.
    long rank = (long) Math.ceil(percentile * total);
    long skipCount = Math.max(1, Math.min(rank, total)) - 1;
    Document doc =
        ctx.jobs()
            .find(filter)
            .sort(ascending(QUEUE_WAIT_MS))
            .skip((int) Math.min(skipCount, Integer.MAX_VALUE))
            .limit(1)
            .projection(new Document(QUEUE_WAIT_MS, 1))
            .first();
    return doc == null || doc.getLong(QUEUE_WAIT_MS) == null ? 0 : doc.getLong(QUEUE_WAIT_MS);
  }

  private static double aggregateDouble(
      MongoCollection<Document> collection, List<? extends Bson> pipeline, String field) {
    Number value = numberField(collection.aggregate(pipeline).first(), field);
    return value == null ? 0.0 : value.doubleValue();
  }

  private static double ratioFromAggregate(
      Document aggregateResult, String numeratorField, String denominatorField) {
    Number denominator = numberField(aggregateResult, denominatorField);
    if (denominator == null || denominator.doubleValue() == 0.0) {
      return 0.0;
    }
    Number numerator = numberField(aggregateResult, numeratorField);
    return numerator == null ? 0.0 : numerator.doubleValue() / denominator.doubleValue();
  }

  private static Number numberField(Document document, String field) {
    Object value = fieldValue(document, field);
    return value instanceof Number number ? number : null;
  }

  private static Object fieldValue(Document document, String field) {
    return document == null ? null : document.get(field);
  }

  boolean createBatch(
      BatchCreation creation, MongoBatchOperations batches, MongoAuxiliaryOperations auxiliary) {
    JobWriteSupport.requireOrdinaryJob(creation.parent());
    creation.callbacks().forEach(JobWriteSupport::requireOrdinaryJob);
    creation.children().forEach(JobWriteSupport::requireOrdinaryJob);
    List<Document> docs = prepareBulkDocuments(creation.children());
    return ctx.reportingTransientFailures(
        "create batch",
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(
                () -> {
                  create(session, creation.parent());
                  batches.saveBatch(session, creation.batch());
                  creation.callbacks().forEach(callback -> create(session, callback));
                  creation
                      .conditions()
                      .forEach(condition -> auxiliary.saveCondition(session, condition));
                  if (!docs.isEmpty()) {
                    insertPreparedDocuments(session, creation.children(), docs);
                  }
                  return true;
                },
                TRANSACTION_OPTIONS);
          }
        });
  }

  void bulkInsert(List<JobEntity> jobList) {
    jobList.forEach(JobWriteSupport::requireOrdinaryJob);
    if (jobList.isEmpty()) {
      return;
    }
    List<Document> docs = prepareBulkDocuments(jobList);
    try (ClientSession session = ctx.startSession()) {
      session.withTransaction(
          () -> {
            insertPreparedDocuments(session, jobList, docs);
            return true;
          },
          TRANSACTION_OPTIONS);
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use during bulk insert", e);
      }
      throw ctx.translateTransientStoreException("bulk insert jobs", e);
    }
  }

  /** Joins the caller's Mongo transaction for composite store mutations. */
  void insertRecurringChildren(
      ClientSession session, List<JobEntity> jobList, Map<UUID, List<String>> tagsByMaster) {
    if (jobList.isEmpty()) {
      return;
    }
    Objects.requireNonNull(session, "session");
    var docs = prepareBulkDocuments(jobList);
    for (var doc : docs) {
      var allTags = new LinkedHashSet<>(doc.getList(TAGS, String.class, List.of()));
      allTags.addAll(tagsByMaster.get(doc.get(RECURRING_MASTER_ID, UUID.class)));
      doc.put(TAGS, List.copyOf(allTags));
    }
    insertPreparedDocuments(session, jobList, docs);
  }

  private List<Document> prepareBulkDocuments(List<JobEntity> jobList) {
    Instant now = Instant.now();
    List<Document> docs = new ArrayList<>(jobList.size());
    for (JobEntity job : jobList) {
      if (job.getId() == null) {
        job.setId(UuidV7Factory.create());
      }
      if (job.getCreatedAt() == null) {
        job.setCreatedAt(now);
      }
      job.setUpdatedAt(now);
      if (job.getVersion() == null) {
        job.setVersion(0);
      }
      truncateInstantsToMillis(job);
      docs.add(DocumentMapper.toDocument(job));
    }
    return docs;
  }

  private void insertPreparedDocuments(
      ClientSession session, List<JobEntity> jobs, List<Document> docs) {
    MongoIdempotencyKeys.reserve(ctx.database(), session, jobs);
    for (JobEntity job : jobs) {
      reservations.syncForJob(session, job);
    }
    ctx.jobs().insertMany(session, docs);
  }

  int deleteJobsByIds(List<UUID> ids) {
    if (ids.isEmpty()) {
      return 0;
    }
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            List<UUID> held = reservations.heldOwners(session, ids);
            List<UUID> deletable = ids.stream().filter(id -> !held.contains(id)).toList();
            if (deletable.isEmpty()) return 0;
            reservations.releaseByOwners(session, deletable, OWNER_TABLE_QUEUE);
            DeleteResult result = ctx.jobs().deleteMany(session, in(ID, deletable));
            ctx.deleteCompletionReceipts(session, deletable);
            return (int) result.getDeletedCount();
          },
          TRANSACTION_OPTIONS);
    }
  }

  int deleteDlqOlderThan(Instant cutoff) {
    Bson filter =
        and(
            MongoPartitionOperations.unprotectedJobs(ctx),
            eq(STATUS, STATUS_FAILED),
            or(
                lt(TERMINATED_AT, DocumentMapper.toDate(cutoff)),
                and(exists(TERMINATED_AT, false), lt(UPDATED_AT, DocumentMapper.toDate(cutoff)))));
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            List<UUID> ids = new ArrayList<>();
            for (Document doc : ctx.jobs().find(session, filter).projection(new Document(ID, 1))) {
              UUID id = doc.get(ID, UUID.class);
              if (id != null) {
                ids.add(id);
              }
            }
            reservations.releaseByOwners(session, ids, OWNER_TABLE_QUEUE);
            DeleteResult result = ctx.jobs().deleteMany(session, filter);
            ctx.deleteCompletionReceipts(session, ids);
            return (int) result.getDeletedCount();
          },
          TRANSACTION_OPTIONS);
    }
  }

  int closeStaleExecutions(Instant cutoffInstant, int limit) {
    if (limit <= 0) {
      return 0;
    }
    Date cutoff = DocumentMapper.toDate(cutoffInstant);
    Date now = new Date();
    try {
      int canceled = MongoExecutionAuditOperations.closeAbandoned(ctx, cutoffInstant, now, limit);
      return canceled == limit
          ? canceled
          : canceled + closeUnmarkedStaleExecutions(cutoff, now, limit - canceled);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("close stale executions", e);
    }
  }

  private int closeUnmarkedStaleExecutions(Date cutoff, Date now, int limit) {
    var stale =
        and(eq(STATUS, STATUS_RUNNING), lt(STARTED_AT, cutoff), eq(CANCEL_ACCEPTED_AT, null));
    int closed = 0;
    try (var cursor =
        ctx.executions()
            .find(stale)
            .sort(ascending(STARTED_AT))
            .projection(new Document(ID, 1).append(JOB_ID, 1))
            .batchSize(ORPHAN_EXECUTION_CLOSE_BATCH)
            .iterator()) {
      while (closed < limit && cursor.hasNext()) {
        List<Document> batch = new ArrayList<>();
        List<UUID> jobIds = new ArrayList<>();
        while (batch.size() < ORPHAN_EXECUTION_CLOSE_BATCH && cursor.hasNext()) {
          Document row = cursor.next();
          batch.add(row);
          jobIds.add(row.get(JOB_ID, UUID.class));
        }
        Set<UUID> protectedIds = new HashSet<>();
        for (Document job :
            ctx.jobs()
                .find(
                    and(
                        in(ID, jobIds),
                        or(
                            eq(STATUS, STATUS_RUNNING),
                            gte(UPDATED_AT, cutoff),
                            gte(TERMINATED_AT, cutoff))))
                .projection(new Document(ID, 1))) {
          protectedIds.add(job.get(ID, UUID.class));
        }
        var candidates = batch.iterator();
        while (closed < limit && candidates.hasNext()) {
          List<UUID> closeIds = new ArrayList<>();
          while (closeIds.size() < limit - closed && candidates.hasNext()) {
            Document row = candidates.next();
            if (!protectedIds.contains(row.get(JOB_ID, UUID.class))) {
              closeIds.add(row.get(ID, UUID.class));
            }
          }
          if (!closeIds.isEmpty()) {
            closed +=
                (int)
                    ctx.executions()
                        .updateMany(
                            and(in(ID, closeIds), stale),
                            combine(
                                set(STATUS, STATUS_FAILED),
                                set(ENDED_AT, now),
                                set(ERROR_MESSAGE, STALE_EXECUTION_ERROR_MESSAGE)))
                        .getModifiedCount();
          }
        }
      }
      return closed;
    }
  }

  OrphanRecovery resetOrphanJobsBefore(Instant cutoffInstant, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    Date cutoff = DocumentMapper.toDate(cutoffInstant);
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            List<String> activeNodeIds = new ArrayList<>();
            for (Document doc : ctx.nodes().find(session, gte(HEARTBEAT_TS, cutoff))) {
              activeNodeIds.add(doc.getString(ID));
            }
            Bson orphan =
                and(
                    eq(STATUS, STATUS_RUNNING),
                    nin(PICKED_BY, activeNodeIds),
                    lt(PICKED_AT, cutoff));
            return recoverOrphans(session, orphan, maxCrashRedeliveries, limit, false);
          },
          TRANSACTION_OPTIONS);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("recover orphan jobs", e);
    }
  }

  OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () ->
              recoverOrphans(
                  session,
                  and(eq(STATUS, STATUS_RUNNING), eq(PICKED_BY, nodeId)),
                  maxCrashRedeliveries,
                  limit,
                  true),
          TRANSACTION_OPTIONS);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("recover orphan jobs for node", e);
    }
  }

  private OrphanRecovery recoverOrphans(
      ClientSession session,
      Bson orphan,
      int maxCrashRedeliveries,
      int limit,
      boolean releaseOwner) {
    List<Document> candidates = new ArrayList<>();
    for (Document doc :
        ctx.jobs()
            .find(session, orphan)
            .projection(
                new Document(ID, 1)
                    .append(CLAIM_SEQ, 1)
                    .append(CRASH_COUNT, 1)
                    .append(PICKED_BY, 1)
                    .append(PICKED_AT, 1))
            .limit(limit)) {
      candidates.add(doc);
    }
    if (candidates.isEmpty()) {
      return OrphanRecovery.none();
    }
    List<UUID> ids = new ArrayList<>();
    List<UUID> resettable = new ArrayList<>();
    List<UUID> exhaustedIds = new ArrayList<>();
    List<Document> exhaustedDocs = new ArrayList<>();
    for (Document doc : candidates) {
      UUID id = doc.get(ID, UUID.class);
      ids.add(id);
      // Missing crash counts mean zero, including with a zero maximum.
      if (maxCrashRedeliveries > 0 && doc.getInteger(CRASH_COUNT, 0) < maxCrashRedeliveries) {
        resettable.add(id);
      } else {
        exhaustedIds.add(id);
        exhaustedDocs.add(doc);
      }
    }
    Date now = DocumentMapper.toDate(Instant.now());
    ctx.executions()
        .updateMany(
            session,
            and(in(JOB_ID, ids), eq(STATUS, STATUS_RUNNING), eq(CANCEL_ACCEPTED_AT, null)),
            combine(
                set(STATUS, STATUS_FAILED),
                set(ENDED_AT, now),
                set(ERROR_MESSAGE, ORPHAN_RECOVERY_ERROR_MESSAGE)));
    int reset = 0;
    if (!resettable.isEmpty()) {
      reset =
          (int)
              ctx.jobs()
                  .updateMany(
                      session,
                      and(in(ID, resettable), orphan),
                      combine(
                          set(STATUS, STATUS_PENDING),
                          set(PICKED_BY, null),
                          set(PICKED_AT, null),
                          inc(CRASH_COUNT, 1),
                          set(UPDATED_AT, now),
                          inc(VERSION, 1)))
                  .getModifiedCount();
    }
    int released = 0;
    List<ExhaustedOrphan> exhausted = new ArrayList<>();
    if (!exhaustedIds.isEmpty()) {
      if (releaseOwner) {
        released =
            (int)
                ctx.jobs()
                    .updateMany(
                        session,
                        and(in(ID, exhaustedIds), orphan),
                        combine(set(PICKED_BY, null), inc(VERSION, 1)))
                    .getModifiedCount();
      } else {
        ctx.jobs()
            .updateMany(
                session,
                and(in(ID, exhaustedIds), orphan),
                // A 0.5.0 orphan has no claim sequence. Materialize its zero fence in the
                // recovery transaction so terminal completion and confirmation can match it.
                combine(
                    set(PICKED_AT, now),
                    set(UPDATED_AT, now),
                    inc(VERSION, 1),
                    inc(CLAIM_SEQ, 0L)));
        // The read stays unsorted: no index supports sorting this MongoDB predicate by age.
        exhaustedDocs.sort(
            Comparator.comparing(
                doc -> doc.getDate(PICKED_AT), Comparator.nullsFirst(Comparator.naturalOrder())));
        for (Document doc : exhaustedDocs) {
          Number claim = doc.get(CLAIM_SEQ, Number.class);
          exhausted.add(
              new ExhaustedOrphan(
                  doc.get(ID, UUID.class),
                  claim == null ? 0L : claim.longValue(),
                  doc.getInteger(CRASH_COUNT, 0),
                  doc.getString(PICKED_BY)));
        }
      }
    }
    return new OrphanRecovery(candidates.size(), reset, released, List.copyOf(exhausted));
  }

  private static boolean holdsBusinessKey(JobEntity job) {
    return job.getBusinessKey() != null
        && StatusClassifier.isLiveStatus(StatusClassifier.effectiveStatus(job.getStatus()));
  }

  int releaseBusinessKeyHolds(ClientSession session, List<String> nodeIds) {
    return reservations.releaseBusinessKeyHolds(session, nodeIds);
  }

  int releaseBusinessKeyHolds(List<String> nodeIds) {
    return reservations.releaseBusinessKeyHolds(nodeIds);
  }

  int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return reservations.deleteExpiredBusinessKeyHolds(now, limit);
  }
}
